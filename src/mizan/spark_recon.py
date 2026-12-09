"""Run the kernel on Spark and write gold tables safely.

One writer, one run at a time (the job allows a single concurrent run). Each run:
  1. finds merchants whose silver rows changed since the last run (change data feed),
     or every merchant on the first run or when changes cannot be read
  2. recomputes those merchants from scratch with the kernel (applyInPandas)
  3. writes, in this order, each step safe to repeat:
       history     MERGE insert-only on (item, run_id)
       allocation  MERGE upsert; allocations that no longer apply are retired, not deleted
       status      MERGE upsert
       progress    the silver versions this run consumed
A crash anywhere means the next run recomputes the same answer: history is keyed by a
run id derived from the input, so it is never written twice.
"""

from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from mizan.governance import assert_sees_all
from mizan.kernel import RULE_VERSION
from mizan.recon_group import OUT_COLUMNS, reconcile_group_fn

log = logging.getLogger("mizan.recon")

TS_JSON = {"timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"}

OUT_SCHEMA = T.StructType([
    T.StructField("record_type", T.StringType()),
    T.StructField("merchant_id", T.StringType()),
    T.StructField("payment_id", T.StringType()),
    T.StructField("invoice_id", T.StringType()),
    T.StructField("method", T.StringType()),
    T.StructField("item_type", T.StringType()),
    T.StructField("item_id", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("reason", T.StringType()),
    T.StructField("currency", T.StringType()),
    T.StructField("amount_minor", T.LongType()),
    T.StructField("settled_minor", T.LongType()),
    T.StructField("balance_minor", T.LongType()),
    T.StructField("candidates", T.ArrayType(T.StringType())),
    T.StructField("related_id", T.StringType()),
    T.StructField("rule_version", T.StringType()),
])  # fmt: skip
assert OUT_SCHEMA.fieldNames() == OUT_COLUMNS

DDL = {
    "gold.allocation": """
        merchant_id STRING, payment_id STRING, invoice_id STRING, amount_minor BIGINT,
        method STRING, rule_version STRING, is_active BOOLEAN, first_run_id STRING,
        last_run_id STRING, updated_at TIMESTAMP, retired_at TIMESTAMP""",
    "gold.recon_status": """
        merchant_id STRING, item_type STRING, item_id STRING, status STRING, reason STRING,
        currency STRING, amount_minor BIGINT, settled_minor BIGINT, balance_minor BIGINT,
        candidates ARRAY<STRING>, related_id STRING, rule_version STRING, run_id STRING,
        updated_at TIMESTAMP""",
    "gold.recon_history": """
        merchant_id STRING, item_type STRING, item_id STRING, run_id STRING,
        rule_version STRING, previous_status STRING, previous_reason STRING, status STRING,
        reason STRING, settled_minor BIGINT, balance_minor BIGINT, changed_at TIMESTAMP""",
    "gold.report_snapshot": """
        report_name STRING, merchant_id STRING, report_date DATE, run_id STRING,
        published_at TIMESTAMP, invoices BIGINT, open BIGINT, partially_paid BIGINT, paid BIGINT,
        overpaid BIGINT, needs_review BIGINT, reversed BIGINT, amount_due_minor BIGINT,
        settled_minor BIGINT, open_balance_minor BIGINT, unallocated_payments_minor BIGINT,
        payments_needing_review BIGINT""",
    "ops.recon_progress": "table_name STRING, version BIGINT, run_id STRING, updated_at TIMESTAMP",
    "ops.recon_runs": """
        run_id STRING, mode STRING, merchants INT, allocations BIGINT, statuses BIGINT,
        history_rows BIGINT, started_at TIMESTAMP, finished_at TIMESTAMP,
        latest_source_commit TIMESTAMP""",
}
SILVER_TABLES = ("invoices", "payments", "decisions")


@dataclass(frozen=True)
class Target:
    """Where a run writes. LIVE is production; drills and shadow recomputes use another."""

    gold: str = "gold"
    ops: str = "ops"

    def table(self, catalog: str, name: str) -> str:
        layer, table = name.split(".")
        return f"{catalog}.{self.gold if layer == 'gold' else self.ops}.{table}"


LIVE = Target()
CRASH_POINTS = ("history", "allocation", "status", "progress")


class SimulatedCrash(RuntimeError):
    """Raised by a drill to stop a run between two writes."""


def ensure_tables(spark: SparkSession, catalog: str, target: Target = LIVE) -> None:
    for name, cols in DDL.items():
        if target != LIVE and name == "gold.report_snapshot":
            continue
        cluster = " CLUSTER BY (merchant_id)" if name.startswith("gold.") else ""
        spark.sql(f"CREATE TABLE IF NOT EXISTS {target.table(catalog, name)} ({cols}){cluster}")


# --- facts ---------------------------------------------------------------------------------


def _minor(col: str) -> F.Column:
    return F.expr(f"CAST({col} * 100 AS BIGINT)")


def load_facts(spark: SparkSession, catalog: str, merchants: list[str] | None) -> DataFrame:
    """All facts for the given merchants as (merchant_id, kind, row_json)."""

    def pick(df: DataFrame) -> DataFrame:
        return df if merchants is None else df.where(F.col("merchant_id").isin(merchants))

    def pack(df: DataFrame, kind: str, *cols) -> DataFrame:
        return df.select(
            "merchant_id",
            F.lit(kind).alias("kind"),
            F.to_json(F.struct(*cols), TS_JSON).alias("row_json"),
        )

    s = f"{catalog}.silver"
    inv = pack(
        pick(spark.table(f"{s}.invoices")),
        "invoice",
        "merchant_id",
        "invoice_id",
        "invoice_number",
        "doc_type",
        _minor("total_amount").alias("total_minor"),
        "currency",
        "issue_date",
        "customer_id",
        "original_invoice_id",
        "is_deleted",
    )
    pay = pack(
        pick(spark.table(f"{s}.payments")),
        "payment",
        "merchant_id",
        "payment_id",
        "provider",
        "provider_txn_id",
        "kind",
        _minor("amount").alias("amount_minor"),
        _minor("fee").alias("fee_minor"),
        "currency",
        "paid_at",
        "customer_id",
        "reference_text",
        "original_payment_id",
        "is_deleted",
    )
    dec = pack(
        pick(spark.table(f"{s}.decisions")).where("NOT is_deleted"),
        "decision",
        "merchant_id",
        "decision_id",
        "action",
        "payment_id",
        "invoice_id",
        _minor("amount").alias("amount_minor"),
        "decided_by",
        "decided_at",
        "reason",
    )
    return inv.unionByName(pay).unionByName(dec)  # fmt: skip


# --- change detection ---------------------------------------------------------------------


def _latest_version(spark: SparkSession, table: str) -> int:
    return int(spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"])


def changed_merchants(
    spark: SparkSession, catalog: str, target: Target = LIVE
) -> tuple[list[str] | None, dict[str, int]]:
    """Merchants with silver changes since the last run. None means recompute everyone."""
    versions = {t: _latest_version(spark, f"{catalog}.silver.{t}") for t in SILVER_TABLES}
    done = {
        r["table_name"]: r["version"]
        for r in spark.table(target.table(catalog, "ops.recon_progress")).collect()
    }
    if set(done) != set(SILVER_TABLES):
        return None, versions
    frames = []
    for t in SILVER_TABLES:
        if versions[t] > done[t]:
            frames.append(
                spark.read.option("readChangeFeed", "true")
                .option("startingVersion", done[t] + 1)
                .option("endingVersion", versions[t])
                .table(f"{catalog}.silver.{t}")
                .select("merchant_id")
            )
    if not frames:
        return [], versions
    union = frames[0]
    for f in frames[1:]:
        union = union.unionByName(f)
    return sorted(r["merchant_id"] for r in union.distinct().collect()), versions


def input_fingerprint(spark: SparkSession, catalog: str, merchants: list[str] | None) -> str:
    """A run id derived from the facts themselves, so a rerun on the same input matches."""
    parts = [RULE_VERSION]
    for t in SILVER_TABLES:
        df = spark.table(f"{catalog}.silver.{t}")
        if merchants is not None:
            df = df.where(F.col("merchant_id").isin(merchants))
        # DECIMAL so the sum cannot overflow BIGINT (serverless runs with ANSI mode on)
        h = F.xxhash64(*df.columns).cast("decimal(38,0)")
        row = df.select(F.count("*").alias("n"), F.sum(h).alias("h")).first()
        parts.append(f"{t}:{row['n']}:{row['h']}")
    return hashlib.sha256("|".join(parts).encode()).hexdigest()[:16]


# --- the run ----------------------------------------------------------------------------------


def run(
    spark: SparkSession,
    catalog: str,
    settings: dict[str, dict],
    full: bool = False,
    target: Target = LIVE,
    crash_after: str | None = None,
) -> dict:
    """One reconciliation run. crash_after (drills only) stops it after the named write."""
    if crash_after is not None and crash_after not in CRASH_POINTS:
        raise ValueError(f"crash_after must be one of {CRASH_POINTS}")

    def step_done(step: str) -> None:
        if step == crash_after:
            raise SimulatedCrash(f"simulated crash after the {step} write")

    ensure_tables(spark, catalog, target)
    assert_sees_all(spark, catalog)  # a writer that cannot see a row would duplicate it
    started = spark.sql("SELECT current_timestamp() AS t").first()["t"]

    try:
        merchants, versions = changed_merchants(spark, catalog, target)
    except Exception as e:  # change feed unavailable: fall back to the always-correct path
        log.warning("change detection failed, recomputing everything: %s", e)
        merchants, versions = None, {}
    if full:
        merchants = None
    if merchants == []:
        log.info("no silver changes since the last run")
        return {"mode": "noop"}

    mode = "full" if merchants is None else "incremental"
    run_id = input_fingerprint(spark, catalog, merchants)
    log.info("run %s (%s), merchants: %s", run_id, mode, merchants or "all")

    out = (
        load_facts(spark, catalog, merchants)
        .groupBy("merchant_id")
        .applyInPandas(reconcile_group_fn(settings, RULE_VERSION), schema=OUT_SCHEMA)
        .withColumn("run_id", F.lit(run_id))
    )  # not cached (serverless forbids it); the kernel is deterministic, so reuse is safe
    out.where("record_type = 'allocation'").createOrReplaceTempView("new_allocation")
    out.where("record_type = 'status'").createOrReplaceTempView("new_status")

    allocation = target.table(catalog, "gold.allocation")
    status = target.table(catalog, "gold.recon_status")
    history = target.table(catalog, "gold.recon_history")
    scope = (
        "TRUE"
        if merchants is None
        else ("t.merchant_id IN (" + ", ".join(f"'{m}'" for m in merchants) + ")")
    )

    # 1. history: only items whose outcome changed. Insert-only on (item, run_id).
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW status_changes AS
        SELECT s.merchant_id, s.item_type, s.item_id, s.run_id, s.rule_version,
               t.status AS previous_status, t.reason AS previous_reason, s.status, s.reason,
               s.settled_minor, s.balance_minor, current_timestamp() AS changed_at
        FROM new_status s
        LEFT JOIN {status} t
          ON t.merchant_id = s.merchant_id AND t.item_type = s.item_type
         AND t.item_id = s.item_id
        WHERE t.item_id IS NULL
           OR NOT (t.status <=> s.status AND t.reason <=> s.reason
                   AND t.settled_minor <=> s.settled_minor
                   AND t.balance_minor <=> s.balance_minor
                   AND t.candidates <=> s.candidates)
    """)
    history_rows = spark.table("status_changes").count()
    spark.sql(f"""
        MERGE INTO {history} t USING status_changes s
        ON t.merchant_id = s.merchant_id AND t.item_type = s.item_type
       AND t.item_id = s.item_id AND t.run_id = s.run_id
        WHEN NOT MATCHED THEN INSERT *
    """)
    step_done("history")

    # 2. allocations: upsert, and retire what no longer applies (never delete).
    spark.sql(f"""
        MERGE INTO {allocation} t USING new_allocation s
        ON t.merchant_id = s.merchant_id AND t.payment_id = s.payment_id
       AND t.invoice_id = s.invoice_id
        WHEN MATCHED AND NOT (t.amount_minor <=> s.amount_minor AND t.method <=> s.method
                              AND t.rule_version <=> s.rule_version AND t.is_active)
          THEN UPDATE SET amount_minor = s.amount_minor, method = s.method,
               rule_version = s.rule_version, is_active = TRUE, retired_at = NULL,
               last_run_id = s.run_id, updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT
          (merchant_id, payment_id, invoice_id, amount_minor, method, rule_version, is_active,
           first_run_id, last_run_id, updated_at, retired_at)
          VALUES (s.merchant_id, s.payment_id, s.invoice_id, s.amount_minor, s.method,
                  s.rule_version, TRUE, s.run_id, s.run_id, current_timestamp(), NULL)
        WHEN NOT MATCHED BY SOURCE AND t.is_active AND {scope}
          THEN UPDATE SET is_active = FALSE, retired_at = current_timestamp(),
               last_run_id = '{run_id}'
    """)
    step_done("allocation")

    # 3. statuses
    spark.sql(f"""
        MERGE INTO {status} t USING new_status s
        ON t.merchant_id = s.merchant_id AND t.item_type = s.item_type
       AND t.item_id = s.item_id
        WHEN MATCHED AND NOT (t.status <=> s.status AND t.reason <=> s.reason
                              AND t.settled_minor <=> s.settled_minor
                              AND t.balance_minor <=> s.balance_minor
                              AND t.candidates <=> s.candidates
                              AND t.rule_version <=> s.rule_version)
          THEN UPDATE SET status = s.status, reason = s.reason, currency = s.currency,
               amount_minor = s.amount_minor, settled_minor = s.settled_minor,
               balance_minor = s.balance_minor, candidates = s.candidates,
               related_id = s.related_id, rule_version = s.rule_version, run_id = s.run_id,
               updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT
          (merchant_id, item_type, item_id, status, reason, currency, amount_minor,
           settled_minor, balance_minor, candidates, related_id, rule_version, run_id,
           updated_at)
          VALUES (s.merchant_id, s.item_type, s.item_id, s.status, s.reason, s.currency,
                  s.amount_minor, s.settled_minor, s.balance_minor, s.candidates,
                  s.related_id, s.rule_version, s.run_id, current_timestamp())
    """)
    step_done("status")

    # 4. progress and run log
    if versions:
        spark.createDataFrame(
            list(versions.items()), "table_name STRING, version BIGINT"
        ).createOrReplaceTempView("consumed_versions")
        spark.sql(f"""
            MERGE INTO {target.table(catalog, "ops.recon_progress")} t
            USING consumed_versions s
            ON t.table_name = s.table_name
            WHEN MATCHED THEN UPDATE SET version = s.version, run_id = '{run_id}',
                 updated_at = current_timestamp()
            WHEN NOT MATCHED THEN INSERT (table_name, version, run_id, updated_at)
                 VALUES (s.table_name, s.version, '{run_id}', current_timestamp())
        """)
    step_done("progress")

    counts = out.groupBy("record_type").count().collect()
    by_type = {r["record_type"]: r["count"] for r in counts}
    latest = (
        spark.table(f"{catalog}.silver.invoices")
        .select("updated_at")
        .unionByName(spark.table(f"{catalog}.silver.payments").select("updated_at"))
        .agg(F.max("updated_at"))
        .first()[0]
    )
    stats = {
        "run_id": run_id, "mode": mode,
        "merchants": len(merchants) if merchants is not None else
        spark.table(f"{catalog}.silver.invoices").select("merchant_id").distinct().count(),
        "allocations": by_type.get("allocation", 0), "statuses": by_type.get("status", 0),
        "history_rows": history_rows,
    }  # fmt: skip
    spark.createDataFrame(
        [(run_id, mode, stats["merchants"], stats["allocations"], stats["statuses"],
          history_rows, started, latest)],
        "run_id STRING, mode STRING, merchants INT, allocations BIGINT, statuses BIGINT, "
        "history_rows BIGINT, started_at TIMESTAMP, latest_source_commit TIMESTAMP",
    ).withColumn("finished_at", F.current_timestamp()).select(
        "run_id", "mode", "merchants", "allocations", "statuses", "history_rows",
        "started_at", "finished_at", "latest_source_commit",
    ).write.mode("append").saveAsTable(target.table(catalog, "ops.recon_runs"))  # fmt: skip
    log.info("done: %s", stats)
    return stats
