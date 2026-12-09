"""Lakeflow pipeline: landing files -> bronze (raw, append only) -> silver (current state).

bronze.cdc_events   one row per Kafka record shipped by `mizan bridge`
bronze.ubl_files    one row per UBL invoice file
silver.invoices     current invoices and credit notes, ordered by source position
silver.payments     current payments, refunds and chargebacks
silver.decisions    analyst decisions
ops.quarantine      records that broke their contract, with the reason and an owner

Ordering: a CDC change applies only if its Postgres LSN is newer (AUTO CDC SEQUENCE BY).
Delivery duplicates are dropped on (topic, partition, offset) before that.
Deletes are kept as rows with is_deleted = true, so history survives.
"""

import sys
from pathlib import Path

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql import types as T

CATALOG = spark.conf.get("mizan.catalog")  # noqa: F821  (spark is provided by the pipeline)
LANDING = spark.conf.get("mizan.landing")  # noqa: F821
SRC = spark.conf.get("mizan.src_path")  # noqa: F821
for candidate in (SRC, "/Workspace" + SRC):
    if Path(candidate).is_dir() and candidate not in sys.path:
        sys.path.insert(0, candidate)
        break

from pyspark import cloudpickle  # noqa: E402

import mizan  # noqa: E402

cloudpickle.register_pickle_by_value(mizan)  # ship our code inside UDFs to the workers
from mizan.generator.ubl import UBLError, from_ubl  # noqa: E402
from mizan.governance import row_filter_clause, silver_schema  # noqa: E402
from mizan.money import format_minor  # noqa: E402

OWNERS = {"invoices": "erp-integration", "payments": "payments-platform", "decisions": "ops-tools"}
TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"


def tbl(schema: str, name: str) -> str:
    return f"{CATALOG}.{schema}.{name}"


# --- bronze -----------------------------------------------------------------------------

CDC_FILE_SCHEMA = T.StructType([
    T.StructField("topic", T.StringType()),
    T.StructField("partition", T.IntegerType()),
    T.StructField("offset", T.LongType()),
    T.StructField("kafka_timestamp_ms", T.LongType()),
    T.StructField("key", T.StringType()),
    T.StructField("value", T.StringType()),
])  # fmt: skip


@dp.table(name=tbl("bronze", "cdc_events"), comment="Raw change events as shipped by the bridge")
def cdc_events():
    return (
        spark.readStream.format("cloudFiles")  # noqa: F821
        .option("cloudFiles.format", "json")
        .schema(CDC_FILE_SCHEMA)
        .load(f"{LANDING}/cdc/")
        .select(
            "*",
            F.col("_metadata.file_path").alias("source_file"),
            F.current_timestamp().alias("ingested_at"),
        )
    )


@dp.table(name=tbl("bronze", "ubl_files"), comment="Raw UBL invoice files")
def ubl_files():
    return (
        spark.readStream.format("cloudFiles")  # noqa: F821
        .option("cloudFiles.format", "binaryFile")
        .option("pathGlobFilter", "*.xml")
        .load(f"{LANDING}/ubl/")
        .select(
            F.col("path").alias("source_file"),
            F.col("modificationTime").alias("file_time"),
            "content",
            F.current_timestamp().alias("ingested_at"),
        )
    )


@dp.view(name="cdc_events_distinct", comment="Delivery duplicates removed")
def cdc_events_distinct():
    # The watermark is on arrival time, not Kafka time. Spark drops rows older than the
    # watermark, so a Kafka-time watermark would silently discard a topic that fell more
    # than a day behind the others (a bridge outage, a slow connector). Arrival time only
    # moves forward, so nothing is ever late; a redelivered copy is still caught if it
    # lands within a day of the original. Older copies reach AUTO CDC, which ignores a
    # change whose log position is not newer than the row it already has.
    return (
        spark.readStream.table(tbl("bronze", "cdc_events"))  # noqa: F821
        .withWatermark("ingested_at", "1 day")
        .dropDuplicatesWithinWatermark(["topic", "partition", "offset"])
    )


# --- contracts --------------------------------------------------------------------------


def _row_schema(fields: dict[str, T.DataType]) -> T.StructType:
    return T.StructType([T.StructField(k, v) for k, v in fields.items()])


S, INT, L = T.StringType(), T.IntegerType(), T.LongType()
SOURCE_ROWS = {
    "invoices": _row_schema({
        "merchant_id": S, "invoice_id": S, "invoice_number": S, "doc_type": S,
        "customer_id": S, "issue_date": INT, "currency": S, "net_amount": S, "vat_amount": S,
        "total_amount": S, "original_invoice_id": S, "original_invoice_number": S,
        "updated_at": S,
    }),
    "payments": _row_schema({
        "merchant_id": S, "payment_id": S, "provider": S, "provider_txn_id": S, "kind": S,
        "amount": S, "fee": S, "currency": S, "paid_at": S, "customer_id": S,
        "payer_name": S, "reference_text": S, "original_payment_id": S, "updated_at": S,
    }),
    "decisions": _row_schema({
        "merchant_id": S, "decision_id": S, "action": S, "payment_id": S, "invoice_id": S,
        "amount": S, "decided_by": S, "decided_at": S, "reason": S,
    }),
}  # fmt: skip


def _money(col: str) -> F.Column:
    return F.expr(f"try_cast(r.{col} AS DECIMAL(18,2))")


def _ts(col: str) -> F.Column:
    return F.expr(f"try_to_timestamp(r.{col})")


def _errors(*checks: tuple[F.Column, str | F.Column]) -> F.Column:
    """Semicolon-separated contract violations; empty string means the row is valid."""
    return F.concat_ws(
        "; ", *[F.when(bad, F.lit(msg) if isinstance(msg, str) else msg) for bad, msg in checks]
    )


def _missing(*cols: str) -> list[tuple[F.Column, str]]:
    return [(F.col(c).isNull() | (F.col(c) == ""), f"missing {c}") for c in cols]


# Source column renames the platform has accepted, per table: {new name: contract name}.
# Until a rename is listed here, records that use it are quarantined as schema drift.
CONTRACT_ALIASES: dict[str, dict[str, str]] = {
    "invoices": {},
    # 2026-12-09: the payments team renamed reference_text (drill 4); both names accepted
    "payments": {"payment_reference": "reference_text"},
    "decisions": {},
}


def _names_for(table: str, column: str) -> list[str]:
    return [column] + [a for a, c in CONTRACT_ALIASES[table].items() if c == column]


def _schema_drift(table: str) -> F.Column:
    """Fields the record has that the contract does not know, and contract fields it lacks.

    Parsing with a fixed schema ignores unknown fields and returns null for missing ones,
    so a renamed column would otherwise arrive as a silent null.
    """
    columns = SOURCE_ROWS[table].fieldNames()
    row = F.coalesce(F.get_json_object("value", "$.after"), F.get_json_object("value", "$.before"))
    keys = F.json_object_keys(row)
    known = F.array(*[F.lit(n) for c in columns for n in _names_for(table, c)])
    unexpected = F.array_except(keys, known)
    missing = F.array_compact(F.array(*[
        F.when(~F.arrays_overlap(keys, F.array(*map(F.lit, _names_for(table, c)))), F.lit(c))
        for c in columns
    ]))  # fmt: skip
    return F.concat_ws(
        "; ",
        F.when(F.size(unexpected) > 0,
               F.concat(F.lit("schema drift: unexpected field "), F.array_join(unexpected, ", "))),
        F.when(F.size(missing) > 0,
               F.concat(F.lit("schema drift: missing field "), F.array_join(missing, ", "))),
    )  # fmt: skip


def _cdc(table: str):
    contract = SOURCE_ROWS[table]
    aliases = CONTRACT_ALIASES[table]
    parsed = T.StructType(
        contract.fields + [T.StructField(a, contract[c].dataType) for a, c in aliases.items()]
    )
    envelope = T.StructType([
        T.StructField("before", parsed),
        T.StructField("after", parsed),
        T.StructField("op", S),
        T.StructField("source", T.StructType([T.StructField("lsn", L)])),
    ])  # fmt: skip
    return (
        spark.readStream.table("cdc_events_distinct")  # noqa: F821
        .where(F.col("topic") == f"mizan.source.{table}")
        .select(
            F.from_json("value", envelope).alias("e"),
            F.col("value").alias("payload"),
            F.concat_ws(":", "topic", "partition", "offset").alias("source_ref"),
            _schema_drift(table).alias("schema_drift"),
            "ingested_at",
        )
        .withColumn("raw", F.coalesce("e.after", "e.before"))
        .select(
            F.struct(
                *[
                    F.coalesce(*[F.col(f"raw.{n}") for n in _names_for(table, c)]).alias(c)
                    for c in contract.fieldNames()
                ]
            ).alias("r"),  # fmt: skip
            (F.col("e.op") == "d").alias("is_deleted"),
            F.col("e.source.lsn").alias("source_seq"),
            F.lit("cdc").alias("source_system"),
            "source_ref",
            "payload",
            "schema_drift",
            "ingested_at",
        )
    )


INVOICE_COLUMNS = [
    "merchant_id", "invoice_id", "invoice_number", "doc_type", "customer_id", "issue_date",
    "currency", "net_amount", "vat_amount", "total_amount", "original_invoice_id",
    "original_invoice_number", "updated_at", "is_deleted", "source_seq", "source_system",
    "source_ref", "payload", "schema_drift", "ingested_at",
]  # fmt: skip


def _invoice_contract(df):
    unparseable = (F.col("source_system") == "ubl") & (F.col("payload") != "")
    return df.withColumn("contract_errors", _errors(
        (F.col("schema_drift") != "", F.col("schema_drift")),
        (unparseable, F.concat(F.lit("unparseable UBL: "), F.col("payload"))),
        *_missing("merchant_id", "invoice_id", "invoice_number", "currency"),
        (F.col("issue_date").isNull(), "missing or invalid issue_date"),
        (~F.col("doc_type").isin("invoice", "credit_note") | F.col("doc_type").isNull(),
         "invalid doc_type"),
        (F.coalesce(F.col("total_amount") <= 0, F.lit(True)), "missing or non-positive total"),
        (F.col("net_amount").isNull() | F.col("vat_amount").isNull(), "missing net or vat"),
        (F.col("updated_at").isNull(), "missing updated_at"),
    ))  # fmt: skip


@F.udf(returnType=_row_schema({
    "merchant_id": S, "invoice_id": S, "invoice_number": S, "doc_type": S, "customer_id": S,
    "issue_date": S, "currency": S, "net_amount": S, "vat_amount": S, "total_amount": S,
    "original_invoice_id": S, "original_invoice_number": S, "error": S,
}))  # fmt: skip
def parse_ubl(content):
    try:
        row = from_ubl(bytes(content), received_at=None)
    except (UBLError, ValueError) as e:
        return {"error": str(e)}
    cur = row["currency"]
    return {
        **{k: row[k] for k in ("merchant_id", "invoice_id", "invoice_number", "doc_type",
                               "customer_id", "currency", "original_invoice_id",
                               "original_invoice_number")},
        "issue_date": row["issue_date"].isoformat(),
        "net_amount": format_minor(row["net_minor"], cur),
        "vat_amount": format_minor(row["vat_minor"], cur),
        "total_amount": format_minor(row["total_minor"], cur),
        "error": None,
    }  # fmt: skip


@dp.view(name="invoice_changes")
def invoice_changes():
    cdc = _cdc("invoices").select(
        *[F.col(f"r.{c}").alias(c) for c in ("merchant_id", "invoice_id", "invoice_number",
                                             "doc_type", "customer_id", "currency",
                                             "original_invoice_id", "original_invoice_number")],
        F.expr("date_add(DATE'1970-01-01', r.issue_date)").alias("issue_date"),
        _money("net_amount").alias("net_amount"),
        _money("vat_amount").alias("vat_amount"),
        _money("total_amount").alias("total_amount"),
        _ts("updated_at").alias("updated_at"),
        "is_deleted", "source_seq", "source_system", "source_ref", "payload", "schema_drift",
        "ingested_at",
    )  # fmt: skip
    ubl = (
        spark.readStream.table(tbl("bronze", "ubl_files"))  # noqa: F821
        .select(parse_ubl("content").alias("r"), "file_time", "source_file", "ingested_at")
        .select(
            *[F.col(f"r.{c}").alias(c) for c in ("merchant_id", "invoice_id", "invoice_number",
                                                 "doc_type", "customer_id", "currency",
                                                 "original_invoice_id",
                                                 "original_invoice_number")],
            F.expr("try_cast(r.issue_date AS DATE)").alias("issue_date"),
            _money("net_amount").alias("net_amount"),
            _money("vat_amount").alias("vat_amount"),
            _money("total_amount").alias("total_amount"),
            F.col("file_time").alias("updated_at"),
            F.lit(False).alias("is_deleted"),
            # File keys never overlap CDC keys (an invoice has one source), so file time
            # in microseconds is a safe ordering position here.
            F.unix_micros("file_time").alias("source_seq"),
            F.lit("ubl").alias("source_system"),
            F.col("source_file").alias("source_ref"),
            F.coalesce(F.col("r.error"), F.lit("")).alias("payload"),
            F.lit("").alias("schema_drift"),
            "ingested_at",
        )
    )  # fmt: skip
    return _invoice_contract(cdc.unionByName(ubl))


@dp.view(name="payment_changes")
def payment_changes():
    df = _cdc("payments").select(
        *[F.col(f"r.{c}").alias(c) for c in ("merchant_id", "payment_id", "provider",
                                             "provider_txn_id", "kind", "currency",
                                             "customer_id", "payer_name", "reference_text",
                                             "original_payment_id")],
        _money("amount").alias("amount"),
        F.coalesce(_money("fee"), F.lit(0).cast("decimal(18,2)")).alias("fee"),
        _ts("paid_at").alias("paid_at"),
        _ts("updated_at").alias("updated_at"),
        "is_deleted", "source_seq", "source_system", "source_ref", "payload", "schema_drift",
        "ingested_at",
    )  # fmt: skip
    return df.withColumn("contract_errors", _errors(
        (F.col("schema_drift") != "", F.col("schema_drift")),
        *_missing("merchant_id", "payment_id", "provider", "currency"),
        (~F.col("kind").isin("payment", "refund", "chargeback") | F.col("kind").isNull(),
         "invalid kind"),
        (F.coalesce(F.col("amount") <= 0, F.lit(True)), "missing or non-positive amount"),
        (F.col("paid_at").isNull(), "missing or invalid paid_at"),
    ))  # fmt: skip


@dp.view(name="decision_changes")
def decision_changes():
    df = _cdc("decisions").select(
        *[F.col(f"r.{c}").alias(c) for c in ("merchant_id", "decision_id", "action",
                                             "payment_id", "invoice_id", "decided_by",
                                             "reason")],
        _money("amount").alias("amount"),
        _ts("decided_at").alias("decided_at"),
        "is_deleted", "source_seq", "source_system", "source_ref", "payload", "schema_drift",
        "ingested_at",
    )  # fmt: skip
    return df.withColumn("contract_errors", _errors(
        (F.col("schema_drift") != "", F.col("schema_drift")),
        *_missing("merchant_id", "decision_id", "payment_id", "invoice_id", "decided_by"),
        (~F.col("action").isin("allocate", "exclude") | F.col("action").isNull(),
         "invalid action"),
        (F.col("decided_at").isNull(), "missing or invalid decided_at"),
    ))  # fmt: skip


# --- quarantine -------------------------------------------------------------------------

dp.create_streaming_table(
    name=tbl("ops", "quarantine"),
    comment="Records that broke their contract. Nothing is dropped silently.",
)

for _entity, _view in (
    ("invoices", "invoice_changes"),
    ("payments", "payment_changes"),
    ("decisions", "decision_changes"),
):

    @dp.append_flow(target=tbl("ops", "quarantine"), name=f"quarantine_{_entity}")
    def _quarantine(entity=_entity, view=_view):
        return (
            spark.readStream.table(view)  # noqa: F821
            .where("contract_errors != ''")
            .select(
                F.lit(entity).alias("entity"),
                "source_system",
                "source_ref",
                "contract_errors",
                F.lit(OWNERS[entity]).alias("owner"),
                "payload",
                F.lit("pending").alias("replay_status"),
                "ingested_at",
                F.current_timestamp().alias("quarantined_at"),
            )
        )


# --- silver -----------------------------------------------------------------------------

SILVER = {
    "invoices": ("invoice_changes", ["merchant_id", "invoice_id"]),
    "payments": ("payment_changes", ["merchant_id", "payment_id"]),
    "decisions": ("decision_changes", ["merchant_id", "decision_id"]),
}

for _name, (_source, _keys) in SILVER.items():

    @dp.view(name=f"{_source}_valid")
    def _valid(source=_source):
        return (
            spark.readStream.table(source)  # noqa: F821
            .where("contract_errors = ''")
            .drop("contract_errors", "payload", "schema_drift")
        )

    dp.create_streaming_table(
        name=tbl("silver", _name),
        comment=f"Current {_name}, one row per key, newest source position wins",
        # declared, so payer_name can carry its mask; must match the flow's output
        schema=silver_schema(CATALOG, _name),
        # each reader sees only the merchants ops.merchant_access maps them to
        row_filter=row_filter_clause(CATALOG),
        table_properties={"delta.enableChangeDataFeed": "true"},
        cluster_by=["merchant_id"],
    )
    dp.create_auto_cdc_flow(
        target=tbl("silver", _name),
        source=f"{_source}_valid",
        keys=_keys,
        sequence_by=F.col("source_seq"),
        stored_as_scd_type=1,
    )
