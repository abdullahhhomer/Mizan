"""Failure drills that run on Spark. Results go to ops.drill_results, one row per check.

Drill 6, crash between writes: a run is stopped after each of its four writes in turn, in
a scratch schema, and then allowed to finish. The final tables must equal live gold, which
was produced by uninterrupted runs on the same silver data.
"""

from __future__ import annotations

import logging

from mizan.spark_recon import CRASH_POINTS, LIVE, SimulatedCrash, Target, run

log = logging.getLogger("mizan.drills")

RESULTS_DDL = (
    "drill STRING, check_name STRING, passed BOOLEAN, detail STRING, recorded_at TIMESTAMP"
)
DRILL_SCHEMA = "drill"

ALLOCATION_COLS = "merchant_id, payment_id, invoice_id, amount_minor, method, rule_version"
STATUS_COLS = (
    "merchant_id, item_type, item_id, status, reason, currency, amount_minor, settled_minor, "
    "balance_minor, candidates, related_id, rule_version"
)
HISTORY_COLS = "merchant_id, item_type, item_id, status, reason, settled_minor, balance_minor"


def record(spark, catalog: str, drill: str, checks: list[tuple[str, bool, str]]) -> None:
    table = f"{catalog}.ops.drill_results"
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} ({RESULTS_DDL})")
    spark.createDataFrame(
        [(drill, name, ok, detail) for name, ok, detail in checks],
        "drill STRING, check_name STRING, passed BOOLEAN, detail STRING",
    ).selectExpr("*", "current_timestamp() AS recorded_at").write.mode("append").saveAsTable(table)


def _count(spark, sql: str) -> int:
    return int(spark.sql(sql).first()[0])


def _differences(spark, a: str, b: str) -> tuple[int, int]:
    """Rows only in a, rows only in b."""
    return (
        _count(spark, f"SELECT count(*) FROM ({a} EXCEPT ALL {b})"),
        _count(spark, f"SELECT count(*) FROM ({b} EXCEPT ALL {a})"),
    )


def _latest_history(table: str) -> str:
    return f"""SELECT {HISTORY_COLS} FROM (
        SELECT *, row_number() OVER (PARTITION BY merchant_id, item_type, item_id
                                     ORDER BY changed_at DESC, run_id DESC) AS rn
        FROM {table}) WHERE rn = 1"""


def compare(spark, catalog: str, got: Target, want: Target = LIVE) -> list[tuple[str, bool, str]]:
    def t(target: Target, name: str) -> str:
        return target.table(catalog, name)

    checks = []
    pairs = {
        "active allocations": (
            f"SELECT {ALLOCATION_COLS} FROM {t(got, 'gold.allocation')} WHERE is_active",
            f"SELECT {ALLOCATION_COLS} FROM {t(want, 'gold.allocation')} WHERE is_active",
        ),
        "statuses": (
            f"SELECT {STATUS_COLS} FROM {t(got, 'gold.recon_status')}",
            f"SELECT {STATUS_COLS} FROM {t(want, 'gold.recon_status')}",
        ),
        "latest history per item": (
            _latest_history(t(got, "gold.recon_history")),
            _latest_history(t(want, "gold.recon_history")),
        ),
    }
    for name, (a, b) in pairs.items():
        rows = _count(spark, f"SELECT count(*) FROM ({a})")
        extra, missing = _differences(spark, a, b)
        checks.append((
            f"{name} equal an uninterrupted run",
            extra == 0 and missing == 0,
            f"{rows} rows; {extra} only after crashes, {missing} only in the uninterrupted run",
        ))  # fmt: skip
    dupes = _count(
        spark,
        f"""
        SELECT count(*) FROM (SELECT 1 FROM {t(got, "gold.recon_history")}
        GROUP BY merchant_id, item_type, item_id, run_id HAVING count(*) > 1)""",
    )
    checks.append(("history has no duplicate (item, run) rows", dupes == 0, f"{dupes} duplicated"))
    return checks


def _state(spark, catalog: str, target: Target) -> str:
    parts = []
    for name in ("gold.recon_history", "gold.allocation", "gold.recon_status",
                 "ops.recon_progress", "ops.recon_runs"):  # fmt: skip
        n = _count(spark, f"SELECT count(*) FROM {target.table(catalog, name)}")
        parts.append(f"{name.split('.')[1]}={n}")
    return ", ".join(parts)


def crash_between_writes(spark, catalog: str, settings: dict[str, dict]) -> bool:
    target = Target(gold=DRILL_SCHEMA, ops=DRILL_SCHEMA)
    spark.sql(f"DROP SCHEMA IF EXISTS {catalog}.{DRILL_SCHEMA} CASCADE")
    spark.sql(f"CREATE SCHEMA {catalog}.{DRILL_SCHEMA}")

    checks = []
    for point in CRASH_POINTS:
        try:
            run(spark, catalog, settings, full=True, target=target, crash_after=point)
            checks.append((f"crash after {point}", False, "the run did not stop"))
        except SimulatedCrash as e:
            state = _state(spark, catalog, target)
            log.info("%s; state now: %s", e, state)
            checks.append((f"crash after {point}", True, f"stopped; tables: {state}"))
    stats = run(spark, catalog, settings, full=True, target=target)
    checks.append(("final run completes", stats.get("mode") == "full", str(stats)))
    checks += compare(spark, catalog, target)
    runs = _count(spark, f"SELECT count(*) FROM {target.table(catalog, 'ops.recon_runs')}")
    checks.append(("only the completed run is logged", runs == 1, f"{runs} run log rows"))

    for name, ok, detail in checks:
        log.info("%s  %s: %s", "PASS" if ok else "FAIL", name, detail)
    record(spark, catalog, "6 crash between writes", checks)
    return all(ok for _, ok, _ in checks)
