"""Tenant isolation: one access table, one row filter, one mask, applied to every shared table.

Who sees what is data, not code: `ops.merchant_access` maps a principal (user email or
service principal application id) to a merchant, or to '*' for every merchant. The row
filter and the mask both read it, so granting or revoking access is an INSERT or a DELETE,
and a principal with no row sees nothing (default deny).

Why individual principals and not groups: on Databricks Free Edition the workspace API
only creates workspace-local groups, which Unity Catalog cannot grant to or test
membership of.

The identity that runs the pipeline and the jobs must map to '*'. A writer that cannot see
a row does not fail: its MERGE finds no match and inserts a duplicate. `assert_sees_all`
guards every writer against that.

The SQL builders here are plain strings, so the isolation check can use them locally
without Spark.
"""

from __future__ import annotations

ACCESS_TABLE = "ops.merchant_access"
ACCESS_DDL = (
    "principal STRING NOT NULL, merchant_id STRING NOT NULL, can_see_pii BOOLEAN NOT NULL, "
    "note STRING, granted_at TIMESTAMP"
)

# Tables that hold merchant rows and are readable by consumers. Silver tables get the same
# filter from the pipeline definition (see silver_schema and row_filter_clause).
GOLD_TABLES = ("allocation", "recon_status", "recon_history", "report_snapshot")
SILVER_TABLES = ("invoices", "payments", "decisions")
CONSUMER_SCHEMAS = ("gold", "silver")
REDACTED = "REDACTED"


def row_filter_clause(catalog: str) -> str:
    return f"ROW FILTER {catalog}.ops.can_see_merchant ON (merchant_id)"


def function_sql(catalog: str) -> list[str]:
    o, access = f"{catalog}.ops", f"{catalog}.{ACCESS_TABLE}"
    # Parameters are named m and v, never merchant_id: inside the subquery an unqualified
    # merchant_id would bind to the access table's column and match everything.
    return [
        f"""CREATE OR REPLACE FUNCTION {o}.can_see_merchant(m STRING)
            RETURNS BOOLEAN
            COMMENT 'Row filter: the caller sees a merchant row only if ops.merchant_access '
                    'maps them to that merchant or to *.'
            RETURN EXISTS (SELECT 1 FROM {access} a
                           WHERE a.principal = current_user() AND a.merchant_id IN ('*', m))""",
        f"""CREATE OR REPLACE FUNCTION {o}.mask_personal(v STRING, m STRING)
            RETURNS STRING
            COMMENT 'Column mask for personal data: shown only to principals with '
                    'can_see_pii for that merchant.'
            RETURN CASE
              WHEN v IS NULL THEN NULL
              WHEN EXISTS (SELECT 1 FROM {access} a
                           WHERE a.principal = current_user() AND a.can_see_pii
                             AND a.merchant_id IN ('*', m)) THEN v
              ELSE '{REDACTED}' END""",
        f"""CREATE OR REPLACE FUNCTION {o}.sees_all_merchants()
            RETURNS BOOLEAN
            COMMENT 'True when the caller maps to every merchant. Writers must.'
            RETURN EXISTS (SELECT 1 FROM {access} a
                           WHERE a.principal = current_user() AND a.merchant_id = '*')""",
    ]


def platform_access_sql(catalog: str) -> str:
    """Map the identity running this statement to every merchant, if it is not already."""
    return f"""
        MERGE INTO {catalog}.{ACCESS_TABLE} t
        USING (SELECT current_user() AS principal) s
        ON t.principal = s.principal AND t.merchant_id = '*'
        WHEN NOT MATCHED THEN INSERT (principal, merchant_id, can_see_pii, note, granted_at)
          VALUES (s.principal, '*', TRUE, 'platform: runs the pipeline and jobs',
                  current_timestamp())"""


def consumer_grant_sql(catalog: str, principal: str) -> list[str]:
    """Read access to the consumer schemas. Rows are still limited by the filter."""
    p = f"`{principal}`"
    return [f"GRANT USE CATALOG ON CATALOG {catalog} TO {p}"] + [
        stmt
        for schema in CONSUMER_SCHEMAS
        for stmt in (
            f"GRANT USE SCHEMA ON SCHEMA {catalog}.{schema} TO {p}",
            f"GRANT SELECT ON SCHEMA {catalog}.{schema} TO {p}",
        )
    ]


# Silver schemas, declared so the pipeline can attach the mask to payer_name. They must
# match what the AUTO CDC flows produce, column for column.
_SILVER_COLUMNS = {
    "invoices": """merchant_id STRING, invoice_id STRING, invoice_number STRING,
        doc_type STRING, customer_id STRING, currency STRING, original_invoice_id STRING,
        original_invoice_number STRING, issue_date DATE, net_amount DECIMAL(18,2),
        vat_amount DECIMAL(18,2), total_amount DECIMAL(18,2), updated_at TIMESTAMP,
        is_deleted BOOLEAN, source_seq BIGINT, source_system STRING, source_ref STRING,
        ingested_at TIMESTAMP""",
    "payments": """merchant_id STRING, payment_id STRING, provider STRING,
        provider_txn_id STRING, kind STRING, currency STRING, customer_id STRING,
        payer_name STRING MASK {catalog}.ops.mask_personal USING COLUMNS (merchant_id),
        reference_text STRING, original_payment_id STRING, amount DECIMAL(18,2),
        fee DECIMAL(18,2), paid_at TIMESTAMP, updated_at TIMESTAMP, is_deleted BOOLEAN,
        source_seq BIGINT, source_system STRING, source_ref STRING, ingested_at TIMESTAMP""",
    "decisions": """merchant_id STRING, decision_id STRING, action STRING, payment_id STRING,
        invoice_id STRING, decided_by STRING, reason STRING, amount DECIMAL(18,2),
        decided_at TIMESTAMP, is_deleted BOOLEAN, source_seq BIGINT, source_system STRING,
        source_ref STRING, ingested_at TIMESTAMP""",
}


def silver_schema(catalog: str, table: str) -> str:
    return " ".join(_SILVER_COLUMNS[table].format(catalog=catalog).split())


# --- on Spark ---------------------------------------------------------------------------


def assert_sees_all(spark, catalog: str) -> None:
    """Refuse to write unless this identity sees every merchant (see module docstring)."""
    if not spark.sql(f"SELECT {catalog}.ops.sees_all_merchants() AS ok").first()["ok"]:
        raise PermissionError(
            "this identity is not mapped to '*' in ops.merchant_access, so it cannot see "
            "every merchant's rows; writing now would duplicate rows it cannot see"
        )


def setup(spark, catalog: str) -> list[str]:
    """Create the access table and policy functions, and filter the gold tables."""
    from mizan.spark_recon import ensure_tables

    spark.sql(f"CREATE TABLE IF NOT EXISTS {catalog}.{ACCESS_TABLE} ({ACCESS_DDL})")
    spark.sql(platform_access_sql(catalog))
    for stmt in function_sql(catalog):
        spark.sql(stmt)
    ensure_tables(spark, catalog)
    for t in GOLD_TABLES:
        spark.sql(f"ALTER TABLE {catalog}.gold.{t} SET {row_filter_clause(catalog)}")
    principals = [
        r["principal"]
        for r in spark.sql(
            f"SELECT DISTINCT principal FROM {catalog}.{ACCESS_TABLE} WHERE merchant_id <> '*'"
        ).collect()
    ]
    for p in principals:
        for stmt in consumer_grant_sql(catalog, p):
            spark.sql(stmt)
    return principals
