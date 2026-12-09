import re

from mizan.governance import SILVER_TABLES, function_sql, row_filter_clause, silver_schema


def test_policy_functions_never_shadow_merchant_id():
    # Inside the access-table subquery an unqualified merchant_id binds to a.merchant_id,
    # which would make the filter compare a column with itself and let every row through.
    for stmt in function_sql("c"):
        params = re.search(r"FUNCTION \S+\((.*?)\)\s*RETURNS", stmt, re.S).group(1)
        assert "merchant_id" not in params, stmt


def test_only_payer_name_is_masked_and_every_silver_table_has_merchant_id():
    for t in SILVER_TABLES:
        schema = silver_schema("c", t)
        assert schema.startswith("merchant_id STRING")
        masked = re.findall(r"(\w+) STRING MASK", schema)
        assert masked == (["payer_name"] if t == "payments" else [])


def test_row_filter_targets_merchant_id():
    assert row_filter_clause("c") == "ROW FILTER c.ops.can_see_merchant ON (merchant_id)"
