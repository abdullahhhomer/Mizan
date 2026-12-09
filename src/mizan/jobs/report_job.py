"""Job task: publish the daily merchant position as an immutable snapshot.

A published figure is never overwritten: each run appends rows keyed by
(report, merchant, report_date, run_id), so last Tuesday's numbers stay reproducible
even after late data changes today's answer.

Parameters: --catalog mizan_dev --src <synced src folder> [--report-date YYYY-MM-DD]
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--src", required=True)
    parser.add_argument("--report-date", default="")
    args = parser.parse_args()

    # serverless runs this file through exec(), so __file__ is undefined: locate src from --src
    sys.path[:0] = [p for p in (args.src, "/Workspace" + args.src) if Path(p).is_dir()][:1]
    from mizan.jobs._bootstrap import add_src

    add_src(args.src)

    from pyspark.sql import SparkSession

    from mizan.governance import assert_sees_all
    from mizan.spark_recon import ensure_tables

    spark = SparkSession.builder.getOrCreate()
    c = args.catalog
    report_date = (
        f"DATE'{args.report_date}'"
        if args.report_date
        else "to_date(from_utc_timestamp(current_timestamp(), 'Asia/Riyadh'))"
    )
    ensure_tables(spark, c)
    assert_sees_all(spark, c)  # a writer that cannot see a row would duplicate it
    spark.sql(f"""
        MERGE INTO {c}.gold.report_snapshot t
        USING (
          WITH latest AS (SELECT run_id FROM {c}.ops.recon_runs
                          ORDER BY finished_at DESC LIMIT 1)
          SELECT 'merchant_daily_position' AS report_name, s.merchant_id,
                 {report_date} AS report_date, (SELECT run_id FROM latest) AS run_id,
                 current_timestamp() AS published_at,
                 count_if(item_type = 'invoice' AND status != 'void') AS invoices,
                 count_if(item_type = 'invoice' AND status = 'open') AS open,
                 count_if(item_type = 'invoice' AND status = 'partially_paid') AS partially_paid,
                 count_if(item_type = 'invoice' AND status = 'paid') AS paid,
                 count_if(item_type = 'invoice' AND status = 'overpaid') AS overpaid,
                 count_if(item_type = 'invoice' AND status = 'needs_review') AS needs_review,
                 count_if(item_type = 'invoice' AND status = 'reversed') AS reversed,
                 sum(CASE WHEN item_type = 'invoice' AND status != 'void'
                          THEN amount_minor ELSE 0 END) AS amount_due_minor,
                 sum(CASE WHEN item_type = 'invoice' AND status != 'void'
                          THEN settled_minor ELSE 0 END) AS settled_minor,
                 sum(CASE WHEN item_type = 'invoice' AND status != 'void'
                          THEN greatest(balance_minor, 0) ELSE 0 END) AS open_balance_minor,
                 sum(CASE WHEN item_type = 'payment'
                           AND status IN ('open', 'partially_allocated', 'needs_review')
                          THEN balance_minor ELSE 0 END) AS unallocated_payments_minor,
                 count_if(item_type = 'payment' AND status = 'needs_review')
                   AS payments_needing_review
          FROM {c}.gold.recon_status s
          GROUP BY s.merchant_id
        ) s
        ON t.report_name = s.report_name AND t.merchant_id = s.merchant_id
       AND t.report_date = s.report_date AND t.run_id = s.run_id
        WHEN NOT MATCHED THEN INSERT *
    """)

    # VAT position by business day, for company finance. A view, so always current.
    spark.sql(f"""
        CREATE OR REPLACE VIEW {c}.gold.vat_daily AS
        SELECT merchant_id, issue_date AS business_date, currency,
               sum(CASE WHEN doc_type = 'credit_note' THEN -net_amount ELSE net_amount END)
                 AS net_amount,
               sum(CASE WHEN doc_type = 'credit_note' THEN -vat_amount ELSE vat_amount END)
                 AS vat_amount,
               count(*) AS documents
        FROM {c}.silver.invoices
        WHERE NOT is_deleted
        GROUP BY merchant_id, issue_date, currency
    """)
    print("published merchant_daily_position and refreshed gold.vat_daily")


if __name__ == "__main__":
    main()
