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
    # Open items by age, so items waiting too long are visible (drill 3). Age counts from
    # the business date the item happened, not when it reached us.
    spark.sql(f"""
        CREATE OR REPLACE VIEW {c}.gold.open_items_aging AS
        WITH dated AS (
          SELECT s.merchant_id, s.item_type, s.item_id, s.status, s.reason, s.currency,
                 s.balance_minor, s.candidates,
                 coalesce(i.issue_date,
                          to_date(from_utc_timestamp(p.paid_at, 'Asia/Riyadh'))) AS item_date
          FROM {c}.gold.recon_status s
          LEFT JOIN {c}.silver.invoices i
            ON s.item_type IN ('invoice', 'credit_note') AND i.merchant_id = s.merchant_id
           AND i.invoice_id = s.item_id
          LEFT JOIN {c}.silver.payments p
            ON s.item_type IN ('payment', 'refund') AND p.merchant_id = s.merchant_id
           AND p.payment_id = s.item_id
          WHERE s.status IN ('open', 'partially_paid', 'partially_allocated', 'needs_review'))
        SELECT *,
               datediff(to_date(from_utc_timestamp(current_timestamp(), 'Asia/Riyadh')),
                        item_date) AS age_days,
               CASE WHEN datediff(to_date(from_utc_timestamp(current_timestamp(),
                                  'Asia/Riyadh')), item_date) <= 7 THEN '0-7 days'
                    WHEN datediff(to_date(from_utc_timestamp(current_timestamp(),
                                  'Asia/Riyadh')), item_date) <= 30 THEN '8-30 days'
                    ELSE 'over 30 days' END AS age_bucket
        FROM dated
    """)

    # Quarantined change records not yet superseded in silver: the replay worklist.
    spark.sql(f"""
        CREATE OR REPLACE VIEW {c}.ops.quarantine_open AS
        WITH q AS (
          SELECT q.*,
                 coalesce(get_json_object(payload, '$.after.merchant_id'),
                          get_json_object(payload, '$.before.merchant_id')) AS merchant_id,
                 coalesce(get_json_object(payload, '$.after.invoice_id'),
                          get_json_object(payload, '$.before.invoice_id'),
                          get_json_object(payload, '$.after.payment_id'),
                          get_json_object(payload, '$.before.payment_id'),
                          get_json_object(payload, '$.after.decision_id'),
                          get_json_object(payload, '$.before.decision_id')) AS record_id,
                 CAST(get_json_object(payload, '$.source.lsn') AS BIGINT) AS source_seq
          FROM {c}.ops.quarantine q)
        SELECT * FROM q
        WHERE source_system <> 'cdc'
           OR NOT EXISTS (SELECT 1 FROM {c}.silver.invoices s WHERE q.entity = 'invoices'
                          AND s.merchant_id = q.merchant_id AND s.invoice_id = q.record_id
                          AND s.source_seq >= q.source_seq)
          AND NOT EXISTS (SELECT 1 FROM {c}.silver.payments s WHERE q.entity = 'payments'
                          AND s.merchant_id = q.merchant_id AND s.payment_id = q.record_id
                          AND s.source_seq >= q.source_seq)
          AND NOT EXISTS (SELECT 1 FROM {c}.silver.decisions s WHERE q.entity = 'decisions'
                          AND s.merchant_id = q.merchant_id AND s.decision_id = q.record_id
                          AND s.source_seq >= q.source_seq)
    """)
    print(
        "published merchant_daily_position; refreshed gold.vat_daily, "
        "gold.open_items_aging and ops.quarantine_open"
    )


if __name__ == "__main__":
    main()
