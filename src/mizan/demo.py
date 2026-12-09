"""The live story for the demo video: a payment arrives before its invoice.

    mizan demo pay       a new payment references an invoice that does not exist yet
    mizan demo invoice   that invoice arrives
    mizan demo status    the two items as gold sees them now

Each `pay` starts a new take with fresh IDs, so the demo can be recorded again and again.
The take is remembered in data/demo/take.json.
"""

from __future__ import annotations

import json
import os
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

PG_DSN = os.environ.get("MIZAN_PG_DSN", "postgresql://mizan:mizan_local@localhost:5432/mizan")
TAKE_FILE = Path("data/demo/take.json")
MERCHANT = "M001"


def _new_take() -> dict:
    n = int(time.time()) % 100_000
    paid_at = datetime.now(UTC).replace(microsecond=0) - timedelta(days=3)
    return {
        "merchant": MERCHANT,
        "payment_id": f"DEMO-PAY-{n:05d}",
        "invoice_id": f"DEMO-INV-{n:05d}",
        "invoice_number": f"INV-2026-9{n:05d}",
        "customer_id": f"DEMO-CUST-{n:05d}",
        "paid_at": paid_at.isoformat(),
        "issue_date": (paid_at + timedelta(days=3)).date().isoformat(),
    }


def take() -> dict:
    return json.loads(TAKE_FILE.read_text(encoding="utf-8"))


def pay() -> dict:
    import psycopg

    t = _new_take()
    TAKE_FILE.parent.mkdir(parents=True, exist_ok=True)
    TAKE_FILE.write_text(json.dumps(t, indent=2), encoding="utf-8")
    with psycopg.connect(PG_DSN, autocommit=True) as conn:
        ref_col = conn.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_schema = 'source' "
            "AND table_name = 'payments' AND column_name IN ('reference_text', 'payment_reference')"
        ).fetchone()[0]
        conn.execute(
            f"""INSERT INTO source.payments (merchant_id, payment_id, provider, provider_txn_id,
                  kind, amount, fee, currency, paid_at, customer_id, payer_name, {ref_col},
                  updated_at)
                VALUES (%s, %s, 'bank_transfer', %s, 'payment', 1150.00, 0, 'SAR', %s, %s,
                        'Demo Payer', %s, now())""",
            (t["merchant"], t["payment_id"], f"TXN-{t['payment_id']}", t["paid_at"],
             t["customer_id"], f"Payment for {t['invoice_number']}"),
        )  # fmt: skip
    print(f"payment {t['payment_id']}: SAR 1,150.00 paid {t['paid_at'][:10]}")
    print(f'  bank text: "Payment for {t["invoice_number"]}"')
    print(f"  invoice {t['invoice_number']} does not exist anywhere yet")
    return t


def invoice() -> dict:
    import psycopg

    t = take()
    with psycopg.connect(PG_DSN, autocommit=True) as conn:
        conn.execute(
            """INSERT INTO source.invoices (merchant_id, invoice_id, invoice_number, doc_type,
                 customer_id, issue_date, currency, net_amount, vat_amount, total_amount,
                 updated_at)
               VALUES (%s, %s, %s, 'invoice', %s, %s, 'SAR', 1000.00, 150.00, 1150.00, now())
               ON CONFLICT DO NOTHING""",
            (t["merchant"], t["invoice_id"], t["invoice_number"], t["customer_id"],
             t["issue_date"]),
        )  # fmt: skip
    print(f"invoice {t['invoice_number']}: SAR 1,150.00 issued {t['issue_date']}")
    print("  three days after the payment it settles")
    return t


def status_sql(catalog: str) -> str:
    t = take()
    return f"""SELECT item_type, item_id, status, reason,
       settled_minor / 100 AS settled_sar, balance_minor / 100 AS balance_sar, candidates
FROM {catalog}.gold.recon_status
WHERE merchant_id = '{t["merchant"]}'
  AND item_id IN ('{t["payment_id"]}', '{t["invoice_id"]}')
ORDER BY item_type DESC"""


def status(catalog: str) -> None:
    from mizan.warehouse import client, default_warehouse, query

    w = client()
    rows = query(w, default_warehouse(w), status_sql(catalog))
    if not rows:
        print("not in gold yet")
    for r in rows:
        print("  ".join(str(v) for v in r))
