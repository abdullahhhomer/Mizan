"""Replay generated source operations into Postgres, in commit order, at a chosen rate.

Writes are idempotent so a rerun is harmless: inserts skip existing keys, updates only
move a row forward in time, deletes of missing rows do nothing.
"""

from __future__ import annotations

import time
from collections.abc import Iterable

from mizan.generator import Op
from mizan.money import from_minor

COLUMNS = {
    "invoices": (
        "merchant_id", "invoice_id", "invoice_number", "doc_type", "customer_id", "issue_date",
        "currency", "net_amount", "vat_amount", "total_amount", "original_invoice_id",
        "original_invoice_number", "updated_at",
    ),
    "payments": (
        "merchant_id", "payment_id", "provider", "provider_txn_id", "kind", "amount", "fee",
        "currency", "paid_at", "customer_id", "payer_name", "reference_text",
        "original_payment_id", "updated_at",
    ),
    "decisions": (
        "merchant_id", "decision_id", "action", "payment_id", "invoice_id", "amount",
        "decided_by", "decided_at", "reason",
    ),
}  # fmt: skip
KEYS = {"invoices": "invoice_id", "payments": "payment_id", "decisions": "decision_id"}
MONEY = {  # source column -> contract field
    "net_amount": "net_minor",
    "vat_amount": "vat_minor",
    "total_amount": "total_minor",
    "amount": "amount_minor",
    "fee": "fee_minor",
}


def to_source_row(table: str, row: dict) -> dict:
    # Decisions are in their payment's currency; every supported currency has 2 decimals.
    currency = row.get("currency", "SAR")
    out = {}
    for col in COLUMNS[table]:
        field = MONEY.get(col)
        if field is None:
            out[col] = row.get(col)
        else:
            minor = row.get(field)
            out[col] = None if minor is None else from_minor(int(minor), currency)
    return out


def _statement(op: Op) -> tuple[str, dict]:
    table, cols, key = op.table, COLUMNS[op.table], KEYS[op.table]
    row = to_source_row(table, op.row)
    if op.action == "insert":
        names = ", ".join(cols)
        values = ", ".join(f"%({c})s" for c in cols)
        sql = (
            f"INSERT INTO source.{table} ({names}) VALUES ({values}) "
            f"ON CONFLICT (merchant_id, {key}) DO NOTHING"
        )
    elif op.action == "update":
        sets = ", ".join(f"{c} = %({c})s" for c in cols if c not in ("merchant_id", key))
        sql = (
            f"UPDATE source.{table} SET {sets} "
            f"WHERE merchant_id = %(merchant_id)s AND {key} = %({key})s "
            f"AND updated_at < %(updated_at)s"
        )
    elif op.action == "delete":
        sql = (
            f"DELETE FROM source.{table} WHERE merchant_id = %(merchant_id)s AND {key} = %({key})s"
        )
    else:
        raise ValueError(f"unknown action {op.action}")
    return sql, row


def load(ops: Iterable[Op], dsn: str, rate: float = 0.0, batch: int = 200) -> int:
    """Apply postgres-channel ops. rate is events per second; 0 means as fast as possible."""
    import psycopg  # laptop-only dependency (local group)

    applied = 0
    started = time.monotonic()
    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            for op in ops:
                if op.channel != "postgres":
                    continue
                cur.execute(*_statement(op))
                applied += 1
                if rate:
                    conn.commit()  # one transaction per event, like a live system
                    delay = started + applied / rate - time.monotonic()
                    if delay > 0:
                        time.sleep(delay)
                elif applied % batch == 0:
                    conn.commit()
        conn.commit()
    return applied
