"""Turn contract rows (plain dicts) into kernel facts.

Rows use the canonical contract shape: amounts as integer minor units in *_minor fields,
dates and timestamps as date/datetime objects or ISO strings. The same functions are used
by the generator, the tests and the Spark job, so there is one input shape everywhere.
"""

from __future__ import annotations

import re
from datetime import UTC, date, datetime
from typing import Any

from mizan.kernel import Decision, DecisionAction, DocType, Invoice, Payment, PaymentKind

REFERENCE_PATTERN = re.compile(r"\b(?:INV|CN)-\d{4}-\d{6}\b", re.IGNORECASE)


def extract_references(text: str | None) -> tuple[str, ...]:
    """Invoice numbers quoted in free text, such as a bank transfer narrative."""
    if not text:
        return ()
    return tuple(dict.fromkeys(m.upper() for m in REFERENCE_PATTERN.findall(text)))


def as_date(value: Any) -> date:
    if isinstance(value, datetime):
        raise TypeError("expected a business date, got a timestamp")
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value))


def as_utc(value: Any) -> datetime:
    ts = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    if ts.tzinfo is None:
        raise ValueError(f"timestamp without a time zone: {value!r}")
    return ts.astimezone(UTC)


def _opt(row: dict, key: str) -> Any:
    value = row.get(key)
    return None if value in ("", None) else value


def invoice_from_row(row: dict) -> Invoice:
    return Invoice(
        merchant_id=row["merchant_id"],
        invoice_id=row["invoice_id"],
        invoice_number=row["invoice_number"],
        doc_type=DocType(row["doc_type"]),
        total_minor=int(row["total_minor"]),
        currency=row["currency"],
        issue_date=as_date(row["issue_date"]),
        customer_id=_opt(row, "customer_id"),
        original_invoice_id=_opt(row, "original_invoice_id"),
        is_deleted=bool(row.get("is_deleted", False)),
    )


def payment_from_row(row: dict) -> Payment:
    return Payment(
        merchant_id=row["merchant_id"],
        payment_id=row["payment_id"],
        provider=row["provider"],
        kind=PaymentKind(row["kind"]),
        amount_minor=int(row["amount_minor"]),
        currency=row["currency"],
        paid_at=as_utc(row["paid_at"]),
        provider_txn_id=_opt(row, "provider_txn_id"),
        customer_id=_opt(row, "customer_id"),
        references=extract_references(row.get("reference_text")),
        original_payment_id=_opt(row, "original_payment_id"),
        fee_minor=int(row.get("fee_minor") or 0),
        is_deleted=bool(row.get("is_deleted", False)),
    )


def decision_from_row(row: dict) -> Decision:
    amount = _opt(row, "amount_minor")
    return Decision(
        merchant_id=row["merchant_id"],
        decision_id=row["decision_id"],
        action=DecisionAction(row["action"]),
        payment_id=row["payment_id"],
        invoice_id=row["invoice_id"],
        decided_by=row["decided_by"],
        decided_at=as_utc(row["decided_at"]),
        reason=row.get("reason") or "",
        amount_minor=None if amount is None else int(amount),
    )
