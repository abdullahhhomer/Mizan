"""Plain data types for the reconciliation kernel.

Money is integer minor units (halalas for SAR). Timestamps are timezone-aware;
business dates are Asia/Riyadh calendar dates.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from enum import StrEnum

RULE_VERSION = "2026.12.0"


class DocType(StrEnum):
    INVOICE = "invoice"
    CREDIT_NOTE = "credit_note"


class PaymentKind(StrEnum):
    PAYMENT = "payment"
    REFUND = "refund"
    CHARGEBACK = "chargeback"


class DecisionAction(StrEnum):
    ALLOCATE = "allocate"  # apply this payment to this invoice
    EXCLUDE = "exclude"  # never match this payment to this invoice automatically


class Method(StrEnum):
    MANUAL = "manual"
    REFERENCE = "reference"
    MULTI_REFERENCE = "multi_reference"
    INFERRED = "inferred"
    REFUND = "refund"


class ItemType(StrEnum):
    INVOICE = "invoice"
    CREDIT_NOTE = "credit_note"
    PAYMENT = "payment"
    REFUND = "refund"


class Status(StrEnum):
    OPEN = "open"
    PARTIALLY_PAID = "partially_paid"
    PAID = "paid"
    OVERPAID = "overpaid"
    NEEDS_REVIEW = "needs_review"
    REVERSED = "reversed"
    PARTIALLY_ALLOCATED = "partially_allocated"
    ALLOCATED = "allocated"
    DUPLICATE = "duplicate"
    APPLIED = "applied"
    VOID = "void"


class Reason(StrEnum):
    AWAITING_PAYMENT = "awaiting_payment"
    PENDING_REVIEW = "pending_review"
    MANUAL_DECISION = "manual_decision"
    REFERENCE_MATCH = "reference_match"
    MULTI_REFERENCE_MATCH = "multi_reference_match"
    INFERRED_MATCH = "inferred_match"
    ROUNDING_DIFFERENCE = "rounding_difference"
    PARTIAL_REFERENCES_FOUND = "partial_references_found"
    REFERENCE_NOT_FOUND = "reference_not_found"
    AMBIGUOUS_REFERENCE = "ambiguous_reference"
    AMBIGUOUS_CANDIDATES = "ambiguous_candidates"
    CONTESTED_INVOICE = "contested_invoice"
    CURRENCY_MISMATCH = "currency_mismatch"
    NO_CANDIDATE = "no_candidate"
    REFUNDED = "refunded"
    CREDIT_NOTE = "credit_note"
    CREDITED_AFTER_PAYMENT = "credited_after_payment"
    REFUND_APPLIED = "refund_applied"
    REFUND_OF_UNALLOCATED = "refund_of_unallocated"
    ORIGINAL_NOT_FOUND = "original_not_found"
    DUPLICATE_PAYMENT = "duplicate_payment"
    SOURCE_DELETED = "source_deleted"


def normalize_reference(ref: str) -> str:
    return ref.strip().upper()


def normalized_references(refs: tuple[str, ...]) -> tuple[str, ...]:
    """Distinct, non-empty references in their original order."""
    return tuple(dict.fromkeys(normalize_reference(r) for r in refs if r and r.strip()))


# --- inputs ------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Invoice:
    """An invoice or credit note as currently believed (silver state)."""

    merchant_id: str
    invoice_id: str
    invoice_number: str  # the printed reference customers quote
    doc_type: DocType
    total_minor: int
    currency: str
    issue_date: date
    customer_id: str | None = None
    original_invoice_id: str | None = None  # credit notes only
    is_deleted: bool = False

    def __post_init__(self) -> None:
        if self.total_minor <= 0:
            raise ValueError(f"{self.invoice_id}: total must be positive")


@dataclass(frozen=True, slots=True)
class Payment:
    """A payment, refund or chargeback as currently believed (silver state).

    payment_id is unique within a merchant. amount_minor is the gross amount; settlement
    fees are carried separately so a net deposit never looks like an underpayment.
    """

    merchant_id: str
    payment_id: str
    provider: str
    kind: PaymentKind
    amount_minor: int
    currency: str
    paid_at: datetime
    provider_txn_id: str | None = None
    customer_id: str | None = None
    references: tuple[str, ...] = ()
    original_payment_id: str | None = None  # refunds and chargebacks only
    fee_minor: int = 0
    is_deleted: bool = False

    def __post_init__(self) -> None:
        if self.paid_at.tzinfo is None:
            raise ValueError(f"{self.payment_id}: paid_at must be timezone-aware")
        if self.amount_minor <= 0:
            raise ValueError(f"{self.payment_id}: amount must be positive")


@dataclass(frozen=True, slots=True)
class Decision:
    """An analyst's decision. Recomputation always respects it."""

    merchant_id: str
    decision_id: str
    action: DecisionAction
    payment_id: str
    invoice_id: str
    decided_by: str
    decided_at: datetime
    reason: str = ""
    amount_minor: int | None = None  # allocate only; None means the whole remaining amount


@dataclass(frozen=True, slots=True)
class MerchantSettings:
    inference_window_days: int = 7
    amount_tolerance_minor: int = 0


# --- outputs -----------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Allocation:
    """Amount of a payment applied to an invoice. Refunds are negative."""

    merchant_id: str
    payment_id: str
    invoice_id: str
    amount_minor: int
    method: Method
    rule_version: str


@dataclass(frozen=True, slots=True)
class ItemStatus:
    """The current status of one invoice, credit note, payment or refund, with its reason.

    amount_minor:  amount due (invoice), or the item's own amount
    settled_minor: net paid (invoice), allocated (payment), applied (refund, credit note)
    balance_minor: amount - settled; negative means excess credit
    candidates:    invoice ids for review, or references that were not found
    """

    merchant_id: str
    item_type: ItemType
    item_id: str
    status: Status
    reason: Reason
    currency: str
    amount_minor: int
    settled_minor: int
    balance_minor: int
    rule_version: str
    candidates: tuple[str, ...] = ()
    related_id: str | None = None


@dataclass(frozen=True, slots=True)
class Result:
    allocations: tuple[Allocation, ...]
    statuses: tuple[ItemStatus, ...]
