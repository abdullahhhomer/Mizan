"""One test per rule and edge case, on small hand-written facts."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import pytest

from mizan.kernel import (
    RULE_VERSION,
    Decision,
    DecisionAction,
    DocType,
    Invoice,
    MerchantSettings,
    Method,
    Payment,
    PaymentKind,
    Reason,
    Status,
    reconcile,
)

M = "M001"
DAY = date(2026, 11, 10)
NOON = datetime(2026, 11, 10, 9, 0, tzinfo=UTC)  # 12:00 in Riyadh


def inv(
    n: int,
    total: int = 115_00,
    *,
    customer: str | None = "C1",
    day: date = DAY,
    currency: str = "SAR",
    merchant: str = M,
    deleted: bool = False,
) -> Invoice:
    return Invoice(
        merchant,
        f"I{n}",
        f"INV-2026-{n:06d}",
        DocType.INVOICE,
        total,
        currency,
        day,
        customer,
        is_deleted=deleted,
    )


def credit(n: int, original: str, total: int) -> Invoice:
    return Invoice(
        M,
        f"CN{n}",
        f"CN-2026-{n:06d}",
        DocType.CREDIT_NOTE,
        total,
        "SAR",
        DAY,
        "C1",
        original_invoice_id=original,
    )


def pay(
    pid: str,
    amount: int,
    *refs: int,
    customer: str | None = None,
    at: datetime = NOON,
    currency: str = "SAR",
    txn: str | None = None,
    merchant: str = M,
    kind: PaymentKind = PaymentKind.PAYMENT,
    original: str | None = None,
) -> Payment:
    return Payment(
        merchant,
        pid,
        "mada",
        kind,
        amount,
        currency,
        at,
        txn or pid,
        customer,
        tuple(f"INV-2026-{r:06d}" for r in refs),
        original,
    )


def refund(rid: str, amount: int, original: str) -> Payment:
    return pay(rid, amount, at=NOON + timedelta(days=5), kind=PaymentKind.REFUND, original=original)


def decision(action: DecisionAction, pid: str, iid: str, amount: int | None = None) -> Decision:
    return Decision(
        M, f"D-{pid}-{iid}", action, pid, iid, "analyst", NOON + timedelta(days=1), "test", amount
    )


def status(result, item_id: str):
    matches = [s for s in result.statuses if s.item_id == item_id]
    assert len(matches) == 1, f"expected one status for {item_id}"
    return matches[0]


def allocations(result) -> dict[tuple[str, str], int]:
    return {(a.payment_id, a.invoice_id): a.amount_minor for a in result.allocations}


# --- rule 1: exact reference ----------------------------------------


def test_exact_reference_allocates_whole_payment():
    r = reconcile([inv(1)], [pay("P1", 115_00, 1)])
    assert allocations(r) == {("P1", "I1"): 115_00}
    assert r.allocations[0].method == Method.REFERENCE
    assert r.allocations[0].rule_version == RULE_VERSION
    s = status(r, "I1")
    assert (s.status, s.reason, s.balance_minor) == (Status.PAID, Reason.REFERENCE_MATCH, 0)
    assert status(r, "P1").status == Status.ALLOCATED


def test_reference_is_matched_case_insensitively():
    p = Payment(
        M, "P1", "mada", PaymentKind.PAYMENT, 115_00, "SAR", NOON, references=(" inv-2026-000001 ",)
    )
    assert allocations(reconcile([inv(1)], [p])) == {("P1", "I1"): 115_00}


def test_overpayment_by_reference_keeps_excess_visible():
    r = reconcile([inv(1)], [pay("P1", 120_00, 1)])
    s = status(r, "I1")
    assert (s.status, s.balance_minor) == (Status.OVERPAID, -5_00)


def test_part_payment_by_reference():
    r = reconcile([inv(1)], [pay("P1", 50_00, 1)])
    assert status(r, "I1").status == Status.PARTIALLY_PAID
    assert status(r, "I1").balance_minor == 65_00


def test_currency_mismatch_goes_to_review_and_is_not_allocated():
    r = reconcile([inv(1)], [pay("P1", 30_67, 1, currency="USD")])
    assert r.allocations == ()
    assert status(r, "P1").status == Status.NEEDS_REVIEW
    assert status(r, "P1").reason == Reason.CURRENCY_MISMATCH
    assert status(r, "I1").status == Status.NEEDS_REVIEW


# --- rule 2: several references ----------------------------------------


def test_several_references_pay_oldest_first_and_rest_to_newest():
    invoices = [inv(1, 100_00, day=DAY), inv(2, 100_00, day=DAY + timedelta(days=1))]
    r = reconcile(invoices, [pay("P1", 230_00, 2, 1)])
    assert allocations(r) == {("P1", "I1"): 100_00, ("P1", "I2"): 130_00}
    assert status(r, "I2").status == Status.OVERPAID


def test_several_references_underpaid_leaves_newest_partly_open():
    invoices = [inv(1, 100_00, day=DAY), inv(2, 100_00, day=DAY + timedelta(days=1))]
    r = reconcile(invoices, [pay("P1", 150_00, 1, 2)])
    assert allocations(r) == {("P1", "I1"): 100_00, ("P1", "I2"): 50_00}
    assert status(r, "I1").status == Status.PAID
    assert status(r, "I2").status == Status.PARTIALLY_PAID


def test_missing_reference_holds_the_rest_until_the_invoice_arrives():
    p = pay("P1", 200_00, 1, 2)
    before = reconcile([inv(1, 100_00)], [p])
    assert allocations(before) == {("P1", "I1"): 100_00}
    assert status(before, "P1").status == Status.PARTIALLY_ALLOCATED
    assert status(before, "P1").reason == Reason.PARTIAL_REFERENCES_FOUND
    assert status(before, "P1").candidates == ("INV-2026-000002",)

    after = reconcile([inv(1, 100_00), inv(2, 100_00)], [p])
    assert allocations(after) == {("P1", "I1"): 100_00, ("P1", "I2"): 100_00}
    assert status(after, "P1").status == Status.ALLOCATED


# --- rule 3, 4, 5: no reference ----------------------------------------


def test_unique_candidate_is_inferred():
    r = reconcile([inv(1)], [pay("P1", 115_00, customer="C1", at=NOON + timedelta(days=3))])
    assert r.allocations[0].method == Method.INFERRED
    assert status(r, "I1").reason == Reason.INFERRED_MATCH


def test_two_candidates_go_to_review_and_nothing_is_guessed():
    r = reconcile([inv(1), inv(2)], [pay("P1", 115_00, customer="C1")])
    assert r.allocations == ()
    s = status(r, "P1")
    assert (s.status, s.reason, s.candidates) == (
        Status.NEEDS_REVIEW,
        Reason.AMBIGUOUS_CANDIDATES,
        ("I1", "I2"),
    )
    assert status(r, "I1").reason == Reason.PENDING_REVIEW


def test_two_payments_claiming_one_invoice_both_go_to_review():
    payments = [pay("P1", 115_00, customer="C1"), pay("P2", 115_00, customer="C1")]
    r = reconcile([inv(1)], payments)
    assert r.allocations == ()
    assert {status(r, p).reason for p in ("P1", "P2")} == {Reason.CONTESTED_INVOICE}


def test_outside_window_or_other_customer_or_amount_is_no_candidate():
    late = pay("P1", 115_00, customer="C1", at=NOON + timedelta(days=8))
    other_customer = pay("P2", 115_00, customer="C2")
    other_amount = pay("P3", 115_01, customer="C1")
    no_customer = pay("P4", 115_00)
    r = reconcile([inv(1)], [late, other_customer, other_amount, no_customer])
    assert r.allocations == ()
    for pid in ("P1", "P2", "P3", "P4"):
        assert (status(r, pid).status, status(r, pid).reason) == (Status.OPEN, Reason.NO_CANDIDATE)


def test_window_uses_riyadh_business_dates():
    # 21:30 UTC on day 7 is 00:30 on day 8 in Riyadh: outside a 7 day window.
    at = datetime(2026, 11, 17, 21, 30, tzinfo=UTC)
    assert reconcile([inv(1)], [pay("P1", 115_00, customer="C1", at=at)]).allocations == ()
    at = datetime(2026, 11, 17, 20, 30, tzinfo=UTC)  # 23:30 Riyadh, day 7
    assert len(reconcile([inv(1)], [pay("P1", 115_00, customer="C1", at=at)]).allocations) == 1


def test_amount_tolerance_is_a_merchant_setting():
    p = pay("P1", 114_99, customer="C1")
    assert reconcile([inv(1)], [p]).allocations == ()
    r = reconcile([inv(1)], [p], settings={M: MerchantSettings(amount_tolerance_minor=1)})
    s = status(r, "I1")
    assert (s.status, s.reason) == (Status.PAID, Reason.ROUNDING_DIFFERENCE)


def test_reference_payments_are_applied_before_inference():
    # P1 pays I1 by reference, so the unreferenced P2 is left with one candidate.
    invoices = [inv(1), inv(2)]
    payments = [pay("P2", 115_00, customer="C1"), pay("P1", 115_00, 1, at=NOON + timedelta(1))]
    assert allocations(reconcile(invoices, payments)) == {
        ("P1", "I1"): 115_00,
        ("P2", "I2"): 115_00,
    }


# --- early payments ----------------------------------------


def test_payment_before_its_invoice_waits_then_matches():
    p = pay("P1", 115_00, 1)
    before = reconcile([], [p])
    assert (status(before, "P1").status, status(before, "P1").reason) == (
        Status.OPEN,
        Reason.REFERENCE_NOT_FOUND,
    )
    assert status(reconcile([inv(1)], [p]), "I1").status == Status.PAID


# --- refunds and credit notes ----------------------------------------


def test_full_refund_reverses_the_invoice():
    r = reconcile([inv(1)], [pay("P1", 115_00, 1), refund("R1", 115_00, "P1")])
    assert allocations(r) == {("P1", "I1"): 115_00, ("R1", "I1"): -115_00}
    s = status(r, "I1")
    assert (s.status, s.reason, s.settled_minor) == (Status.REVERSED, Reason.REFUNDED, 0)
    assert status(r, "R1").status == Status.APPLIED


def test_refunds_never_exceed_what_was_allocated():
    payments = [pay("P1", 115_00, 1), refund("R1", 100_00, "P1"), refund("R2", 100_00, "P1")]
    r = reconcile([inv(1)], payments)
    assert allocations(r)[("R2", "I1")] == -15_00
    assert status(r, "R2").reason == Reason.REFUND_OF_UNALLOCATED


def test_refund_without_its_original_stays_open():
    r = reconcile([], [refund("R1", 10_00, "P-unknown")])
    assert (status(r, "R1").status, status(r, "R1").reason) == (
        Status.OPEN,
        Reason.ORIGINAL_NOT_FOUND,
    )


def test_credit_note_reduces_amount_due():
    r = reconcile([inv(1), credit(1, "I1", 15_00)], [pay("P1", 100_00, 1)])
    s = status(r, "I1")
    assert (s.status, s.amount_minor) == (Status.PAID, 100_00)
    assert status(r, "CN1").status == Status.APPLIED


def test_full_credit_note_reverses_an_unpaid_invoice():
    r = reconcile([inv(1), credit(1, "I1", 115_00)], [])
    assert (status(r, "I1").status, status(r, "I1").reason) == (Status.REVERSED, Reason.CREDIT_NOTE)


def test_full_credit_after_payment_leaves_credit():
    r = reconcile([inv(1), credit(1, "I1", 115_00)], [pay("P1", 115_00, 1)])
    s = status(r, "I1")
    assert (s.status, s.reason, s.balance_minor) == (
        Status.OVERPAID,
        Reason.CREDITED_AFTER_PAYMENT,
        -115_00,
    )


# --- duplicates and deletes ----------------------------------------


def test_one_provider_transaction_under_two_rows_counts_once():
    payments = [pay("P1", 115_00, 1, txn="T1"), pay("P2", 115_00, 1, txn="T1")]
    r = reconcile([inv(1)], payments)
    assert allocations(r) == {("P1", "I1"): 115_00}
    s = status(r, "P2")
    assert (s.status, s.related_id) == (Status.DUPLICATE, "P1")


def test_refund_of_a_duplicate_row_applies_to_the_kept_row():
    payments = [
        pay("P1", 115_00, 1, txn="T1"),
        pay("P2", 115_00, 1, txn="T1"),
        refund("R1", 115_00, "P2"),
    ]
    assert allocations(reconcile([inv(1)], payments))[("R1", "I1")] == -115_00


def test_deleting_an_invoice_retires_its_allocation():
    r = reconcile([inv(1, deleted=True)], [pay("P1", 115_00, 1)])
    assert r.allocations == ()
    assert (status(r, "I1").status, status(r, "I1").reason) == (Status.VOID, Reason.SOURCE_DELETED)
    assert status(r, "P1").status == Status.OPEN


# --- analyst decisions ----------------------------------------


def test_manual_allocation_resolves_review_and_survives_recompute():
    payments = [pay("P1", 115_00, customer="C1")]
    d = decision(DecisionAction.ALLOCATE, "P1", "I2")
    r = reconcile([inv(1), inv(2)], payments, [d])
    assert allocations(r) == {("P1", "I2"): 115_00}
    assert r.allocations[0].method == Method.MANUAL
    assert status(r, "I2").reason == Reason.MANUAL_DECISION


def test_manual_allocation_beats_a_reference():
    d = decision(DecisionAction.ALLOCATE, "P1", "I2", amount=40_00)
    r = reconcile([inv(1), inv(2)], [pay("P1", 115_00, 1)], [d])
    assert allocations(r) == {("P1", "I2"): 40_00}
    assert status(r, "P1").status == Status.PARTIALLY_ALLOCATED


def test_exclusion_removes_a_candidate():
    d = decision(DecisionAction.EXCLUDE, "P1", "I1")
    r = reconcile([inv(1), inv(2)], [pay("P1", 115_00, customer="C1")], [d])
    assert allocations(r) == {("P1", "I2"): 115_00}


# --- isolation and input checks ----------------------------------------


def test_same_invoice_number_in_two_merchants_never_crosses():
    invoices = [inv(1, merchant="M001"), inv(1, merchant="M002")]
    payments = [pay("P1", 115_00, 1, merchant="M002")]
    r = reconcile(invoices, payments)
    assert [(a.merchant_id, a.invoice_id) for a in r.allocations] == [("M002", "I1")]
    paid = {(s.merchant_id, s.status) for s in r.statuses if s.item_id == "I1"}
    assert paid == {("M001", Status.OPEN), ("M002", Status.PAID)}


def test_duplicate_keys_in_input_are_rejected():
    with pytest.raises(ValueError, match="duplicate invoice_id"):
        reconcile([inv(1), inv(1)], [])


def test_naive_timestamps_are_rejected():
    with pytest.raises(ValueError, match="timezone"):
        Payment(M, "P1", "mada", PaymentKind.PAYMENT, 1, "SAR", datetime(2026, 11, 1))
