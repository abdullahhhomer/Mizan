"""Matching rules: pure, deterministic and independent of input order.

The kernel gets the current facts for a set of linked items and recomputes the outcome
from scratch, so running it twice, or again after a crash, gives the same answer.

Passes, strongest evidence first:

  0. Analyst decisions: allocations are applied first and never overridden; exclusions
     remove a pair from every automatic rule.
  1. One exact invoice reference, same currency: allocate the whole payment.
  2. Several references: allocate oldest invoice first, the rest to the newest. If a
     referenced invoice has not arrived yet, the rest waits as unallocated credit.
  3. No reference: exactly one open invoice for the same customer, currency and amount
     (within tolerance) inside the window, claimed by no other payment: allocate, flagged
     as inferred.
  4. Several candidates, or a candidate claimed by another payment: needs review.
  5. No candidate: stays open and is retried whenever new data arrives.

Refunds and chargebacks are then applied against the original payment's allocations,
newest invoice first.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator, Mapping
from datetime import date, datetime
from zoneinfo import ZoneInfo

from .model import (
    RULE_VERSION,
    Allocation,
    Decision,
    DecisionAction,
    DocType,
    Invoice,
    ItemStatus,
    ItemType,
    MerchantSettings,
    Method,
    Payment,
    PaymentKind,
    Reason,
    Result,
    Status,
    normalize_reference,
    normalized_references,
)

RIYADH = ZoneInfo("Asia/Riyadh")
DEFAULT_SETTINGS = MerchantSettings()

# When several methods settled one invoice, report the one an analyst most needs to see.
_METHOD_REASONS = (
    (Method.MANUAL, Reason.MANUAL_DECISION),
    (Method.INFERRED, Reason.INFERRED_MATCH),
    (Method.MULTI_REFERENCE, Reason.MULTI_REFERENCE_MATCH),
    (Method.REFERENCE, Reason.REFERENCE_MATCH),
)

_Outcome = tuple[Status | None, Reason, tuple[str, ...]]


def business_date(ts: datetime) -> date:
    return ts.astimezone(RIYADH).date()


def reconcile(
    invoices: Iterable[Invoice],
    payments: Iterable[Payment],
    decisions: Iterable[Decision] = (),
    settings: Mapping[str, MerchantSettings] | None = None,
    rule_version: str = RULE_VERSION,
) -> Result:
    """Reconcile current facts. Merchants never see each other's items."""
    settings = settings or {}
    inv_by_m: dict[str, list[Invoice]] = defaultdict(list)
    pay_by_m: dict[str, list[Payment]] = defaultdict(list)
    dec_by_m: dict[str, list[Decision]] = defaultdict(list)
    for i in invoices:
        inv_by_m[i.merchant_id].append(i)
    for p in payments:
        pay_by_m[p.merchant_id].append(p)
    for d in decisions:
        dec_by_m[d.merchant_id].append(d)

    allocations: list[Allocation] = []
    statuses: list[ItemStatus] = []
    for m in sorted(inv_by_m.keys() | pay_by_m.keys() | dec_by_m.keys()):
        run = _MerchantRun(
            m,
            inv_by_m[m],
            pay_by_m[m],
            dec_by_m[m],
            settings.get(m, DEFAULT_SETTINGS),
            rule_version,
        )
        a, s = run.execute()
        allocations += a
        statuses += s
    allocations.sort(key=lambda a: (a.merchant_id, a.payment_id, a.invoice_id))
    statuses.sort(key=lambda s: (s.merchant_id, s.item_type, s.item_id))
    return Result(tuple(allocations), tuple(statuses))


def _require_unique(ids: list[str], what: str) -> None:
    dupes = [k for k, n in Counter(ids).items() if n > 1]
    if dupes:
        raise ValueError(f"duplicate {what} in kernel input: {dupes[:5]}")


def _ids(invoices: Iterable[Invoice]) -> tuple[str, ...]:
    return tuple(i.invoice_id for i in invoices)


class _MerchantRun:
    def __init__(
        self,
        merchant_id: str,
        invoices: list[Invoice],
        payments: list[Payment],
        decisions: list[Decision],
        settings: MerchantSettings,
        rule_version: str,
    ) -> None:
        self.m = merchant_id
        self.settings = settings
        self.rule_version = rule_version
        self.invoices = sorted(invoices, key=lambda i: i.invoice_id)
        self.payments = sorted(payments, key=lambda p: (p.paid_at, p.payment_id))
        self.decisions = sorted(decisions, key=lambda d: (d.decided_at, d.decision_id))
        _require_unique([i.invoice_id for i in self.invoices], "invoice_id")
        _require_unique([p.payment_id for p in self.payments], "payment_id")

        live = [i for i in self.invoices if not i.is_deleted]
        self.docs = {i.invoice_id: i for i in live if i.doc_type == DocType.INVOICE}
        self.credit_notes = [i for i in live if i.doc_type == DocType.CREDIT_NOTE]
        self.by_number: dict[str, list[Invoice]] = defaultdict(list)
        self.by_customer: dict[str, list[Invoice]] = defaultdict(list)
        for i in self.docs.values():
            self.by_number[normalize_reference(i.invoice_number)].append(i)
            if i.customer_id is not None:
                self.by_customer[i.customer_id].append(i)

        self.credited: dict[str, int] = defaultdict(int)
        for c in self.credit_notes:
            if c.original_invoice_id in self.docs:
                self.credited[c.original_invoice_id] += c.total_minor
        self.amount_due = {k: i.total_minor - self.credited[k] for k, i in self.docs.items()}

        # One provider transaction stored under several rows: keep the earliest row.
        self.duplicate_of: dict[str, str] = {}
        txns: dict[tuple[str, str, str], list[Payment]] = defaultdict(list)
        for p in self.payments:
            if not p.is_deleted and p.provider_txn_id:
                txns[(p.provider, p.provider_txn_id, p.kind)].append(p)
        for group in txns.values():
            for dup in group[1:]:
                self.duplicate_of[dup.payment_id] = group[0].payment_id
        canonical = [
            p for p in self.payments if not p.is_deleted and p.payment_id not in self.duplicate_of
        ]
        self.money = [p for p in canonical if p.kind == PaymentKind.PAYMENT]
        self.money_by_id = {p.payment_id: p for p in self.money}
        self.refunds = [p for p in canonical if p.kind != PaymentKind.PAYMENT]

        self.excluded = {
            (d.payment_id, d.invoice_id)
            for d in self.decisions
            if d.action == DecisionAction.EXCLUDE
        }

        # working state
        self.alloc: dict[tuple[str, str], list] = {}  # (payment, invoice) -> [amount, method]
        self.paid_to_invoice: dict[str, int] = defaultdict(int)
        self.refunded_from_invoice: dict[str, int] = defaultdict(int)
        self.applied_by_payment: dict[str, int] = defaultdict(int)
        self.outcome: dict[str, _Outcome] = {}
        self.review_invoices: set[str] = set()
        self.pending_review_invoices: set[str] = set()

    # --- helpers ---------------------------------------------------------------------

    def _add(self, payment_id: str, invoice_id: str, amount: int, method: Method) -> None:
        if amount == 0:
            return
        key = (payment_id, invoice_id)
        if key in self.alloc:
            self.alloc[key][0] += amount
        else:
            self.alloc[key] = [amount, method]
        self.applied_by_payment[payment_id] += abs(amount)
        if amount > 0:
            self.paid_to_invoice[invoice_id] += amount
        else:
            self.refunded_from_invoice[invoice_id] -= amount

    def _open_due(self, invoice_id: str) -> int:
        return self.amount_due[invoice_id] - self.paid_to_invoice[invoice_id]

    def _status(
        self,
        item_type: ItemType,
        item_id: str,
        status: Status,
        reason: Reason,
        currency: str,
        amount: int,
        settled: int,
        candidates: tuple[str, ...] = (),
        related_id: str | None = None,
    ) -> ItemStatus:
        return ItemStatus(
            self.m,
            item_type,
            item_id,
            status,
            reason,
            currency,
            amount,
            settled,
            amount - settled,
            self.rule_version,
            candidates,
            related_id,
        )

    # --- passes ----------------------------------------------------------------------

    def execute(self) -> tuple[list[Allocation], list[ItemStatus]]:
        self._apply_manual()
        self._apply_references()
        self._apply_inferred()
        self._apply_refunds()
        allocations = [
            Allocation(self.m, pid, iid, amount, method, self.rule_version)
            for (pid, iid), (amount, method) in self.alloc.items()
            if amount != 0
        ]
        statuses = [*self._invoice_statuses(), *self._payment_statuses()]
        return allocations, statuses

    def _apply_manual(self) -> None:
        by_payment: dict[str, list[Decision]] = defaultdict(list)
        for d in self.decisions:
            if d.action == DecisionAction.ALLOCATE:
                by_payment[d.payment_id].append(d)
        for p in self.money:
            remaining = p.amount_minor
            applied = False
            for d in by_payment.get(p.payment_id, ()):
                if d.invoice_id not in self.docs or remaining == 0:
                    continue
                amount = remaining if d.amount_minor is None else min(d.amount_minor, remaining)
                if amount <= 0:
                    continue
                self._add(p.payment_id, d.invoice_id, amount, Method.MANUAL)
                remaining -= amount
                applied = True
            if applied:
                self.outcome[p.payment_id] = (None, Reason.MANUAL_DECISION, ())

    def _apply_references(self) -> None:
        for p in self.money:
            if p.payment_id in self.outcome:
                continue
            refs = normalized_references(p.references)
            if not refs:
                continue
            targets: list[Invoice] = []
            missing: list[str] = []
            ambiguous: list[Invoice] = []
            for ref in refs:
                found = [
                    i
                    for i in self.by_number.get(ref, ())
                    if (p.payment_id, i.invoice_id) not in self.excluded
                ]
                if len(found) > 1:
                    ambiguous += found
                elif found:
                    targets.append(found[0])
                else:
                    missing.append(ref)
            if ambiguous:
                self.outcome[p.payment_id] = (
                    Status.NEEDS_REVIEW,
                    Reason.AMBIGUOUS_REFERENCE,
                    _ids(ambiguous),
                )
                self.pending_review_invoices.update(_ids(ambiguous))
            else:
                self._allocate_by_reference(p, targets, missing)

    def _allocate_by_reference(
        self, p: Payment, targets: list[Invoice], missing: list[str]
    ) -> None:
        pid = p.payment_id
        if not targets:
            self.outcome[pid] = (None, Reason.REFERENCE_NOT_FOUND, tuple(missing))
            return
        wrong_currency = [t for t in targets if t.currency != p.currency]
        if wrong_currency:
            self.outcome[pid] = (Status.NEEDS_REVIEW, Reason.CURRENCY_MISMATCH, _ids(targets))
            self.review_invoices.update(_ids(wrong_currency))
            return
        if len(targets) == 1 and not missing:
            self._add(pid, targets[0].invoice_id, p.amount_minor, Method.REFERENCE)
            self.outcome[pid] = (None, Reason.REFERENCE_MATCH, ())
            return
        ordered = sorted(targets, key=lambda i: (i.issue_date, i.invoice_id))
        remaining = p.amount_minor
        for inv in ordered:
            take = min(remaining, max(self._open_due(inv.invoice_id), 0))
            self._add(pid, inv.invoice_id, take, Method.MULTI_REFERENCE)
            remaining -= take
        if remaining and not missing:
            self._add(pid, ordered[-1].invoice_id, remaining, Method.MULTI_REFERENCE)
        reason = Reason.PARTIAL_REFERENCES_FOUND if missing else Reason.MULTI_REFERENCE_MATCH
        self.outcome[pid] = (None, reason, tuple(missing))

    def _is_candidate(self, p: Payment, inv: Invoice, day: date) -> bool:
        if inv.currency != p.currency or (p.payment_id, inv.invoice_id) in self.excluded:
            return False
        if abs((day - inv.issue_date).days) > self.settings.inference_window_days:
            return False
        due = self._open_due(inv.invoice_id)
        return due > 0 and abs(due - p.amount_minor) <= self.settings.amount_tolerance_minor

    def _apply_inferred(self) -> None:
        # Candidates are found against one fixed state, then decided together, so the
        # result never depends on which payment happens to be looked at first.
        candidates: dict[str, list[Invoice]] = {}
        for p in self.money:
            if p.payment_id in self.outcome:
                continue
            if p.customer_id is None:
                self.outcome[p.payment_id] = (None, Reason.NO_CANDIDATE, ())
                continue
            day = business_date(p.paid_at)
            candidates[p.payment_id] = [
                i for i in self.by_customer.get(p.customer_id, ()) if self._is_candidate(p, i, day)
            ]
        claims = Counter(i.invoice_id for found in candidates.values() for i in found)
        for pid, found in candidates.items():
            ids = _ids(found)
            if len(ids) == 1 and claims[ids[0]] == 1:
                self._add(pid, ids[0], self.money_by_id[pid].amount_minor, Method.INFERRED)
                self.outcome[pid] = (None, Reason.INFERRED_MATCH, ())
            elif ids:
                reason = Reason.AMBIGUOUS_CANDIDATES if len(ids) > 1 else Reason.CONTESTED_INVOICE
                self.outcome[pid] = (Status.NEEDS_REVIEW, reason, ids)
                self.pending_review_invoices.update(ids)
            else:
                self.outcome[pid] = (None, Reason.NO_CANDIDATE, ())

    def _apply_refunds(self) -> None:
        refunded_pair: dict[tuple[str, str], int] = defaultdict(int)
        for r in self.refunds:
            orig_id = self.duplicate_of.get(r.original_payment_id or "", r.original_payment_id)
            orig = self.money_by_id.get(orig_id) if orig_id else None
            if orig is None:
                self.outcome[r.payment_id] = (None, Reason.ORIGINAL_NOT_FOUND, ())
                continue
            if r.currency != orig.currency:
                self.outcome[r.payment_id] = (
                    Status.NEEDS_REVIEW,
                    Reason.CURRENCY_MISMATCH,
                    (orig.payment_id,),
                )
                continue
            allocated = sorted(
                (
                    (iid, amount)
                    for (pid, iid), (amount, _) in self.alloc.items()
                    if pid == orig.payment_id and amount > 0
                ),
                key=lambda x: (self.docs[x[0]].issue_date, x[0]),
                reverse=True,
            )
            remaining = r.amount_minor
            for iid, amount in allocated:
                take = min(remaining, amount - refunded_pair[(orig.payment_id, iid)])
                if take > 0:
                    self._add(r.payment_id, iid, -take, Method.REFUND)
                    refunded_pair[(orig.payment_id, iid)] += take
                    remaining -= take
            reason = Reason.REFUND_APPLIED if remaining == 0 else Reason.REFUND_OF_UNALLOCATED
            self.outcome[r.payment_id] = (None, reason, ())

    # --- statuses --------------------------------------------------------------------

    def _invoice_statuses(self) -> Iterator[ItemStatus]:
        tol = self.settings.amount_tolerance_minor
        methods: dict[str, set[Method]] = defaultdict(set)
        for (_, iid), (amount, method) in self.alloc.items():
            if amount > 0:
                methods[iid].add(method)

        for i in self.invoices:
            is_cn = i.doc_type == DocType.CREDIT_NOTE
            item_type = ItemType.CREDIT_NOTE if is_cn else ItemType.INVOICE
            if i.is_deleted:
                yield self._status(
                    item_type,
                    i.invoice_id,
                    Status.VOID,
                    Reason.SOURCE_DELETED,
                    i.currency,
                    i.total_minor,
                    0,
                )
                continue
            if is_cn:
                if i.original_invoice_id in self.docs:
                    status, reason, settled = Status.APPLIED, Reason.CREDIT_NOTE, i.total_minor
                else:
                    status, reason, settled = Status.OPEN, Reason.ORIGINAL_NOT_FOUND, 0
                yield self._status(
                    item_type,
                    i.invoice_id,
                    status,
                    reason,
                    i.currency,
                    i.total_minor,
                    settled,
                    related_id=i.original_invoice_id,
                )
                continue

            iid = i.invoice_id
            due = self.amount_due[iid]
            refunded = self.refunded_from_invoice[iid]
            net = self.paid_to_invoice[iid] - refunded
            if iid in self.review_invoices:
                status, reason = Status.NEEDS_REVIEW, Reason.CURRENCY_MISMATCH
            elif refunded and net < due - tol:
                status, reason = Status.REVERSED, Reason.REFUNDED
            elif due <= 0:  # fully credited
                if net > 0:
                    status, reason = Status.OVERPAID, Reason.CREDITED_AFTER_PAYMENT
                else:
                    status, reason = Status.REVERSED, Reason.CREDIT_NOTE
            elif net <= 0:
                status = Status.OPEN
                pending = iid in self.pending_review_invoices
                reason = Reason.PENDING_REVIEW if pending else Reason.AWAITING_PAYMENT
            else:
                reason = next(r for m, r in _METHOD_REASONS if m in methods[iid])
                if abs(net - due) <= tol:
                    status = Status.PAID
                    if net != due:
                        reason = Reason.ROUNDING_DIFFERENCE
                elif net < due:
                    status = Status.PARTIALLY_PAID
                else:
                    status = Status.OVERPAID
            yield self._status(ItemType.INVOICE, iid, status, reason, i.currency, due, net)

    def _payment_statuses(self) -> Iterator[ItemStatus]:
        for p in self.payments:
            is_payment = p.kind == PaymentKind.PAYMENT
            item_type = ItemType.PAYMENT if is_payment else ItemType.REFUND
            related = None if is_payment else p.original_payment_id
            if p.is_deleted:
                yield self._status(
                    item_type,
                    p.payment_id,
                    Status.VOID,
                    Reason.SOURCE_DELETED,
                    p.currency,
                    p.amount_minor,
                    0,
                    related_id=related,
                )
                continue
            if p.payment_id in self.duplicate_of:
                yield self._status(
                    item_type,
                    p.payment_id,
                    Status.DUPLICATE,
                    Reason.DUPLICATE_PAYMENT,
                    p.currency,
                    p.amount_minor,
                    0,
                    related_id=self.duplicate_of[p.payment_id],
                )
                continue
            status, reason, candidates = self.outcome[p.payment_id]
            applied = self.applied_by_payment[p.payment_id]
            if status is None:
                if not is_payment:
                    status = Status.OPEN if reason == Reason.ORIGINAL_NOT_FOUND else Status.APPLIED
                elif applied == 0:
                    status = Status.OPEN
                elif applied < p.amount_minor:
                    status = Status.PARTIALLY_ALLOCATED
                else:
                    status = Status.ALLOCATED
            yield self._status(
                item_type,
                p.payment_id,
                status,
                reason,
                p.currency,
                p.amount_minor,
                applied,
                candidates,
                related,
            )
