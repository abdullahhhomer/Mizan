"""Business scenarios. Each one writes source records, the true allocation and the status
the platform should show. Weights are a rough guess at a real merchant mix."""

from __future__ import annotations

from collections.abc import Callable
from datetime import timedelta

from .core import OTHER_PROVIDERS, Builder, Merchant


def exact(b: Builder, m: Merchant) -> None:
    t, c = b.moment(), b.customer(m)
    inv = b.invoice(m, c, t)
    p = b.payment(
        m, t + b.lag(96), inv["total_minor"], customer=b.maybe(c), refs=[inv["invoice_number"]]
    )
    b.true_pair("exact", p, inv, inv["total_minor"])
    b.expect("exact", "invoice", inv, "paid")
    b.expect("exact", "payment", p, "allocated")


def inferred(b: Builder, m: Merchant) -> None:
    """No reference: the customer, amount and date identify the invoice."""
    t, c = b.moment(), b.customer(m)
    inv = b.invoice(m, c, t)
    amount = inv["total_minor"]
    tol = m.settings.amount_tolerance_minor
    if tol and b.rng.random() < 0.5:
        amount -= b.rng.randint(1, tol)  # rounding by the payer
    window_hours = 24 * (m.settings.inference_window_days - 1)
    p = b.payment(
        m,
        t + timedelta(hours=b.rng.uniform(1, window_hours)),
        amount,
        customer=c,
        provider=b.rng.choice(OTHER_PROVIDERS),
    )
    b.true_pair("inferred", p, inv, amount)
    b.expect("inferred", "invoice", inv, "paid")
    b.expect("inferred", "payment", p, "allocated")


def multi_reference(b: Builder, m: Merchant) -> None:
    """One bank transfer settles several invoices."""
    t, c = b.moment(), b.customer(m)
    invs = [b.invoice(m, c, t + timedelta(days=d)) for d in range(b.rng.choice((2, 2, 3)))]
    total = sum(i["total_minor"] for i in invs)
    p = b.payment(
        m,
        t + timedelta(days=len(invs)) + b.lag(48),
        total,
        customer=c,
        refs=[i["invoice_number"] for i in invs],
        provider="bank_transfer",
    )
    for inv in invs:
        b.true_pair("multi_reference", p, inv, inv["total_minor"])
        b.expect("multi_reference", "invoice", inv, "paid")
    b.expect("multi_reference", "payment", p, "allocated")


def partial(b: Builder, m: Merchant) -> None:
    """An instalment, sometimes followed by the rest."""
    t, c = b.moment(), b.customer(m)
    inv = b.invoice(m, c, t)
    total = inv["total_minor"]
    first = total * b.rng.randint(30, 80) // 100
    p1 = b.payment(m, t + b.lag(48), first, customer=c, refs=[inv["invoice_number"]])
    b.true_pair("partial", p1, inv, first)
    b.expect("partial", "payment", p1, "allocated")
    if b.rng.random() < 0.5:
        p2 = b.payment(
            m,
            t + timedelta(days=5) + b.lag(48),
            total - first,
            customer=c,
            refs=[inv["invoice_number"]],
        )
        b.true_pair("partial", p2, inv, total - first)
        b.expect("partial", "invoice", inv, "paid")
    else:
        b.expect("partial", "invoice", inv, "partially_paid")


def overpaid(b: Builder, m: Merchant) -> None:
    t, c = b.moment(), b.customer(m)
    inv = b.invoice(m, c, t)
    amount = inv["total_minor"] + b.rng.randint(1_00, 50_00)
    p = b.payment(m, t + b.lag(72), amount, customer=c, refs=[inv["invoice_number"]])
    b.true_pair("overpaid", p, inv, amount)
    b.expect("overpaid", "invoice", inv, "overpaid")
    b.expect("overpaid", "payment", p, "allocated")


def early_payment(b: Builder, m: Merchant) -> None:
    """The invoice system was offline: the payment arrives three days before the invoice."""
    t, c = b.moment(), b.customer(m)
    inv = b.invoice(m, c, t, committed_at=t + timedelta(days=3))
    p = b.payment(
        m, t + b.lag(24), inv["total_minor"], customer=b.maybe(c), refs=[inv["invoice_number"]]
    )
    b.true_pair("early_payment", p, inv, inv["total_minor"])
    b.expect("early_payment", "invoice", inv, "paid")
    b.expect("early_payment", "payment", p, "allocated")


def credit_note(b: Builder, m: Merchant) -> None:
    t, c = b.moment(), b.customer(m)
    inv = b.invoice(m, c, t)
    total = inv["total_minor"]
    credit = max(1, total * b.rng.randint(10, 50) // 100)
    cn = b.invoice(m, c, t + timedelta(days=1), total=credit, credit_for=inv)
    p = b.payment(
        m,
        t + timedelta(days=2) + b.lag(48),
        total - credit,
        customer=c,
        refs=[inv["invoice_number"]],
    )
    b.true_pair("credit_note", p, inv, total - credit)
    b.expect("credit_note", "invoice", inv, "paid")
    b.expect("credit_note", "credit_note", cn, "applied")


def refund(b: Builder, m: Merchant) -> None:
    t, c = b.moment(), b.customer(m)
    inv = b.invoice(m, c, t)
    total = inv["total_minor"]
    p = b.payment(
        m, t + b.lag(24), total, customer=c, refs=[inv["invoice_number"]], provider="mada"
    )
    amount = total if b.rng.random() < 0.5 else total * b.rng.randint(20, 60) // 100
    r = b.payment(
        m, t + timedelta(days=b.rng.randint(5, 10)), amount, customer=c, kind="refund", original=p
    )
    b.true_pair("refund", p, inv, total)
    b.expect("refund", "invoice", inv, "reversed")
    b.expect("refund", "refund", r, "applied")


def duplicate(b: Builder, m: Merchant) -> None:
    """An application retry stores one provider transaction twice."""
    t, c = b.moment(), b.customer(m)
    inv = b.invoice(m, c, t)
    p = b.payment(
        m,
        t + b.lag(24),
        inv["total_minor"],
        customer=c,
        refs=[inv["invoice_number"]],
        provider="visa",
    )
    dup = b.payment(
        m,
        p["paid_at"],
        inv["total_minor"],
        customer=c,
        refs=[inv["invoice_number"]],
        provider="visa",
        txn_id=p["provider_txn_id"],
        committed_at=p["updated_at"] + timedelta(seconds=45),
    )
    b.true_pair("duplicate", p, inv, inv["total_minor"])
    b.expect("duplicate", "invoice", inv, "paid")
    b.expect("duplicate", "payment", dup, "duplicate")


def ambiguous(b: Builder, m: Merchant) -> None:
    """Two open invoices with the same amount: never guess. Half get an analyst decision."""
    t, c = b.moment(), b.customer(m)
    total = b.amount()
    inv1 = b.invoice(m, c, t, total=total)
    inv2 = b.invoice(m, c, t + timedelta(hours=26), total=total)
    p = b.payment(
        m,
        t + timedelta(hours=b.rng.uniform(30, 50)),
        total,
        customer=c,
        provider=b.rng.choice(OTHER_PROVIDERS),
    )
    b.true_pair("ambiguous", p, inv1, total)
    if b.rng.random() < 0.5:
        b.decision(m, p, inv1, p["updated_at"] + timedelta(days=1), "customer confirmed by phone")
        b.expect("ambiguous", "payment", p, "allocated")
        b.expect("ambiguous", "invoice", inv1, "paid")
    else:
        b.expect("ambiguous", "payment", p, "needs_review")
        b.expect("ambiguous", "invoice", inv1, "open")
    b.expect("ambiguous", "invoice", inv2, "open")


def currency_mismatch(b: Builder, m: Merchant) -> None:
    t, c = b.moment(), b.customer(m)
    inv = b.invoice(m, c, t)
    usd = (inv["total_minor"] * 100 + 187) // 375
    p = b.payment(
        m,
        t + b.lag(72),
        usd,
        customer=c,
        refs=[inv["invoice_number"]],
        provider="bank_transfer",
        currency="USD",
    )
    b.true_pair("currency_mismatch", p, inv, usd)
    b.expect("currency_mismatch", "payment", p, "needs_review")
    b.expect("currency_mismatch", "invoice", inv, "needs_review")


def corrected_invoice(b: Builder, m: Merchant) -> None:
    """The invoice total is corrected after issue; payment matches the corrected total."""
    t, c = b.moment(), b.customer(m)
    inv = b.invoice(m, c, t, ubl=False)
    total = b.amount()
    net = (total * 100 + 57) // 115
    fixed = b.update(
        "invoices",
        inv,
        t + timedelta(hours=1),
        total_minor=total,
        net_minor=net,
        vat_minor=total - net,
    )
    p = b.payment(
        m, t + timedelta(hours=2) + b.lag(48), total, customer=c, refs=[inv["invoice_number"]]
    )
    b.true_pair("corrected_invoice", p, fixed, total)
    b.expect("corrected_invoice", "invoice", fixed, "paid")


def deleted_invoice(b: Builder, m: Merchant) -> None:
    t, c = b.moment(), b.customer(m)
    inv = b.invoice(m, c, t, ubl=False)
    b.delete("invoices", inv, t + timedelta(hours=2))
    b.expect("deleted_invoice", "invoice", inv, "void")


def unmatched(b: Builder, m: Merchant) -> None:
    """A cash deposit with no customer and no reference."""
    p = b.payment(m, b.moment(), b.amount(), provider="cash_deposit")
    b.expect("unmatched", "payment", p, "open")


def orphan_reference(b: Builder, m: Merchant) -> None:
    """The payment quotes an invoice that never arrives."""
    ref = f"INV-2026-9{b.rng.randrange(10**5):05d}"
    p = b.payment(m, b.moment(), b.amount(), refs=[ref])
    b.expect("orphan_reference", "payment", p, "open")


SCENARIOS: dict[str, tuple[Callable[[Builder, Merchant], None], int]] = {
    "exact": (exact, 38),
    "inferred": (inferred, 12),
    "multi_reference": (multi_reference, 7),
    "partial": (partial, 7),
    "early_payment": (early_payment, 6),
    "refund": (refund, 5),
    "credit_note": (credit_note, 4),
    "ambiguous": (ambiguous, 4),
    "overpaid": (overpaid, 3),
    "duplicate": (duplicate, 3),
    "corrected_invoice": (corrected_invoice, 3),
    "unmatched": (unmatched, 3),
    "currency_mismatch": (currency_mismatch, 2),
    "orphan_reference": (orphan_reference, 2),
    "deleted_invoice": (deleted_invoice, 1),
}
