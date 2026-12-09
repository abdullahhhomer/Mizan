"""Properties that must hold for any generated dataset.

These are the kernel-level proofs behind "the same answer after any retry, crash or
replay": order does not matter, groups are independent, and money is conserved.
"""

from __future__ import annotations

import random
from collections import defaultdict
from functools import cache

from hypothesis import given, settings
from hypothesis import strategies as st

from mizan.evaluate import score
from mizan.generator import apply_ops, generate, to_facts
from mizan.kernel import Method, PaymentKind, reconcile, split_groups

SEEDS = st.integers(min_value=0, max_value=5_000)


@cache
def world(seed: int):
    ds = generate(seed=seed, scenarios=120, merchants=4)
    invoices, payments, decisions = to_facts(apply_ops(ds.ops))
    merchant_settings = {m.merchant_id: m.settings for m in ds.merchants}
    return ds, invoices, payments, decisions, merchant_settings


@settings(max_examples=40, deadline=None)
@given(seed=SEEDS, shuffle=st.randoms(use_true_random=False))
def test_input_order_does_not_change_the_result(seed, shuffle):
    _, invoices, payments, decisions, cfg = world(seed)
    expected = reconcile(invoices, payments, decisions, cfg)
    shuffled = [list(invoices), list(payments), list(decisions)]
    for facts in shuffled:
        shuffle.shuffle(facts)
    assert reconcile(*shuffled, cfg) == expected


@settings(max_examples=40, deadline=None)
@given(seed=SEEDS)
def test_reconciling_each_group_alone_equals_reconciling_everything(seed):
    _, invoices, payments, decisions, cfg = world(seed)
    whole = reconcile(invoices, payments, decisions, cfg)
    allocations, statuses = [], []
    for g in split_groups(invoices, payments, decisions):
        part = reconcile(g.invoices, g.payments, g.decisions, cfg)
        allocations += part.allocations
        statuses += part.statuses
    assert sorted(allocations, key=repr) == sorted(whole.allocations, key=repr)
    assert sorted(statuses, key=repr) == sorted(whole.statuses, key=repr)


@settings(max_examples=40, deadline=None)
@given(seed=SEEDS, shuffle=st.randoms(use_true_random=False))
def test_redelivered_and_reordered_events_give_the_same_state(seed, shuffle):
    ds = world(seed)[0]
    delivered = list(ds.ops) + shuffle.sample(ds.ops, k=len(ds.ops) // 3)  # redeliveries
    shuffle.shuffle(delivered)
    assert apply_ops(delivered) == apply_ops(ds.ops)


@settings(max_examples=40, deadline=None)
@given(seed=SEEDS)
def test_money_is_conserved(seed):
    _, invoices, payments, decisions, cfg = world(seed)
    result = reconcile(invoices, payments, decisions, cfg)
    by_id = {(p.merchant_id, p.payment_id): p for p in payments}
    applied = defaultdict(int)
    net_to_invoice = defaultdict(int)
    for a in result.allocations:
        applied[(a.merchant_id, a.payment_id)] += abs(a.amount_minor)
        net_to_invoice[(a.merchant_id, a.invoice_id)] += a.amount_minor
        payment = by_id[(a.merchant_id, a.payment_id)]
        assert (a.amount_minor < 0) == (a.method == Method.REFUND)
        assert (payment.kind == PaymentKind.PAYMENT) == (a.amount_minor > 0)
    for key, total in applied.items():
        assert total <= by_id[key].amount_minor, f"{key} allocated more than it holds"
    assert all(v >= 0 for v in net_to_invoice.values()), "refunds exceeded payments"


@settings(max_examples=40, deadline=None)
@given(seed=SEEDS)
def test_every_item_has_exactly_one_explained_status(seed):
    _, invoices, payments, decisions, cfg = world(seed)
    result = reconcile(invoices, payments, decisions, cfg)
    keys = [(s.merchant_id, s.item_id) for s in result.statuses]
    assert len(keys) == len(set(keys)) == len(invoices) + len(payments)
    assert all(s.reason and s.rule_version for s in result.statuses)


@settings(max_examples=40, deadline=None)
@given(seed=SEEDS)
def test_no_wrong_matches_and_every_expectation_met(seed):
    ds, invoices, payments, decisions, cfg = world(seed)
    s = score(reconcile(invoices, payments, decisions, cfg), ds.truth, ds.expectations)
    assert s.precision == 1.0
    assert s.unmet == []


def test_shuffled_merchants_do_not_leak_into_each_other():
    _, invoices, payments, decisions, cfg = world(11)
    whole = reconcile(invoices, payments, decisions, cfg)
    rng = random.Random(3)
    merchants = sorted({i.merchant_id for i in invoices})
    rng.shuffle(merchants)
    for m in merchants:
        alone = reconcile(
            [i for i in invoices if i.merchant_id == m],
            [p for p in payments if p.merchant_id == m],
            [d for d in decisions if d.merchant_id == m],
            cfg,
        )
        assert alone.allocations == tuple(a for a in whole.allocations if a.merchant_id == m)
