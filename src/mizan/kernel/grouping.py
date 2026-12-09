"""Split facts into independent groups that can be reconciled separately.

Two items share a group when any rule could connect them: same customer, a reference to an
invoice number, a credit note's original, a refund's original payment, the same provider
transaction, or an analyst decision. Reconciling each group alone gives exactly the
result of reconciling everything at once; tests/kernel/test_properties.py checks this.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Hashable, Iterable
from dataclasses import dataclass, field

from .model import Decision, Invoice, Payment, normalize_reference, normalized_references


@dataclass
class Group:
    invoices: list[Invoice] = field(default_factory=list)
    payments: list[Payment] = field(default_factory=list)
    decisions: list[Decision] = field(default_factory=list)


class _UnionFind:
    def __init__(self) -> None:
        self.parent: dict[Hashable, Hashable] = {}

    def find(self, x: Hashable) -> Hashable:
        self.parent.setdefault(x, x)
        root = x
        while self.parent[root] != root:
            root = self.parent[root]
        while self.parent[x] != root:
            self.parent[x], x = root, self.parent[x]
        return root

    def union(self, a: Hashable, b: Hashable) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            self.parent[rb] = ra


def invoice_node(i: Invoice) -> tuple:
    return ("inv", i.merchant_id, i.invoice_id)


def payment_node(p: Payment) -> tuple:
    return ("pay", p.merchant_id, p.payment_id)


def group_keys(
    invoices: Iterable[Invoice], payments: Iterable[Payment], decisions: Iterable[Decision] = ()
) -> dict[tuple, tuple]:
    """Map every invoice and payment node to a stable group key (its smallest node)."""
    invoices, payments, decisions = list(invoices), list(payments), list(decisions)
    uf = _UnionFind()
    for i in invoices:
        node = invoice_node(i)
        uf.find(node)
        uf.union(node, ("num", i.merchant_id, normalize_reference(i.invoice_number)))
        if i.customer_id:
            uf.union(node, ("cust", i.merchant_id, i.customer_id))
        if i.original_invoice_id:
            uf.union(node, ("inv", i.merchant_id, i.original_invoice_id))
    for p in payments:
        node = payment_node(p)
        uf.find(node)
        if p.customer_id:
            uf.union(node, ("cust", p.merchant_id, p.customer_id))
        for ref in normalized_references(p.references):
            uf.union(node, ("num", p.merchant_id, ref))
        if p.provider_txn_id:
            uf.union(node, ("txn", p.merchant_id, p.provider, p.provider_txn_id, p.kind))
        if p.original_payment_id:
            uf.union(node, ("pay", p.merchant_id, p.original_payment_id))
    for d in decisions:
        uf.union(("pay", d.merchant_id, d.payment_id), ("inv", d.merchant_id, d.invoice_id))

    members: dict[Hashable, list[tuple]] = defaultdict(list)
    nodes = [invoice_node(i) for i in invoices] + [payment_node(p) for p in payments]
    for node in nodes:
        members[uf.find(node)].append(node)
    return {node: min(group) for group in members.values() for node in group}


def split_groups(
    invoices: Iterable[Invoice], payments: Iterable[Payment], decisions: Iterable[Decision] = ()
) -> list[Group]:
    invoices, payments, decisions = list(invoices), list(payments), list(decisions)
    keys = group_keys(invoices, payments, decisions)
    groups: dict[tuple, Group] = defaultdict(Group)
    for i in invoices:
        groups[keys[invoice_node(i)]].invoices.append(i)
    for p in payments:
        groups[keys[payment_node(p)]].payments.append(p)
    for d in decisions:
        key = keys.get(("pay", d.merchant_id, d.payment_id))
        if key is not None:  # a decision about a payment we have not seen yet waits
            groups[key].decisions.append(d)
    return [groups[k] for k in sorted(groups)]
