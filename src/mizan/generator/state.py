"""Rebuild current state from source operations, the way silver does it.

A change is applied only if its log position (seq) is newer than what the key already
holds, so duplicates and out-of-order delivery cannot change the result. A delete keeps
the row and marks it deleted.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping

from mizan.facts import decision_from_row, invoice_from_row, payment_from_row
from mizan.kernel import Decision, Invoice, Payment

from .core import Op

TABLE_KEYS = {
    "invoices": ("merchant_id", "invoice_id"),
    "payments": ("merchant_id", "payment_id"),
    "decisions": ("merchant_id", "decision_id"),
}

State = dict[str, dict[tuple, tuple[int, dict]]]


def apply_ops(ops: Iterable[Op], state: State | None = None) -> State:
    state = state if state is not None else {t: {} for t in TABLE_KEYS}
    for op in ops:
        key = tuple(op.row[k] for k in TABLE_KEYS[op.table])
        held = state[op.table].get(key)
        if held is not None and held[0] >= op.seq:
            continue  # duplicate or older version
        row = {**op.row, "is_deleted": op.action == "delete"}
        state[op.table][key] = (op.seq, row)
    return state


def current_rows(state: State) -> Mapping[str, list[dict]]:
    return {
        t: [row for _, row in sorted(rows.values(), key=lambda x: x[0])]
        for t, rows in state.items()
    }


def to_facts(state: State) -> tuple[list[Invoice], list[Payment], list[Decision]]:
    rows = current_rows(state)
    return (
        [invoice_from_row(r) for r in rows["invoices"]],
        [payment_from_row(r) for r in rows["payments"]],
        [decision_from_row(r) for r in rows["decisions"] if not r["is_deleted"]],
    )
