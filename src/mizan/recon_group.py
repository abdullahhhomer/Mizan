"""The function Spark runs once per merchant group. Pure Python, testable without Spark.

Input rows are (kind, row_json) where row_json is Spark's to_json of a contract row.
Output rows follow OUT_COLUMNS: allocations and statuses in one frame, told apart by
record_type.
"""

from __future__ import annotations

import json
from collections.abc import Callable

import pandas as pd

from mizan.facts import decision_from_row, invoice_from_row, payment_from_row
from mizan.kernel import MerchantSettings, reconcile

OUT_COLUMNS = [
    "record_type", "merchant_id", "payment_id", "invoice_id", "method", "item_type",
    "item_id", "status", "reason", "currency", "amount_minor", "settled_minor",
    "balance_minor", "candidates", "related_id", "rule_version",
]  # fmt: skip
INT_COLUMNS = ("amount_minor", "settled_minor", "balance_minor")


def reconcile_group_fn(
    settings: dict[str, dict], rule_version: str
) -> Callable[[pd.DataFrame], pd.DataFrame]:
    """The function run per merchant group. Pure Python: the kernel does all the work."""
    # Only plain dicts travel in the closure. Kernel objects are built on the worker: slots
    # dataclass instances pickled by value arrive broken (attributes missing).
    raw = {m: dict(s) for m, s in settings.items()}
    parsers = {"invoice": invoice_from_row, "payment": payment_from_row,
               "decision": decision_from_row}  # fmt: skip

    def run(pdf: pd.DataFrame) -> pd.DataFrame:
        cfg = {m: MerchantSettings(**s) for m, s in raw.items()}
        facts: dict[str, list] = {"invoice": [], "payment": [], "decision": []}
        for kind, row_json in zip(pdf["kind"], pdf["row_json"], strict=True):
            facts[kind].append(parsers[kind](json.loads(row_json)))
        result = reconcile(facts["invoice"], facts["payment"], facts["decision"], cfg,
                           rule_version)  # fmt: skip
        records = [
            {"record_type": "allocation", "merchant_id": a.merchant_id,
             "payment_id": a.payment_id, "invoice_id": a.invoice_id, "method": a.method.value,
             "amount_minor": a.amount_minor, "rule_version": a.rule_version}
            for a in result.allocations
        ] + [
            {"record_type": "status", "merchant_id": s.merchant_id,
             "item_type": s.item_type.value, "item_id": s.item_id, "status": s.status.value,
             "reason": s.reason.value, "currency": s.currency, "amount_minor": s.amount_minor,
             "settled_minor": s.settled_minor, "balance_minor": s.balance_minor,
             "candidates": list(s.candidates), "related_id": s.related_id,
             "rule_version": s.rule_version}
            for s in result.statuses
        ]  # fmt: skip
        # Every column present with None, never NaN: Spark reads a NaN in an array or string
        # column as a float and fails. Ints become nullable Int64 for the same reason.
        blank = dict.fromkeys(OUT_COLUMNS)
        out = pd.DataFrame([blank | r for r in records], columns=OUT_COLUMNS, dtype=object)
        return out.astype({c: "Int64" for c in INT_COLUMNS})

    return run
