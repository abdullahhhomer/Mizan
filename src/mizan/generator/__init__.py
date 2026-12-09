"""Synthetic source data with a known correct answer for every match."""

from __future__ import annotations

import random
from collections import Counter
from datetime import date

from .core import Builder, Dataset, Expectation, Merchant, Op, TruthPair, make_merchants
from .scenarios import SCENARIOS
from .state import apply_ops, current_rows, to_facts


def generate(
    seed: int = 7,
    scenarios: int = 2000,
    merchants: int = 20,
    start: date = date(2026, 11, 1),
    days: int = 28,
) -> Dataset:
    rng = random.Random(seed)
    ms = make_merchants(merchants, rng)
    b = Builder(rng, start, days)
    b.customers_per_merchant = {m.merchant_id: max(15, int(scenarios * m.weight / 2)) for m in ms}
    names = list(SCENARIOS)
    weights = [SCENARIOS[n][1] for n in names]
    counts: Counter = Counter()
    for m in rng.choices(ms, weights=[m.weight for m in ms], k=scenarios):
        name = rng.choices(names, weights=weights)[0]
        SCENARIOS[name][0](b, m)
        counts[name] += 1
    return Dataset(seed, ms, b.finish(), b.truth, b.expectations, counts)


__all__ = [
    "Dataset",
    "Expectation",
    "Merchant",
    "Op",
    "TruthPair",
    "apply_ops",
    "current_rows",
    "generate",
    "to_facts",
]
