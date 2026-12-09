"""Score reconciliation output against the generator's known answers."""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field

from mizan.generator import Expectation, TruthPair
from mizan.kernel import Method, Result


@dataclass
class Score:
    predicted: int
    true: int
    correct: int
    exact_amount: int
    by_method: dict[str, tuple[int, int]]  # method -> (predicted, correct)
    recall_by_scenario: dict[str, tuple[int, int]]  # scenario -> (true, found)
    status_counts: Counter
    unmet: list[tuple[Expectation, str]] = field(default_factory=list)

    @property
    def precision(self) -> float:
        return self.correct / self.predicted if self.predicted else 1.0

    @property
    def recall(self) -> float:
        return self.correct / self.true if self.true else 1.0


def score(
    result: Result, truth: Iterable[TruthPair], expectations: Iterable[Expectation] = ()
) -> Score:
    predicted = {
        (a.merchant_id, a.payment_id, a.invoice_id): a
        for a in result.allocations
        if a.amount_minor > 0 and a.method != Method.REFUND
    }
    truth = list(truth)
    true_pairs = {(t.merchant_id, t.payment_id, t.invoice_id): t for t in truth}
    correct = predicted.keys() & true_pairs.keys()

    by_method: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    for key, a in predicted.items():
        by_method[a.method][0] += 1
        by_method[a.method][1] += key in true_pairs

    by_scenario: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    for key, t in true_pairs.items():
        by_scenario[t.scenario][0] += 1
        by_scenario[t.scenario][1] += key in predicted

    statuses = {(s.merchant_id, s.item_type, s.item_id): s for s in result.statuses}
    unmet = []
    for e in expectations:
        s = statuses.get((e.merchant_id, e.item_type, e.item_id))
        got = s.status if s else "missing"
        if got not in e.statuses:
            unmet.append((e, got))

    return Score(
        predicted=len(predicted),
        true=len(true_pairs),
        correct=len(correct),
        exact_amount=sum(predicted[k].amount_minor == true_pairs[k].amount_minor for k in correct),
        by_method={k: tuple(v) for k, v in sorted(by_method.items())},
        recall_by_scenario={k: tuple(v) for k, v in sorted(by_scenario.items())},
        status_counts=Counter((s.item_type.value, s.status.value) for s in result.statuses),
        unmet=unmet,
    )


def report(s: Score) -> str:
    lines = [
        f"allocation pairs: predicted {s.predicted}, true {s.true}, correct {s.correct}",
        f"precision {s.precision:.4f}  recall {s.recall:.4f}  "
        f"exact amount {s.exact_amount}/{s.correct}",
        "",
        "precision by method (predicted / correct):",
        *(f"  {m:<16} {p:>6} {c:>6}" for m, (p, c) in s.by_method.items()),
        "",
        "recall by scenario (true / found):",
        *(f"  {k:<18} {t:>6} {f:>6}  {f / t:.1%}" for k, (t, f) in s.recall_by_scenario.items()),
        "",
        "statuses:",
        *(f"  {t:<12} {st:<20} {n:>6}" for (t, st), n in sorted(s.status_counts.items())),
        "",
        f"expectations not met: {len(s.unmet)}",
        *(
            f"  {e.scenario}: {e.item_type} {e.item_id} expected {sorted(e.statuses)} got {got}"
            for e, got in s.unmet[:20]
        ),
    ]
    return "\n".join(lines)
