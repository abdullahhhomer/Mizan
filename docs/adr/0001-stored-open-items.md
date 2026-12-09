# 1. Stored open items instead of a stream-to-stream join

Status: accepted, 2026-12-09

## Context

Invoices and payments arrive on separate streams, in any order, sometimes weeks apart. A Spark stream-to-stream join must expire old state through a watermark, so a payment that arrives after its invoice's state is dropped is never matched.

## Decision

Both sides are stored as current state in Delta (silver). Each micro-batch finds the items that changed, expands them to their linked group, and recomputes that group from scratch with a pure-Python kernel (`mizan.kernel`).

A group is everything a rule could connect: the same customer, a quoted invoice number, a credit note's original, a refund's original payment, the same provider transaction, or an analyst decision. A property test proves that reconciling each group alone equals reconciling everything.

## Consequences

- An open item can wait indefinitely, so early and very late payments are handled by the same code path.
- A rerun recomputes from stored facts and produces the same state.
- Each batch reads more than the changed rows, which is the cost of correctness. On Free Edition the job recomputes whole merchants, because the data is small. Recomputing component by component is the next step if a merchant becomes too large.
