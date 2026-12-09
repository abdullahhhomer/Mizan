# Failure drills

Each drill causes a failure on purpose and is finished only when a test proves the fix. Every check is also appended to `ops.drill_results`.

All drills ran on Databricks Free Edition (serverless), against the 2,000-scenario dataset. That dataset holds 4,045 change records, 2,219 invoices, 2,201 payments and 40 manual decisions across 20 merchants.

| # | Drill | Result | How to rerun |
|---|---|---|---|
| 1 | Duplicate events | **9/9 passed** (2026-12-09) | `mizan drill redeliver` → run `mizan_reconcile` → `mizan drill verify 1` |
| 2 | Out-of-order updates | **9/9 passed** (2026-12-09) | `mizan drill stale` → run `mizan_reconcile` → `mizan drill verify 2` |
| 3 | Early payment | **10/10 passed** (2026-12-09) | `mizan drill early-payment --step pay`, then `--step invoice`, each followed by `mizan bridge --once`, a `mizan_reconcile` run, and `mizan drill verify 3 --step pay` or `--step invoice` |
| 4 | Surprise schema change | **7/7 passed** (2026-12-09) | `mizan drill schema-change` → bridge → run → `verify 4 --step quarantined`; add the alias, then `mizan drill replay-quarantine` → run → `verify 4 --step resolved` |
| 6 | Crash between writes | **10/10 passed** (2026-12-09) | `databricks bundle run mizan_drill_crash` |
| 11 | Explain a past report | **4/4 passed** (2026-12-09) | `mizan drill explain --merchant M001` |

Drills 5 and 7–10 are out of scope for the time-boxed build. See the brief.

## 1. Duplicate events

**Fault.** All 4,045 change records already ingested were delivered a second time. They kept their original topic, partition and offset, which is what a bridge does after crashing between writing files and committing offsets. They arrived in 14 files with batch boundaries different from the originals, so no file name repeated and Auto Loader ingested every one.

**Result.** Bronze grew by exactly 4,045 records, but the number of distinct Kafka positions did not change. Silver and gold fingerprints were identical before and after, down to an order-independent hash of every business column. The reconcile run found no silver change and did nothing.

**Why it holds.** Bronze keeps every delivery as received. The `cdc_events_distinct` view drops repeats of a Kafka position within a day of arrival. Anything older still reaches AUTO CDC, which ignores a change whose log position is not newer than the row it already holds. Business duplicates are a separate problem: one payment entered under two database rows. The kernel catches those by provider transaction ID, and the generator's `duplicate` scenario scores 62/62.

**Found while building it.** The dedupe watermark was on Kafka time. Spark drops rows older than the watermark, so a topic that fell more than a day behind another, for example during a bridge outage, would have been **silently discarded**. The watermark is now on arrival time, which only moves forward. The first pipeline run after the change kept its streaming state.

## 2. Out-of-order updates

**Fault.** Every superseded version of a row was sent again: 113 records, shuffled across 3 files, with new Kafka positions and current timestamps, so the delivery dedupe treats them as genuinely new.

| Kind | Count |
|---|---|
| Create of a row that was later updated | 71 |
| Create of a row that was later deleted | 21 |
| Snapshot read (`op = r`) of a row that was later deleted | 21 |

**Result.** All 113 records reached bronze as new positions. Silver did not commit a single change. All 21 deleted invoices stayed deleted, and the silver and gold fingerprints were identical before and after.

**Why it holds.** AUTO CDC sequences each key by the Postgres log position (LSN) and keeps a deleted row's tombstone, so an older create or snapshot read cannot bring it back. The kernel's property tests show the same at the logic level: reconciling any shuffle of the input gives the same result.

## 3. Early or very late payment

**Fault.** This drill used the real source path: Postgres, Debezium, Redpanda, the bridge, then Databricks. A SAR 1,150.00 payment for merchant M001, dated 2026-12-06, referenced `INV-2026-990001`, an invoice that did not exist anywhere. The invoice was created three days later and arrived in a separate run.

```mermaid
sequenceDiagram
    autonumber
    participant PG as Postgres
    participant DBX as Databricks run
    participant G as gold
    PG->>DBX: payment DRILL3-PAY-1, paid 6 Dec, "Payment for INV-2026-990001"
    DBX->>G: payment open, reference_not_found, 3 days old in the aging view
    Note over PG,G: the invoice does not exist anywhere yet
    PG->>DBX: invoice INV-2026-990001, issued 9 Dec
    DBX->>G: M001 recomputed: payment allocated, invoice paid, 115,000 halalas
```

**Result after the payment alone:** the payment was kept as an open item, neither dropped nor force-matched to something else. Its status was `open` with reason `reference_not_found`, and the missing invoice number was recorded on the item. `gold.open_items_aging` listed it as 3 days old, in the 0–7 day bucket.

**Result after the invoice arrived:** that run picked up only M001, which was the one merchant with changes. It allocated the full 115,000 halalas by reference, the invoice became `paid`, and the payment's history reads `open` then `allocated`. The payment left the aging view.

**Why it holds.** The kernel recomputes a merchant's open items from stored facts. It does not join two streams within a time window, so an invoice can arrive any time later and still find its payment. The change data feed on silver tells the job which merchants to recompute.

**Ageing.** `gold.open_items_aging` lists every open, partially settled or in-review item with its age in days and an age bucket. Age counts from the business date in Riyadh time when the item happened, not when the platform learned of it.

## 4. Surprise schema change

**Fault.** The payments team renamed `source.payments.reference_text` to `payment_reference` in Postgres, then wrote three payments for open M001 invoices: INV-2026-000033, INV-2026-000035 and INV-2026-000106. Debezium shipped them under the new field name.

```mermaid
flowchart LR
    RN["source renames<br/>reference_text → payment_reference"] --> C1{"contract check"}
    C1 -->|"unexpected and missing field"| Q["ops.quarantine<br/>3 records, none in silver"]
    Q --> A["platform accepts the rename<br/>one alias line"]
    A --> RP["mizan drill replay-quarantine"]
    RP --> C2{"contract check"}
    C2 -->|valid| S["silver<br/>references intact"]
    S --> G["gold<br/>matched by reference"]
```

**Result, part one: nothing silently lost.** Before this drill, parsing with a fixed schema would have dropped the unknown field and set `reference_text` to null. Three payments would have reached silver without their references and gone unmatched. A new contract check now compares every change record's fields with the contract. All three records were quarantined with the reason `schema drift: unexpected field payment_reference; schema drift: missing field reference_text`, none reached silver, and gold was untouched.

**Result, part two: resolved and replayed.** The platform accepted the rename with one line, `payment_reference → reference_text` in `CONTRACT_ALIASES`. `mizan drill replay-quarantine` re-landed the open quarantined records. All three reached silver with their references intact, for example `Settlement INV-2026-000033`, and each matched its invoice by reference for the exact amount. `ops.quarantine_open` is empty again.

**Design notes.**
- `ops.quarantine` is append-only. Which records are still open is computed, not stored: `ops.quarantine_open` lists quarantined change records that silver has not yet superseded.
- Replays use their own offset lane (10^12 × replay batch + original offset). The delivery dedupe therefore sees a new delivery. AUTO CDC still applies a record only if its log position is newer than what silver holds, so replaying twice, or replaying something already fixed, is harmless.
- The original brief puts this check in a schema registry; ADR 0003 replaced the registry with JSON. The check at silver gives the same guarantee, that no record is lost silently. It does not stop the source from publishing the change.

## 6. Crash between writes

**Fault.** The reconcile run writes in a fixed order: history, allocations, statuses, then progress. It was stopped after each of the four writes in turn, in a scratch `drill` schema, and then allowed to finish. The result was compared with live gold, which uninterrupted runs produced from the same silver data.

| Crash after | Tables left behind |
|---|---|
| history | history 4,420 · allocations 0 · statuses 0 · progress 0 · runs 0 |
| allocations | history 4,420 · allocations 2,132 · statuses 0 · progress 0 · runs 0 |
| statuses | history 4,420 · allocations 2,132 · statuses 4,420 · progress 0 · runs 0 |
| progress | history 4,420 · allocations 2,132 · statuses 4,420 · progress 3 · runs 0 |

**Result.** After the final run:
- active allocations (2,132), statuses (4,420) and each item's latest history row (4,420) equal the uninterrupted run, with zero differences either way;
- no (item, run) history row is duplicated;
- only the completed run is logged.

**Why it holds.** The run ID is a fingerprint of the input, so every retry of the same input carries the same ID. History is insert-only on (item, run ID). Allocations and statuses are upserts that only write real differences. Progress is recorded after the gold writes, so a crash before it makes the next run recompute the same answer rather than skip it. Each write is a single Delta commit, so a crash during a write leaves nothing half-written.

## 11. Explain a past report

**Fault.** Late data legitimately changed a published number. Merchant M001's daily position was published at 11:21 (run `72ce03e…`). Drill 3's late invoice then arrived, and the figure was republished at 12:34 (run `3f32f64…`).

**Result.** Both published figures were rebuilt exactly, all 12 of them, from `gold.recon_history` alone. Each rebuild takes every item's last known state as of the publication time. The 11:21 snapshot row is unchanged. The difference between the publications is fully explained by two listed changes, each with the time it became known.

| Figure | Published 11:21 | Rebuilt from history | Published 12:34 |
|---|---:|---:|---:|
| invoices | 686 | 686 | 687 |
| paid | 571 | 571 | 572 |
| amount_due_minor | 774,015,156 | 774,015,156 | 774,130,156 |
| settled_minor | 688,690,886 | 688,690,886 | 688,805,886 |
| open_balance_minor | 85,388,800 | 85,388,800 | 85,388,800 |

The table shows 5 of the 12 figures. The other 7 matched exactly and did not change.

| Learned at | Item | Was | Now | Settled |
|---|---|---|---|---|
| 12:34:15 | invoice DRILL3-INV-1 | (new) | paid | 0 → 115,000 |
| 12:34:15 | payment DRILL3-PAY-1 | (new) | allocated | 0 → 115,000 |

**Why it holds.** Snapshots are insert-only on (report, merchant, date, run). History is append-only and records when each change was learned (`changed_at`), apart from when it happened. It keeps settled and balance amounts, and the amount due is their sum, so every reported figure can be rebuilt as of any moment. Nothing relies on Delta time travel, which `VACUUM` eventually removes.

## Earlier proof, not a drill

Before the drills, gold was compared row for row with a local kernel run on the same source operations: 2,132 allocations and 4,420 statuses, with zero differences. Scored against the generator's known answers, gold reaches precision 1.0000 and recall 0.9636. Every miss is a case the design deliberately sends to review: ambiguous matches or currency mismatches.
