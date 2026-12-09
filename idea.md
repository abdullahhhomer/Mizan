# Multi-Tenant Invoice Reconciliation Platform

Dec 8, 2026 · Abdullah

## Problem statement

A Saudi payments company must tell 50 merchants, within minutes and without error, which invoices are paid, which are not, and why. This is a fictional company with synthetic data, built as a portfolio project.

### Business context

Each merchant issues invoices from its own point-of-sale, e-commerce or ERP system. Money arrives separately, through card settlements, bank transfers, wallets and cash deposits. The two sides rarely line up cleanly: references are missing, one transfer covers several invoices, refunds arrive weeks later and settlement files net off fees.

### Pain today

- Finance teams match records by hand in spreadsheets, so month-end close is slow.
- A retried API call or re-sent file counts the same payment twice.
- A payment that arrives before its invoice is marked unknown and forgotten.
- Nobody can explain why yesterday's report differs from today's.
- One large merchant's sales day delays results for everyone.
- A single access mistake could show one merchant another's customers.

### Who uses it

| User | Question they need answered |
| --- | --- |
| Merchant finance officer | Which of my invoices are still unpaid? |
| Operations analyst | Which items need a human decision? |
| Company finance | What is the VAT and settlement position by day? |
| Auditor | What did this report show on a given date, and what changed it? |
| On-call engineer | What is broken, who is affected and how do I recover? |

### Goals

1. Reconcile continuously, with a traceable reason for every result.
2. Give the same answer after any retry, crash or replay.
3. Keep every merchant's data isolated.
4. Recover and recompute without stopping live processing.

### Out of scope

- Signing or submitting invoices to ZATCA. Existing products do this.
- Moving money, fraud scoring and a polished merchant app.
- Claiming legal compliance. The design takes the rules into account but is not certified.

## Requirements and targets

These are design targets to test against, not results. Publish what you actually measure.

| Area | Target | How to measure |
| --- | --- | --- |
| History | 100 million invoices | Row counts after bulk load |
| Live load | 50 events per second, spikes to 500 | Load generator |
| Freshness | 95% reconciled within 2 minutes | Source commit time to result time |
| Correctness | Zero double counting, zero lost events | Control totals against the source |
| Recovery time | Live processing back within 30 minutes | Timed failure drill |
| Isolation | No cross-merchant reads | Automated tests that must be denied |
| Audit | Any published figure reproducible | Rebuild a past report and compare |

### Rules that apply everywhere

- Money is stored as a fixed-point decimal, never a floating-point number.
- Timestamps are stored in UTC. Business dates use Asia/Riyadh.
- Raw data is never edited. Corrections are new records.
- Every pipeline step is safe to run twice.
- Every result records the rule version that produced it.

## Architecture and tech stack

Use existing tools for transport, ordering and governance. Write your own code mainly for reconciliation.

```mermaid
flowchart TD
    A["Source systems<br/>Postgres invoices and payments"] --> B["Debezium, Kafka, schema registry"]
    B --> C["Bronze (Delta)<br/>raw events, append only"]
    C --> D["Silver (Lakeflow, AUTO CDC)<br/>ordered, de-duplicated state"]
    D --> E["Reconciliation engine (PySpark)<br/>recomputes affected items"]
    E --> F["Gold (Delta)<br/>status, history, snapshots"]
    F --> G["Snowflake<br/>finance and merchant reporting"]
    D --> H["Quarantine<br/>bad records, replayable"]
    E --> I["Review queue<br/>ambiguous matches"]
```

| Need | Tool | Why | Alternative to mention |
| --- | --- | --- | --- |
| Source database | Postgres | Realistic transactional source | MySQL |
| Change capture | Debezium | Reads the database log; widely used | Lakeflow Connect |
| Event transport | Kafka with a schema registry | Replay, buffering, contracts | Redpanda, cloud services |
| Processing | PySpark Structured Streaming | The skill you want to show | Flink |
| Current state from changes | Lakeflow AUTO CDC | Handles ordering for you | Hand-written merge |
| Storage | Delta Lake | Transactions and change feed | Iceberg |
| Governance | Unity Catalog | Row filters, masks, lineage | Separate catalogs per merchant |
| Reporting | Snowflake | Common warehouse skill | Databricks SQL |
| Deployment | Terraform, Asset Bundles, GitHub Actions | Repeatable releases | Manual setup |
| Local development | Docker Compose | Cheap and repeatable | Cloud only |

Snowflake adds a second platform to secure and keep in step. Include it to show the skill, and say in the case study that a single-platform design would be simpler.

## Data model and contracts

The model separates what happened (events) from what is currently believed (state) and what was reported (history).

| Table | One row per | Key | Notes |
| --- | --- | --- | --- |
| bronze_events | Message received | Topic, partition, offset | Raw payload, append only |
| silver_invoice | Invoice or credit note | Merchant, invoice ID | Current state and source log position |
| silver_payment | Payment or refund | Merchant, provider, payment ID | Current state and source log position |
| allocation | Amount of a payment applied to an invoice | Merchant, payment, invoice, version | Handles many-to-many matches |
| recon_status | Invoice or unmatched payment | Merchant, item ID | Status, reason, rule version |
| recon_history | Status change | Item, effective time | Append only, used for audit |
| report_snapshot | Published figure | Report, merchant, date, publish time | Never overwritten |
| quarantine | Rejected record | Bronze key | Error, owner, replay status |

### Contract for each source event

- **Required:** merchant ID, record ID, event type, amount, currency, event time and schema version.
- **Ordering:** the database log position decides which version of a row is newer. Arrival time never does.
- **Compatibility:** adding an optional field is allowed. Renaming, removing or retyping a field needs a new version.
- **Ownership:** each contract names who is told when records are rejected.
- **Deletes:** a delete marks the row as deleted and keeps the history.

### Invoice files

Generate some invoices as XML modelled on UBL 2.1, which the Saudi format is based on. Parse them into the same contract as database events, so reconciliation has one input shape.

## Reconciliation logic

The central decision: do not join the two live streams in memory. Store both sides in Delta tables, then recompute only the items that changed.

A stream-to-stream join must eventually discard old state, so a very late payment can be missed. A stored open item can wait indefinitely.

### Processing loop for each micro-batch

1. Read new changes from the silver invoice and payment tables using Delta change data feed.
2. Collect the affected merchants, invoices and payments.
3. Expand to everything linked to them through existing allocations or shared references.
4. Load the current facts for that whole group.
5. Run the matching rules from scratch for the group.
6. Merge the new allocations and statuses, and retire allocations that no longer apply.
7. Append to history only where the outcome changed.

Because the result is calculated from stored facts, running the same batch again produces the same state. Use one writer for the result tables to avoid conflicting merges. Allocations, status and history are separate tables, so make each write repeatable in case a crash lands between them.

### Matching rules, in order

| Priority | Rule | Action |
| --- | --- | --- |
| 1 | Same merchant, exact invoice reference, same currency | Allocate automatically |
| 2 | One payment lists several references | Allocate oldest invoice first |
| 3 | No reference; one open invoice with the same customer and amount within 7 days | Allocate and flag as inferred |
| 4 | Several possible candidates | Send to manual review |
| 5 | No candidate | Keep open and retry when new data arrives |

Never guess between two candidates. A wrong match costs more than an unmatched item. Treat the 7-day window and any rounding tolerance as per-merchant settings.

### Statuses

- **Open:** nothing allocated.
- **Partially paid:** allocated less than the amount due.
- **Paid:** allocated equals the amount due.
- **Overpaid:** the excess stays visible as unallocated credit.
- **Needs review:** ambiguous or contradictory.
- **Reversed:** a refund, chargeback or credit note changed an earlier result.

Amount due is the invoice total minus credit notes. Net paid is allocations minus refunds. Settlement fees are recorded separately, so a net bank deposit does not look like an underpayment.

### Manual decisions

Store an analyst's decision as its own event with who, when and why. Recomputation must respect it, otherwise the next run silently undoes human work.

## Failures and how to resolve them

These are failures to cause on purpose. Each one is finished only when a test proves the fix.

### 1. Duplicate events

- **Cause:** change capture can redeliver after a restart, and applications retry requests.
- **Resolution:** remove delivery duplicates using the record ID and source log position. Catch business duplicates, such as one payment under two database rows, using the provider's transaction ID.
- **Look into:** which IDs are truly unique per provider.
- **Proof:** replay a full day and get identical totals.

### 2. Out-of-order updates

- **Cause:** an older version of a row arrives after a newer one.
- **Resolution:** apply a change only if its log position is newer. Lakeflow's AUTO CDC does this, so use it instead of writing your own merge.
- **Look into:** deletes and initial snapshot records.
- **Proof:** shuffle the input and compare the final tables.

### 3. Early or very late payments

- **Cause:** bank files lag, or the invoice system was offline.
- **Resolution:** keep the payment as an open item. The invoice's arrival triggers matching.
- **Look into:** how to age and report items open too long.
- **Proof:** send a payment three days before its invoice.

### 4. Surprise schema change

- **Cause:** a source team renames a column or changes its type.
- **Resolution:** the schema registry rejects incompatible versions. Capture may stop on that error, so alert on it. Records that still fail parsing go to quarantine with a replay path.
- **Look into:** schema registry compatibility modes.
- **Proof:** rename a column and show nothing is silently lost.

### 5. Change capture stops

- **Cause:** the connector dies, while Postgres keeps log files for it and the disk fills.
- **Resolution:** alert on replication slot lag, restart from the saved position and set a retention limit. If the limit is exceeded, take a new snapshot.
- **Look into:** replication slots and the max_slot_wal_keep_size setting.
- **Proof:** stop the connector under load and recover with matching counts.

### 6. Crash between writes

- **Cause:** compute fails after one table is updated but before the next.
- **Resolution:** checkpoint the stream, give each write a deterministic key and let the batch rerun safely.
- **Look into:** idempotent writes inside foreachBatch.
- **Proof:** kill the job at each step and compare with an uninterrupted run.

### 7. One huge merchant causes skew

- **Cause:** one merchant produces most of the rows, so a few tasks do most of the work.
- **Resolution:** measure in the Spark UI first. Then try adaptive query execution, finer join keys, liquid clustering, and a separate job for that merchant. Use salting only if these fail.
- **Look into:** shuffle read per task, spill and files rewritten by each merge.
- **Proof:** before and after timings on the same data.

### 8. Sales-day spike

- **Cause:** ten times the normal traffic.
- **Resolution:** let Kafka hold the backlog, cap records per micro-batch, scale compute and alert on lag.
- **Look into:** the cost of meeting 2 minutes against 10 minutes.
- **Proof:** a load test showing how long the backlog takes to clear.

### 9. A matching bug corrupts a month

- **Cause:** a bad rule reaches production.
- **Resolution:** recompute from silver into shadow tables with the new rule version while live processing continues. Compare, catch up, then switch the views.
- **Look into:** preserving manual decisions and already published reports.
- **Proof:** a difference report listing every changed result and why.

### 10. Pipeline or checkpoint is lost

- **Cause:** a deleted checkpoint, broken deployment or damaged table.
- **Resolution:** restore the table or rebuild from bronze. Safe reruns make overlap harmless.
- **Look into:** log and file retention. This does not cover a full cloud region outage.
- **Proof:** a timed drill against the 30-minute target, with a written runbook.

### 11. A past report must be explained

- **Cause:** late data legitimately changed the numbers.
- **Resolution:** keep report snapshots and append-only history. Do not rely on Delta time travel alone, because cleanup removes old files.
- **Look into:** the difference between when something happened and when you learned it.
- **Proof:** reproduce last Tuesday's figure and list the changes since.

## Security, operations and cost

Isolation and observability are part of the design from the first month.

### Tenancy and privacy

- Use shared tables with merchant ID on every row, enforced by Unity Catalog row filters and column masks.
- Recreate and test the access rules in Snowflake. Do not assume they travel with the data.
- Give each job its own service identity with only the permissions it needs.
- Keep secrets in a secret manager, never in notebooks or Git.
- Collect only the personal data matching needs, and mask it from analysts by default.
- Write down how PDPL deletion requests interact with tax record retention. Mark it for legal review.
- Check data residency. A [Thomson Reuters summary](https://europe.thomsonreuters.com/pl/compliance/regulatory-updates/saudi-arabia) says Saudi invoice archiving abroad is not allowed.

### What to monitor

| Signal | Why it matters | Starting alert |
| --- | --- | --- |
| End-to-end delay, 95th percentile | The freshness promise | Over 2 minutes for 10 minutes |
| Kafka consumer lag | Backlog building | Rising for 10 minutes |
| Replication slot lag | Source disk at risk | Above an agreed size |
| Quarantined records | Contract broken | Sudden rise for any merchant |
| Unmatched value | Business impact | Far above that merchant's normal |
| Control totals | Lost or duplicated data | Any difference after allowed delay |
| Daily compute spend | Budget | Over the daily limit |

### Delivery

- Terraform creates infrastructure; Asset Bundles deploy jobs and pipelines.
- GitHub Actions runs unit tests on matching rules and an end-to-end test on a small dataset.
- Development and production use separate catalogs.

### Cost

Tag every job, record cost per million invoices and set a budget alert before the first cloud run. Compare always-on streaming with a short scheduled trigger and publish the trade-off.

## Build order

Build a thin working path first, then break it.

1. **Weeks 1–2:** write the contracts and decision records. Build the data generator with a known correct answer for every match.
2. **Weeks 3–4:** Postgres, Debezium and Kafka running locally, with bronze and silver on local Spark using a simple merge. Move silver to AUTO CDC once you are on Databricks.
3. **Weeks 5–8:** matching rules, allocations, history. Cover failures 1–3 and 6.
4. **Weeks 9–10:** schema changes, connector recovery and quarantine (failures 4 and 5).
5. **Weeks 11–12:** Unity Catalog, Terraform, deployment and monitoring.
6. **Weeks 13–14:** bulk history, skew, spikes and backfill (failures 7–9).
7. **Weeks 15–16:** recovery and audit drills (10 and 11), Snowflake, case study.

### Verify before you start

- [ ] What your Databricks workspace allows: streaming triggers, network access, Unity Catalog features and quotas.
- [ ] How cloud Spark will reach Kafka. It cannot read a broker that only runs on your laptop.
- [ ] Which features exist in the [region you would deploy to](https://docs.databricks.com/gcp/en/resources/feature-region-support).
- [ ] Trial lengths and a spending limit for Databricks, Snowflake and hosted Kafka.
- [ ] The current ZATCA XML specification.

### First decision records

1. Stored open items instead of a stream-to-stream join.
2. Shared tables with row filters instead of one catalog per merchant.
3. Debezium and Kafka instead of a managed connector.

### Done means

- A stranger can run the small version from the README.
- Matching precision and recall are reported against the generator's known answers.
- All eleven failure drills have recorded results.
- Measured scale, delay and cost are published, including missed targets.