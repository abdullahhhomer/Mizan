# Mizan

Multi-tenant invoice reconciliation on Databricks, for a fictional Saudi payments company. All data is synthetic.

Mizan (ميزان) means "balance". Merchants send invoices, and payments arrive from banks and payment providers, often without a clean reference. Mizan works out which payment settles which invoice, and tells each merchant what is paid, what is not, and why. It gives the same answer after any retry, crash, redelivery or replay.

## Demo

![A job run on Databricks: govern, ingest, reconcile and publish_report, shown at 20×](docs/media/demo.gif)

The full demo runs just over four minutes, with no sound. A strip under every scene explains what is happening as it happens. It records real runs on Databricks Free Edition:
1. A payment arrives that names an invoice nobody has sent yet. The job keeps it open; nothing is guessed.
2. Three days later the invoice arrives, and the payment is matched to it by its reference.
3. The failure drills, the tenant row filter and mask, and the scores against known answers.

Job runs are sped up, and the video says by how much. It was recorded with the scripts in [demo/](demo).

<video src="docs/media/demo.webm" controls width="100%"></video>

<!-- github-video -->


https://github.com/user-attachments/assets/9e711247-908d-4c6c-b814-c6189632c7ea


If the player does not appear, [download the video](docs/media/demo.mp4).

## Results

Everything below was measured on Databricks Free Edition (serverless). The dataset has 2,000 generated scenarios, 20 merchants, 2,219 invoices and 2,201 payments, and every true match is known.

| What was checked | Result |
|---|---|
| Matching precision: allocations that are correct | **1.000**: all 2,036 are correct, with exact amounts |
| Matching recall: true allocations found | **0.964**. Every miss is a case designed to go to a person: ambiguous candidates or a currency mismatch |
| Gold tables compared with the local kernel on the same source data | **identical**: 2,132 allocations and 4,420 statuses, 0 rows different |
| Tenant isolation, queried as real separate principals | **22/22 checks**: a merchant sees only its own rows in every table, and an unmapped principal sees none |
| Failure drills | **49/49 checks across 6 drills**, described below |

| Drill | What was done to it | What it proved |
|---|---|---|
| 1. Duplicate events | Re-delivered all 4,045 change records | Silver and gold unchanged |
| 2. Out-of-order updates | Re-sent 113 superseded versions, shuffled, including creates of deleted rows | Silver and gold unchanged; deleted rows stayed deleted |
| 3. Early payment | Sent a payment 3 days before its invoice existed | Kept open and aged, then matched when the invoice arrived |
| 4. Schema change | Renamed a source column in Postgres | Records quarantined, not loaded with a null; accepted, replayed, matched |
| 6. Crash between writes | Killed the run after each of its 4 writes | Final state equal to an uninterrupted run, row for row |
| 11. Explain a past report | Late data changed a published figure | All 12 figures rebuilt from history alone; every change listed |

Two drills found real bugs before they could happen in production:
- **Late data was silently discarded.** A dedupe watermark on Kafka time would have dropped a lagging topic without any error.
- **A renamed column became a silent null.** A fixed-schema parse would have loaded payments with their references missing.

Both are fixed, and both fixes are proven by the drills. The full write-up is in [docs/drills.md](docs/drills.md).

## How it works

### Data flow

```mermaid
flowchart LR
    subgraph laptop["Laptop · Docker"]
        direction LR
        PG[("Postgres<br/>invoices · payments · decisions")]
        DBZ["Debezium<br/>logical decoding"]
        RP[["Redpanda<br/>one topic per table"]]
        BR["mizan bridge<br/>offsets committed after files land"]
        PG --> DBZ --> RP --> BR
    end
    UBL["UBL invoice files<br/>from ERP merchants"]
    subgraph dbx["Databricks Free Edition · Unity Catalog"]
        VOL[("Volume<br/>landing files")]
        BRZ["bronze<br/>every delivery, as received"]
        CON{"data<br/>contracts"}
        Q["ops.quarantine<br/>owner + replay path"]
        SIL["silver<br/>AUTO CDC by log position"]
        JOB["reconcile job<br/>changed merchants only"]
        K["kernel<br/>pure Python rules"]
        GOLD["gold<br/>allocation · status · history · snapshots"]
        VOL -->|Auto Loader| BRZ --> CON
        CON -->|valid| SIL
        CON -->|broken| Q
        Q -.->|replay once fixed| VOL
        SIL -->|change data feed| JOB
        JOB <--> K
        JOB --> GOLD
    end
    BR --> VOL
    UBL --> VOL
    GOLD --> USERS["merchants and analysts<br/>row filter + personal-data mask"]
```

- **Change capture runs locally:** Postgres, Debezium and Redpanda in Docker. Free Edition can't reach a local Kafka, so a small bridge ships Kafka records to a Unity Catalog Volume as files. Offsets are committed only after the files are written. See [ADR 0003](docs/adr/0003-debezium-redpanda-file-bridge.md).
- **Bronze** keeps every delivery as received.
- **Silver** applies data contracts. A record that breaks its contract goes to `ops.quarantine`, owned by the team that sent it, with a replay path. Valid records are applied with AUTO CDC, ordered by the Postgres log position, so a late or repeated change can't overwrite a newer one.
- **The reconcile job** reads silver's change data feed to find which merchants changed, and recomputes only those. See [ADR 0001](docs/adr/0001-stored-open-items.md) for why open items are stored and recomputed rather than matched by joining two streams.

### Matching rules

The kernel, in [src/mizan/kernel](src/mizan/kernel), decides each payment on the strongest evidence available:

```mermaid
flowchart TD
    P["payment"] --> D{"same provider, transaction ID<br/>and kind as another payment?"}
    D -->|yes| DUP["duplicate<br/>linked to the original"]
    D -->|no| MAN{"analyst decision?"}
    MAN -->|allocate| A0["allocate as decided<br/>never overridden"]
    MAN -->|none| R{"invoice references<br/>in the payment text?"}
    R -->|one| R1["allocate the whole payment<br/>reference match"]
    R -->|several| R2["oldest invoice first,<br/>the rest to the newest"]
    R -->|"invoice not arrived yet"| OPEN1["open<br/>reference not found"]
    R -->|"currency differs"| REV["needs review"]
    R -->|none| C{"open invoices for the same customer,<br/>currency and amount, inside the window?"}
    C -->|"exactly one, unclaimed"| INF["allocate<br/>flagged as inferred"]
    C -->|"several, or claimed by another payment"| REV
    C -->|none| OPEN2["open<br/>retried when new data arrives"]
```

An analyst's exclusion removes that payment-invoice pair from every automatic rule. Refunds and chargebacks are applied last, against the original payment's allocations, newest invoice first. The kernel is plain Python with no Spark and no I/O, so every rule is tested on a laptop. Its property tests show that input order, redelivery and grouping never change the answer.

### Safe reruns

Each run writes gold in a fixed order, and every step is safe to repeat:

```mermaid
flowchart LR
    S{"silver changed?"} -->|no| NOOP["no-op"]
    S -->|"yes: these merchants"| F["run ID =<br/>fingerprint of the input"]
    F --> K["kernel,<br/>once per merchant"]
    K --> H["1 · history<br/>insert-only on item + run ID"]
    H --> AL["2 · allocations<br/>upsert, retire, never delete"]
    AL --> ST["3 · statuses<br/>upsert real changes only"]
    ST --> PR["4 · progress<br/>silver versions consumed"]
    PR --> LOG["run log"]
```

A crash after any step leaves progress unsaved, so the next run sees the same input and computes the same run ID. Steps that already finished then write nothing new, and the rest complete. Drill 6 proves this by crashing after each step in turn.

### Tenancy

All merchants share one set of tables, and what each principal can see is data in a single table:

```mermaid
flowchart LR
    U["query from a user or<br/>service principal"] --> RF{"row filter<br/>ops.can_see_merchant"}
    MA[("ops.merchant_access<br/>principal → merchant, or * for all")] -.-> RF
    MA -.-> MK
    RF -->|"mapped to this merchant, or *"| MK{"mask on payer_name"}
    RF -->|"no mapping"| HIDE["row hidden"]
    MK -->|"can_see_pii"| PLAIN["value shown"]
    MK -->|otherwise| RED["REDACTED"]
    W["pipeline and jobs"] -->|"must be mapped to *,<br/>checked before every write"| RF
```

The same filter is attached to every silver and gold table, and the mask to `payer_name`. Granting or revoking access is adding or deleting a row. See [ADR 0002](docs/adr/0002-shared-tables-row-filters.md), including two findings: Free Edition groups can't be used in Unity Catalog grants, and a filtered MERGE silently duplicates rows its writer can't see. That second finding is why writers check that they see every merchant before they write.

### Data

The generator, in [src/mizan/generator](src/mizan/generator), writes source operations in commit order with a known answer for every match. It covers 15 scenarios:
- exact, partial, overpaid and multi-reference payments;
- inferred matches;
- ambiguous candidates, some resolved by an analyst's manual decision;
- currency mismatches;
- duplicates, refunds and credit notes;
- corrected and deleted invoices;
- early payments;
- unmatched payments, and references to invoices that do not exist.

ERP merchants send invoices as UBL 2.1-style XML files. Money is kept in integer minor units throughout, and business dates use Riyadh time.

## Run it

Needs [uv](https://docs.astral.sh/uv/) and Python 3.11 or later. Docker is needed for change capture, and the Databricks CLI for the platform.

**On a laptop (no cloud):**

```powershell
uv sync
uv run pytest                                             # 50 tests: rules, properties, generator, policies
uv run mizan generate --out data/sample --scenarios 2000
uv run mizan evaluate --data data/sample                  # precision and recall against known answers
```

**Change capture:**

```powershell
docker compose -f infra/local/docker-compose.yml up -d
curl.exe -X POST -H "Content-Type: application/json" --data "@infra/local/debezium/mizan-postgres.json" http://localhost:8083/connectors
uv run mizan load-postgres --data data/sample             # replays the generated operations
uv run mizan bridge --once                                # Kafka → Volume; Redpanda Console on :8080
```

**On Databricks.** Create the catalog `mizan_dev` in the UI; Free Edition can't create catalogs from the CLI. Then:

```powershell
databricks auth login --host <your workspace URL>
foreach ($s in "bronze", "silver", "gold", "ops") { databricks schemas create $s mizan_dev }
databricks volumes create mizan_dev bronze landing MANAGED
uv run mizan upload-ubl; uv run mizan upload-reference
databricks bundle deploy
databricks bundle run mizan_reconcile                     # govern → ingest → reconcile → publish
uv run mizan isolation-check                              # creates two test service principals
```

The `mizan_reconcile` job runs four tasks in order:

```mermaid
flowchart LR
    G["govern<br/>access table, filter, mask"] --> I["ingest<br/>Lakeflow pipeline"] --> R["reconcile<br/>kernel → gold"] --> P["publish_report<br/>snapshots and views"]
```

Set the workspace host in [databricks.yml](databricks.yml) to your own. The drills and their commands are in [docs/drills.md](docs/drills.md).

## Repository

| Path | What is there |
|---|---|
| [src/mizan/kernel](src/mizan/kernel) | Matching rules, statuses and the grouping that keeps merchants independent |
| [src/mizan/generator](src/mizan/generator) | Synthetic sources with known answers; UBL writer and parser |
| [pipelines/ingest.py](pipelines/ingest.py) | Lakeflow pipeline: bronze, contracts, quarantine, silver |
| [src/mizan/spark_recon.py](src/mizan/spark_recon.py) | The reconcile job's change detection and gold writes |
| [src/mizan/governance.py](src/mizan/governance.py) | Access table, row filter, mask and the writer guard |
| [src/mizan/drills.py](src/mizan/drills.py), [drill_tools.py](src/mizan/drill_tools.py) | Failure drills and their checks |
| [infra/local](infra/local) | Postgres, Debezium and Redpanda for local change capture |
| [demo](demo) | Records and assembles the demo video: browser scenes, terminal replays, captions |
| [docs](docs) | Decision records and drill results; the original brief is [idea.md](idea.md) |

## Scope

The implementation was based on a 16-week brief, with certain components intentionally excluded from the scope:
- Snowflake and Terraform;
- the 100-million-row history and the skew and spike load tests (drills 7 and 8);
- shadow recompute for a bad rule (drill 9);
- recovering lost capture or checkpoints (drills 5 and 10).

The crash drill's target schema is the starting point for the shadow recompute. On a full Databricks account, the access table would name account groups instead of individual principals.
