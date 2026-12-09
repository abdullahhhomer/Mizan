# Mizan

Multi-tenant invoice reconciliation for a fictional Saudi payments company. All data is synthetic.

Mizan (ميزان) means "balance". The platform tells each merchant which invoices are paid, which are not, and why, and gives the same answer after any retry, crash or replay.

> Work in progress. The design brief is in [idea.md](idea.md) and the decisions are in [docs/adr](docs/adr).

## How it fits together

```
Postgres --Debezium--> Redpanda --mizan bridge--> UC Volume --Auto Loader--> bronze
UBL XML files ------------------------------------^                            |
                                                                AUTO CDC (by LSN)
                                                                               v
                         gold: allocation, status, history  <--kernel--  silver
```

The matching rules live in [src/mizan/kernel](src/mizan/kernel). They are plain Python with no Spark and no I/O, so every rule is tested on a laptop. Spark only gathers each group of linked items and calls the kernel.

## Quick start

```bash
uv sync
uv run pytest                                            # rules, properties, generator
uv run mizan generate --out data/sample --scenarios 2000
uv run mizan evaluate --data data/sample                 # precision and recall vs known answers
```

Local change capture (needs Docker):

```bash
docker compose -f infra/local/docker-compose.yml up -d
curl -X POST -H "Content-Type: application/json" \
     --data @infra/local/debezium/mizan-postgres.json \
     http://localhost:8083/connectors
uv run mizan load-postgres --data data/sample --rate 50
# Redpanda Console: http://localhost:8080
```

## Results so far

Kernel only, measured on generated data (seed 7, 2,000 scenarios, 20 merchants):

| Measure | Result |
| --- | --- |
| Precision (allocations that are correct) | 1.000 |
| Recall (true allocations found) | 0.964 |
| Expected statuses met | all |

All of the missed matches are deliberate. They are payments that a human must decide: ambiguous candidates with no analyst decision yet, and payments in a different currency from the invoice.
