# 3. Debezium and Kafka locally, shipped to Databricks as files

Status: accepted, 2026-12-09

## Context

The brief asks for log-based change capture through Kafka. The platform runs on Databricks Free Edition, which is serverless only and cannot open connections to a broker on a laptop.

## Decision

- Postgres, Debezium (Kafka Connect) and Redpanda (Kafka API) run in Docker Compose.
- A small bridge (`mizan bridge`) consumes the change topics and writes batches of JSON lines to a Unity Catalog Volume. Each record keeps its topic, partition and offset. The bridge commits Kafka offsets only after a file is written, so delivery is at least once.
- Auto Loader reads the Volume into bronze. Bronze removes delivery duplicates on topic, partition and offset.
- UBL invoice files go to a second Volume path and follow the same route.

Ordering uses the Postgres LSN of each change (`source.lsn`), never arrival time. Two transactions that change the same row are serialised by its lock, so each later change of that row has a higher LSN.

Messages are JSON without a schema registry. The schema registry would only help between Debezium and the bridge, and Databricks cannot reach it. Contracts are enforced when bronze becomes silver: a record that fails its contract goes to quarantine with a replay status, so nothing is lost silently.

## Consequences

- Real change capture, replication slots and connector recovery can all be demonstrated locally.
- Freshness includes the bridge's flush interval and the job's schedule. On Free Edition, minutes are realistic and seconds are not.
- With network access, the same bronze code could read Kafka directly. Only the source changes.
