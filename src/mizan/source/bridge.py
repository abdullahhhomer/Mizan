"""Ship change events from Kafka to files that Auto Loader can read.

Databricks Free Edition cannot reach a broker on a laptop, so this process sits in between.
Delivery is at least once:
  1. poll a batch of records
  2. write them as one JSON-lines file per topic partition (to a UC Volume or a folder)
  3. only then commit the Kafka offsets
A crash between 2 and 3 re-sends some records in a new file. Bronze removes them by
(topic, partition, offset), so a redelivery never counts twice.
"""

from __future__ import annotations

import io
import json
import logging
import time
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

log = logging.getLogger("mizan.bridge")

TOPICS = ("mizan.source.invoices", "mizan.source.payments", "mizan.source.decisions")


class Sink(Protocol):
    def write(self, relative_path: str, data: bytes) -> None: ...


@dataclass
class FolderSink:
    root: Path

    def write(self, relative_path: str, data: bytes) -> None:
        target = self.root / relative_path
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_suffix(".tmp")
        tmp.write_bytes(data)
        tmp.replace(target)  # readers never see a half-written file


@dataclass
class VolumeSink:
    """Writes to a Unity Catalog Volume, e.g. /Volumes/mizan_dev/bronze/landing/cdc."""

    root: str

    def __post_init__(self) -> None:
        from databricks.sdk import WorkspaceClient  # optional dependency

        self.client = WorkspaceClient()  # auth from ~/.databrickscfg or env vars

    def write(self, relative_path: str, data: bytes) -> None:
        path = f"{self.root.rstrip('/')}/{relative_path}"
        self.client.files.upload(path, io.BytesIO(data), overwrite=True)


def _record(msg) -> dict:
    ts_type, ts = msg.timestamp()
    return {
        "topic": msg.topic(),
        "partition": msg.partition(),
        "offset": msg.offset(),
        "kafka_timestamp_ms": ts if ts_type else None,
        "key": msg.key().decode("utf-8") if msg.key() else None,
        "value": msg.value().decode("utf-8") if msg.value() else None,
    }


def batch_path(topic: str, partition: int, records: list[dict]) -> str:
    table = topic.rsplit(".", 1)[-1]
    first, last = records[0]["offset"], records[-1]["offset"]
    return f"{table}/{topic}-p{partition}-{first:012d}-{last:012d}.jsonl"


def run(
    sink: Sink,
    bootstrap: str = "localhost:19092",
    group_id: str = "mizan-bridge",
    max_records: int = 1000,
    max_wait_s: float = 30.0,
    once: bool = False,
    idle_exit_s: float = 10.0,
) -> int:
    """Run until stopped, or with once=True until no new records arrive for idle_exit_s."""
    from confluent_kafka import Consumer, KafkaException, TopicPartition

    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": group_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
    })  # fmt: skip
    consumer.subscribe(list(TOPICS))
    shipped = 0
    buffer: dict[tuple[str, int], list[dict]] = defaultdict(list)
    buffered = 0
    batch_started = time.monotonic()
    last_record = time.monotonic()

    def flush() -> None:
        nonlocal buffered, shipped, batch_started
        if not buffered:
            return
        commits = []
        for (topic, partition), records in sorted(buffer.items()):
            body = "".join(json.dumps(r, separators=(",", ":")) + "\n" for r in records)
            sink.write(batch_path(topic, partition, records), body.encode("utf-8"))
            commits.append(TopicPartition(topic, partition, records[-1]["offset"] + 1))
        consumer.commit(offsets=commits, asynchronous=False)  # only after every file is written
        log.info("shipped %d records in %d files", buffered, len(commits))
        shipped += buffered
        buffer.clear()
        buffered = 0
        batch_started = time.monotonic()

    try:
        while True:
            msg = consumer.poll(1.0)
            now = time.monotonic()
            if msg is not None:
                if msg.error():
                    raise KafkaException(msg.error())
                buffer[(msg.topic(), msg.partition())].append(_record(msg))
                buffered += 1
                last_record = now
            if buffered >= max_records or (buffered and now - batch_started >= max_wait_s):
                flush()
            if once and now - last_record >= idle_exit_s:
                flush()
                return shipped
    except KeyboardInterrupt:
        flush()
        return shipped
    finally:
        consumer.close()


def upload_folder(local_root: Path, sink: Sink, pattern: str = "**/*.xml") -> int:
    """Upload files such as UBL invoices, keeping their relative paths. Rerunning is safe."""
    n = 0
    for path in sorted(local_root.glob(pattern)):
        sink.write(path.relative_to(local_root).as_posix(), path.read_bytes())
        n += 1
    return n
