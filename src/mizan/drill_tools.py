"""Failure drills driven from a laptop: inject a fault as landing files, then verify.

    mizan drill redeliver   drill 1: every ingested change record arrives a second time
    mizan drill stale       drill 2: every superseded row version arrives again, shuffled
    (run the mizan_reconcile job)
    mizan drill verify 1|2  compare every layer with the fingerprint taken before injecting

Injecting saves a fingerprint first, so verify always compares against the state the
fault was applied to. Results are printed and appended to ops.drill_results.
"""

from __future__ import annotations

import json
import os
import random
import time
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from mizan.governance import SILVER_TABLES, silver_schema
from mizan.warehouse import client, default_warehouse, query

STATE_DIR = Path("data/drills")
RESULTS_DDL = (
    "drill STRING, check_name STRING, passed BOOLEAN, detail STRING, recorded_at TIMESTAMP"
)
DELIVERY_COLS = {"ingested_at", "source_ref"}  # change on every delivery, by design
ALLOCATION = "merchant_id, payment_id, invoice_id, amount_minor, method, rule_version"
STATUS = (
    "merchant_id, item_type, item_id, status, reason, amount_minor, settled_minor, "
    "balance_minor, candidates, related_id, rule_version"
)
DRILL_NAMES = {
    "1": "1 duplicate events",
    "2": "2 out-of-order updates",
    "3": "3 early payment",
    "4": "4 surprise schema change",
    "11": "11 explain a past report",
}


def _hash(cols: str) -> str:
    return f"coalesce(sum(CAST(xxhash64({cols}) AS DECIMAL(38,0))), 0)"


def _silver_cols(catalog: str, table: str) -> str:
    names = [c.split()[0] for c in silver_schema(catalog, table).split(", ")]
    return ", ".join(n for n in names if n not in DELIVERY_COLS)


def fingerprint(w, wh: str, catalog: str) -> dict[str, str]:
    c = catalog
    one = {
        "bronze records": f"SELECT count(*) FROM {c}.bronze.cdc_events",
        "bronze distinct positions": (
            f"SELECT count(DISTINCT topic, partition, offset) FROM {c}.bronze.cdc_events"
        ),
        "quarantined": f"SELECT count(*) FROM {c}.ops.quarantine",
        "gold active allocations": (
            f"SELECT count(*) || ' / ' || {_hash(ALLOCATION)} FROM {c}.gold.allocation "
            f"WHERE is_active"
        ),
        "gold statuses": f"SELECT count(*) || ' / ' || {_hash(STATUS)} FROM {c}.gold.recon_status",
        "gold history rows": f"SELECT count(*) FROM {c}.gold.recon_history",
        "reconcile runs logged": f"SELECT count(*) FROM {c}.ops.recon_runs",
    }
    for t in SILVER_TABLES:
        one[f"silver {t}"] = (
            f"SELECT count(*) || ' rows, ' || count_if(is_deleted) || ' deleted / ' || "
            f"{_hash(_silver_cols(c, t))} FROM {c}.silver.{t}"
        )
    return {k: query(w, wh, sql)[0][0] for k, sql in one.items()}


def _bronze_records(w, wh: str, catalog: str) -> list[dict]:
    rows = query(
        w,
        wh,
        f"""
        SELECT topic, partition, offset, kafka_timestamp_ms, key, value
        FROM {catalog}.bronze.cdc_events
        QUALIFY row_number() OVER (PARTITION BY topic, partition, offset ORDER BY ingested_at) = 1
        ORDER BY topic, partition, offset""",
    )
    return [
        {
            "topic": t,
            "partition": int(p),
            "offset": int(o),
            "kafka_timestamp_ms": int(ts) if ts else None,
            "key": k,
            "value": v,
        }
        for t, p, o, ts, k, v in rows
    ]


def _write(catalog: str, prefix: str, records: list[dict], per_file: int) -> int:
    from mizan.source.bridge import VolumeSink

    sink = VolumeSink(f"/Volumes/{catalog}/bronze/landing/cdc")
    by_table: dict[str, list[dict]] = {}
    for r in records:
        by_table.setdefault(r["topic"].rsplit(".", 1)[-1], []).append(r)
    files = 0
    for table, rs in sorted(by_table.items()):
        for i in range(0, len(rs), per_file):
            part = rs[i : i + per_file]
            body = "".join(json.dumps(r, separators=(",", ":")) + "\n" for r in part)
            sink.write(f"{table}/{prefix}-{i // per_file:04d}.jsonl", body.encode())
            files += 1
    return files


def _save(name: str, data: dict) -> None:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    (STATE_DIR / f"{name}.json").write_text(json.dumps(data, indent=2), encoding="utf-8")


def _load(name: str) -> dict:
    return json.loads((STATE_DIR / f"{name}.json").read_text(encoding="utf-8"))


def redeliver(catalog: str) -> None:
    """Drill 1: a bridge that crashed before committing offsets sends everything again."""
    w = client()
    wh = default_warehouse(w)
    before = fingerprint(w, wh, catalog)
    records = _bronze_records(w, wh, catalog)
    # Same topic, partition and offset as the originals (a true redelivery), in batches
    # cut differently from the bridge's, so no file name repeats.
    stamp = time.strftime("%Y%m%d%H%M%S")
    files = _write(catalog, f"drill1-redeliver-{stamp}", records, per_file=333)
    _save("drill1", {"before": before, "injected": len(records), "files": files})
    print(f"drill 1: re-delivered {len(records)} change records in {files} files")


def stale(catalog: str, seed: int = 2) -> None:
    """Drill 2: superseded versions arrive late and shuffled, with fresh Kafka positions."""
    w = client()
    wh = default_warehouse(w)
    before = fingerprint(w, wh, catalog)
    events: dict[tuple[str, str], list[tuple[int, dict, dict]]] = {}
    for r in _bronze_records(w, wh, catalog):
        if not r["value"]:
            continue  # tombstones carry nothing to re-apply
        e = json.loads(r["value"])
        events.setdefault((r["topic"], r["key"]), []).append((e["source"]["lsn"], e, r))
    injected, now_ms, offsets = [], int(time.time() * 1000), {}
    kinds = dict.fromkeys(
        (
            "older update",
            "create of a since-updated row",
            "create of a since-deleted row",
            "snapshot read of a since-deleted row",
        ),
        0,
    )
    for (topic, _key), versions in events.items():
        versions.sort(key=lambda v: v[0])
        newest_op = versions[-1][1]["op"]
        for _lsn, e, r in versions[:-1]:
            sends = [e]
            if e["op"] == "c" and newest_op == "d":
                kinds["create of a since-deleted row"] += 1
                sends.append({**e, "op": "r"})  # a re-snapshot that raced the delete
                kinds["snapshot read of a since-deleted row"] += 1
            elif e["op"] == "c":
                kinds["create of a since-updated row"] += 1
            else:
                kinds["older update"] += 1
            for ev in sends:
                n = offsets.get((topic, r["partition"]), 1_000_000_000)
                offsets[(topic, r["partition"])] = n + 1
                injected.append(
                    {
                        **r,
                        "offset": n,
                        "kafka_timestamp_ms": now_ms,
                        "value": json.dumps(ev, separators=(",", ":")),
                    }
                )
    random.Random(seed).shuffle(injected)
    stamp = time.strftime("%Y%m%d%H%M%S")
    files = _write(catalog, f"drill2-stale-{stamp}", injected, per_file=50)
    _save("drill2", {"before": before, "injected": len(injected), "files": files, "kinds": kinds})
    print(f"drill 2: sent {len(injected)} superseded versions in {files} shuffled files")
    for k, n in kinds.items():
        print(f"  {k:38} {n}")


def verify(catalog: str, drill: str) -> bool:
    w = client()
    wh = default_warehouse(w)
    saved = _load(f"drill{drill}")
    before, after, n = saved["before"], fingerprint(w, wh, catalog), saved["injected"]

    def num(key: str, state: dict) -> int:
        return int(state[key].split()[0])

    checks = []
    grew = num("bronze records", after) - num("bronze records", before)
    checks.append(
        ("every injected record reached bronze", grew == n, f"bronze grew by {grew}; injected {n}")
    )
    positions = num("bronze distinct positions", after) - num("bronze distinct positions", before)
    want = 0 if drill == "1" else n
    checks.append(
        (
            "distinct Kafka positions grew as expected",
            positions == want,
            f"+{positions}, expected +{want}",
        )
    )
    for key in before:
        if key.startswith(("silver", "gold")) or key == "quarantined":
            checks.append(
                (f"{key} unchanged", before[key] == after[key], f"{before[key]} -> {after[key]}")
            )

    runs = f"{before['reconcile runs logged']} -> {after['reconcile runs logged']}"
    note = f"reconcile runs logged: {runs} (a run that finds no change logs nothing)"
    return _report(w, wh, catalog, DRILL_NAMES[drill], checks, note)


def _report(w, wh: str, catalog: str, drill: str, checks: list, note: str = "") -> bool:
    print(f"drill {drill}")
    for name, ok, detail in checks:
        print(f"  {'PASS' if ok else 'FAIL'}  {name}: {detail}")
    if note:
        print(f"  {note}")
    values = ", ".join(
        "('{}', '{}', {}, '{}', current_timestamp())".format(
            drill, name.replace("'", "''"), str(ok).upper(), detail.replace("'", "''")
        )
        for name, ok, detail in checks
    )
    query(w, wh, f"CREATE TABLE IF NOT EXISTS {catalog}.ops.drill_results ({RESULTS_DDL})")
    query(w, wh, f"INSERT INTO {catalog}.ops.drill_results VALUES {values}")
    passed = sum(ok for _, ok, _ in checks)
    print(f"\n{passed}/{len(checks)} checks passed")
    return passed == len(checks)


# --- drills 3 and 4: through the real source (Postgres, Debezium, Redpanda, bridge) ----------

PG_DSN = os.environ.get("MIZAN_PG_DSN", "postgresql://mizan:mizan_local@localhost:5432/mizan")
D3 = {
    "merchant": "M001",
    "payment_id": "DRILL3-PAY-1",
    "invoice_id": "DRILL3-INV-1",
    "invoice_number": "INV-2026-990001",
    "customer_id": "DRILL3-CUST-1",
}


def _pg():
    import psycopg

    return psycopg.connect(PG_DSN, autocommit=True)


def early_payment(step: str) -> None:
    """Drill 3: the payment lands three days before its invoice exists anywhere."""
    paid_at = datetime.now(UTC).replace(microsecond=0) - timedelta(days=3)
    with _pg() as conn:
        if step == "pay":
            conn.execute(
                """INSERT INTO source.payments (merchant_id, payment_id, provider,
                     provider_txn_id, kind, amount, fee, currency, paid_at, customer_id,
                     payer_name, reference_text, updated_at)
                   VALUES (%s, %s, 'bank_transfer', 'DRILL3-TXN-1', 'payment', 1150.00, 0,
                           'SAR', %s, %s, 'Drill Payer', %s, now())
                   ON CONFLICT DO NOTHING""",
                (
                    D3["merchant"],
                    D3["payment_id"],
                    paid_at,
                    D3["customer_id"],
                    f"Payment for {D3['invoice_number']}",
                ),
            )
            print(
                f"drill 3: payment {D3['payment_id']} paid {paid_at:%Y-%m-%d}, "
                f"referencing {D3['invoice_number']}, which does not exist yet"
            )
        else:
            issue = (paid_at + timedelta(days=3)).date()
            conn.execute(
                """INSERT INTO source.invoices (merchant_id, invoice_id, invoice_number,
                     doc_type, customer_id, issue_date, currency, net_amount, vat_amount,
                     total_amount, updated_at)
                   VALUES (%s, %s, %s, 'invoice', %s, %s, 'SAR', 1000.00, 150.00, 1150.00,
                           now())
                   ON CONFLICT DO NOTHING""",
                (D3["merchant"], D3["invoice_id"], D3["invoice_number"], D3["customer_id"], issue),
            )
            print(
                f"drill 3: invoice {D3['invoice_number']} issued {issue}, three days after "
                f"the payment"
            )


def _one(w, wh: str, sql: str) -> list | None:
    rows = query(w, wh, sql)
    return rows[0] if rows else None


def verify_early_payment(catalog: str, step: str) -> bool:
    w, c = client(), catalog
    wh = default_warehouse(w)
    m, pid, iid = D3["merchant"], D3["payment_id"], D3["invoice_id"]
    pay = _one(
        w,
        wh,
        f"SELECT status, reason, candidates FROM {c}.gold.recon_status "
        f"WHERE merchant_id = '{m}' AND item_id = '{pid}'",
    )
    aging = _one(
        w,
        wh,
        f"SELECT age_days, age_bucket FROM {c}.gold.open_items_aging "
        f"WHERE merchant_id = '{m}' AND item_id = '{pid}'",
    )
    checks = [("payment reached gold", pay is not None, str(pay))]
    if step == "pay":
        checks += [
            (
                "payment kept as an open item, not dropped or force-matched",
                pay is not None and pay[0] == "open" and pay[1] == "reference_not_found",
                f"status {pay and pay[0]}, reason {pay and pay[1]}",
            ),
            (
                "the missing invoice number is recorded on the item",
                pay is not None and D3["invoice_number"] in (pay[2] or ""),
                f"candidates {pay and pay[2]}",
            ),
            (
                "the open payment shows in the aging view",
                aging is not None,
                f"age {aging and aging[0]} days, bucket {aging and aging[1]}",
            ),
        ]
    else:
        inv = _one(
            w,
            wh,
            f"SELECT status, reason FROM {c}.gold.recon_status "
            f"WHERE merchant_id = '{m}' AND item_id = '{iid}'",
        )
        alloc = _one(
            w,
            wh,
            f"SELECT amount_minor, method FROM {c}.gold.allocation WHERE "
            f"merchant_id = '{m}' AND payment_id = '{pid}' AND invoice_id = '{iid}' "
            f"AND is_active",
        )
        hist = query(
            w,
            wh,
            f"SELECT previous_status, status, reason FROM {c}.gold.recon_history "
            f"WHERE merchant_id = '{m}' AND item_id = '{pid}' ORDER BY changed_at",
        )
        checks += [
            (
                "the invoice's arrival matched the waiting payment",
                pay is not None and pay[0] == "allocated" and pay[1] == "reference_match",
                f"payment {pay and pay[0]} ({pay and pay[1]})",
            ),
            ("invoice paid", inv is not None and inv[0] == "paid", f"invoice {inv}"),
            (
                "allocation of the full amount by reference",
                alloc is not None and alloc[0] == "115000" and alloc[1] == "reference",
                f"{alloc}",
            ),
            (
                "history shows open, then allocated",
                [h[1] for h in hist] == ["open", "allocated"],
                f"{[h[1] for h in hist]}",
            ),
            ("no longer in the aging view", aging is None, f"{aging}"),
        ]
    return _report(w, wh, c, f"{DRILL_NAMES['3']} ({step})", checks)


D4_MERCHANT = "M001"


def schema_change(catalog: str) -> None:
    """Drill 4: the payments team renames reference_text, then keeps writing payments."""
    w = client()
    wh = default_warehouse(w)
    targets = query(
        w,
        wh,
        f"""
        SELECT s.item_id, i.invoice_number, i.customer_id, s.balance_minor
        FROM {catalog}.gold.recon_status s
        JOIN {catalog}.silver.invoices i
          ON i.merchant_id = s.merchant_id AND i.invoice_id = s.item_id
        WHERE s.merchant_id = '{D4_MERCHANT}' AND s.item_type = 'invoice'
          AND s.status = 'open' AND s.reason = 'awaiting_payment' AND i.currency = 'SAR'
        ORDER BY s.item_id LIMIT 3""",
    )
    before = fingerprint(w, wh, catalog)
    with _pg() as conn:
        renamed = conn.execute(
            "SELECT 1 FROM information_schema.columns WHERE table_schema = 'source' "
            "AND table_name = 'payments' AND column_name = 'payment_reference'"
        ).fetchone()
        if not renamed:
            conn.execute(
                "ALTER TABLE source.payments RENAME COLUMN reference_text TO payment_reference"
            )
        for n, (_invoice_id, number, customer, balance) in enumerate(targets, start=1):
            conn.execute(
                """INSERT INTO source.payments (merchant_id, payment_id, provider,
                     provider_txn_id, kind, amount, fee, currency, paid_at, customer_id,
                     payer_name, payment_reference, updated_at)
                   VALUES (%s, %s, 'bank_transfer', %s, 'payment', %s, 0, 'SAR', now(), %s,
                           'Drill Payer', %s, now())
                   ON CONFLICT DO NOTHING""",
                (
                    D4_MERCHANT,
                    f"DRILL4-PAY-{n}",
                    f"DRILL4-TXN-{n}",
                    Decimal(int(balance)) / 100,
                    customer,
                    f"Settlement {number}",
                ),
            )
    pairs = [
        {
            "payment_id": f"DRILL4-PAY-{n}",
            "invoice_id": t[0],
            "invoice_number": t[1],
            "amount_minor": int(t[3]),
        }
        for n, t in enumerate(targets, start=1)
    ]
    _save("drill4", {"before": before, "pairs": pairs})
    print("drill 4: renamed source.payments.reference_text to payment_reference, then wrote:")
    for p in pairs:
        print(f"  {p['payment_id']}  pays {p['invoice_number']}  {p['amount_minor']} halalas")


def verify_schema_change(catalog: str, step: str) -> bool:
    w, c = client(), catalog
    wh = default_warehouse(w)
    pairs = _load("drill4")["pairs"]
    ids = ", ".join(f"'{p['payment_id']}'" for p in pairs)
    in_silver = query(
        w,
        wh,
        f"SELECT payment_id, reference_text, source_ref FROM {c}.silver.payments "
        f"WHERE merchant_id = '{D4_MERCHANT}' AND payment_id IN ({ids})",
    )
    quarantined = query(
        w,
        wh,
        f"SELECT record_id, contract_errors FROM {c}.ops.quarantine_open "
        f"WHERE merchant_id = '{D4_MERCHANT}' AND record_id IN ({ids})",
    )
    if step == "quarantined":
        errors = {e for _, e in quarantined}
        checks = [
            (
                "no renamed record reached silver with a silent null",
                not in_silver,
                f"{len(in_silver)} of {len(pairs)} in silver",
            ),
            (
                "every renamed record is quarantined",
                len(quarantined) == len(pairs),
                f"{len(quarantined)} of {len(pairs)} open in quarantine",
            ),
            (
                "the reason names the drift",
                errors
                == {
                    "schema drift: unexpected field payment_reference; "
                    "schema drift: missing field reference_text"
                },
                "; ".join(sorted(errors)),
            ),
        ]
    else:
        allocs = query(
            w,
            wh,
            f"SELECT payment_id, invoice_id, amount_minor, method FROM "
            f"{c}.gold.allocation WHERE merchant_id = '{D4_MERCHANT}' "
            f"AND payment_id IN ({ids}) AND is_active",
        )
        want = {
            (p["payment_id"], p["invoice_id"], str(p["amount_minor"]), "reference") for p in pairs
        }
        checks = [
            (
                "replayed records reached silver",
                len(in_silver) == len(pairs),
                f"{len(in_silver)} of {len(pairs)}",
            ),
            (
                "the renamed field's value survived",
                all(r[1] and r[1].startswith("Settlement INV-") for r in in_silver),
                "; ".join(f"{r[0]}: {r[1]!r}" for r in in_silver),
            ),
            (
                "each payment matched its invoice by reference",
                set(map(tuple, allocs)) == want,
                f"{len(allocs)} allocations",
            ),
            (
                "quarantine worklist is empty for these records",
                not quarantined,
                f"{len(quarantined)} still open",
            ),
        ]
    return _report(w, wh, c, f"{DRILL_NAMES['4']} ({step})", checks)


def replay_quarantine(catalog: str) -> None:
    """Re-land open quarantined change records so the current contract can accept them.

    Replays use their own offset lane (10^12 x replay batch + original offset): the
    delivery dedupe sees a new delivery, and AUTO CDC still applies a record only if it is
    newer than what silver holds.
    """
    w = client()
    wh = default_warehouse(w)
    rows = query(
        w,
        wh,
        f"SELECT source_ref, payload FROM {catalog}.ops.quarantine_open "
        f"WHERE source_system = 'cdc'",
    )
    batch = int(time.time()) % 9_000_000
    records = []
    for ref, payload in rows:
        topic, partition, offset = ref.rsplit(":", 2)
        records.append(
            {
                "topic": topic,
                "partition": int(partition),
                "offset": batch * 10**12 + int(offset),
                "kafka_timestamp_ms": int(time.time() * 1000),
                "key": None,
                "value": payload,
            }
        )
    files = _write(catalog, f"replay-{time.strftime('%Y%m%d%H%M%S')}", records, per_file=500)
    print(f"replayed {len(records)} quarantined change records in {files} files")


# --- drill 11: explain a past report ---------------------------------------------------------

METRICS = {
    "invoices": "count_if(item_type = 'invoice' AND status != 'void')",
    "open": "count_if(item_type = 'invoice' AND status = 'open')",
    "partially_paid": "count_if(item_type = 'invoice' AND status = 'partially_paid')",
    "paid": "count_if(item_type = 'invoice' AND status = 'paid')",
    "overpaid": "count_if(item_type = 'invoice' AND status = 'overpaid')",
    "needs_review": "count_if(item_type = 'invoice' AND status = 'needs_review')",
    "reversed": "count_if(item_type = 'invoice' AND status = 'reversed')",
    # history keeps settled and balance; balance = amount - settled, so amount is their sum
    "amount_due_minor": "sum(CASE WHEN item_type = 'invoice' AND status != 'void' "
    "THEN settled_minor + balance_minor ELSE 0 END)",
    "settled_minor": "sum(CASE WHEN item_type = 'invoice' AND status != 'void' "
    "THEN settled_minor ELSE 0 END)",
    "open_balance_minor": "sum(CASE WHEN item_type = 'invoice' AND status != 'void' "
    "THEN greatest(balance_minor, 0) ELSE 0 END)",
    "unallocated_payments_minor": "sum(CASE WHEN item_type = 'payment' AND status IN "
    "('open', 'partially_allocated', 'needs_review') "
    "THEN balance_minor ELSE 0 END)",
    "payments_needing_review": "count_if(item_type = 'payment' AND status = 'needs_review')",
}


def _as_of(catalog: str, merchant: str, at_sql: str) -> str:
    """Each item's last known state at a moment, from append-only history alone."""
    return f"""SELECT * FROM (
        SELECT *, row_number() OVER (PARTITION BY item_type, item_id
                                     ORDER BY changed_at DESC, run_id DESC) AS rn
        FROM {catalog}.gold.recon_history
        WHERE merchant_id = '{merchant}' AND changed_at <= {at_sql}) WHERE rn = 1"""


def explain_report(catalog: str, merchant: str) -> bool:
    """Drill 11: reproduce the first published figure, and list every change since."""
    w, c = client(), catalog
    wh = default_warehouse(w)
    snaps = query(
        w,
        wh,
        f"SELECT run_id, report_date, published_at FROM {c}.gold.report_snapshot "
        f"WHERE merchant_id = '{merchant}' ORDER BY published_at",
    )
    if len(snaps) < 2:
        raise SystemExit(f"need two snapshots for {merchant}; found {len(snaps)}")
    (old_run, old_date, old_at), (new_run, _, new_at) = snaps[0], snaps[-1]
    cols = ", ".join(METRICS)

    def stored(run_id: str) -> list:
        return _one(
            w,
            wh,
            f"SELECT {cols} FROM {c}.gold.report_snapshot WHERE merchant_id = "
            f"'{merchant}' AND run_id = '{run_id}'",
        )

    def rebuilt(at: str) -> list:
        exprs = ", ".join(f"{e} AS {k}" for k, e in METRICS.items())
        return _one(w, wh, f"SELECT {exprs} FROM ({_as_of(c, merchant, f'TIMESTAMP{at!r}')})")

    old_stored, old_rebuilt = stored(old_run), rebuilt(old_at)
    new_stored = stored(new_run)
    print(f"report merchant_daily_position for {merchant}, {old_date}")
    print(f"  published {old_at} (run {old_run}) and again {new_at} (run {new_run})\n")
    print(f"  {'figure':28} {'published':>14} {'rebuilt':>14} {'now':>14}")
    for k, a, b, n in zip(METRICS, old_stored, old_rebuilt, new_stored, strict=True):
        print(f"  {k:28} {a:>14} {b:>14} {n:>14}")

    changes = query(
        w,
        wh,
        f"""
        SELECT n.item_type, n.item_id, o.status AS was, n.status AS now, n.reason,
               coalesce(o.settled_minor, 0) AS settled_was, n.settled_minor AS settled_now,
               n.changed_at
        FROM ({_as_of(c, merchant, f"TIMESTAMP{new_at!r}")}) n
        LEFT JOIN ({_as_of(c, merchant, f"TIMESTAMP{old_at!r}")}) o
          ON o.item_type = n.item_type AND o.item_id = n.item_id
        WHERE o.item_id IS NULL OR o.run_id <> n.run_id
        ORDER BY n.changed_at, n.item_type, n.item_id""",
    )
    print(f"\n  {len(changes)} items changed between the two publications:")
    for t, i, was, now, reason, s_was, s_now, at in changes:
        print(
            f"    {at}  {t:8} {i:16} {was or '(new)':>15} -> {now:15} {reason:22} "
            f"settled {s_was} -> {s_now}"
        )

    deltas = rebuilt(new_at)
    checks = [
        (
            "the published figure is reproduced exactly from history",
            old_stored == old_rebuilt,
            "all 12 figures equal"
            if old_stored == old_rebuilt
            else str(
                [k for k, a, b in zip(METRICS, old_stored, old_rebuilt, strict=True) if a != b]
            ),
        ),
        (
            "the later figure is reproduced exactly from history",
            new_stored == deltas,
            "all 12 figures equal" if new_stored == deltas else "differs",
        ),
        (
            "the published row was never overwritten",
            stored(old_run) == old_stored,
            f"run {old_run} still holds its original figures",
        ),
        (
            "the difference is explained by listed changes",
            bool(changes) == (old_stored != new_stored),
            f"{len(changes)} changed items",
        ),
    ]
    return _report(w, wh, c, DRILL_NAMES["11"], checks)
