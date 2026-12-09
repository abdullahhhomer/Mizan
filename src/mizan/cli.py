"""Command line: generate synthetic data and score the kernel against it.

mizan generate --out data/sample --scenarios 2000
mizan evaluate --data data/sample
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
import time
from collections.abc import Sequence
from datetime import date, datetime
from pathlib import Path

from mizan.evaluate import report, score
from mizan.generator import Expectation, Op, TruthPair, apply_ops, generate, to_facts
from mizan.generator.ubl import to_ubl
from mizan.kernel import MerchantSettings, reconcile

CATALOG = os.environ.get("MIZAN_CATALOG", "mizan_dev")
LOCAL_DSN = "postgresql://mizan:mizan_local@localhost:5432/mizan"  # docker compose only


def _json_default(value: object) -> str:
    if isinstance(value, datetime | date):
        return value.isoformat()
    if isinstance(value, frozenset):
        return sorted(value)
    raise TypeError(f"cannot serialise {type(value).__name__}")


def _write_jsonl(path: Path, records: Sequence[dict]) -> None:
    with path.open("w", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, default=_json_default) + "\n")


def _read_jsonl(path: Path) -> list[dict]:
    with path.open(encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def cmd_generate(args: argparse.Namespace) -> None:
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    ds = generate(
        seed=args.seed,
        scenarios=args.scenarios,
        merchants=args.merchants,
        start=date.fromisoformat(args.start),
        days=args.days,
    )
    _write_jsonl(out / "ops.jsonl", [dataclasses.asdict(op) for op in ds.ops])
    _write_jsonl(out / "truth.jsonl", [dataclasses.asdict(t) for t in ds.truth])
    _write_jsonl(out / "expectations.jsonl", [dataclasses.asdict(e) for e in ds.expectations])
    _write_jsonl(out / "merchants.jsonl", [dataclasses.asdict(m) for m in ds.merchants])
    ubl_dir = out / "ubl"
    ubl_files = 0
    for op in ds.ops:
        if op.channel == "ubl":
            folder = ubl_dir / op.row["merchant_id"]
            folder.mkdir(parents=True, exist_ok=True)
            (folder / f"{op.row['invoice_id']}.xml").write_bytes(to_ubl(op.row))
            ubl_files += 1
    print(
        f"seed {ds.seed}: {len(ds.ops)} source operations, {ubl_files} UBL files, "
        f"{len(ds.truth)} true allocations, {len(ds.merchants)} merchants -> {out}"
    )
    for name, n in ds.scenario_counts.most_common():
        print(f"  {name:<18} {n}")


def _read_ops(data: Path) -> list[Op]:
    return [
        Op(**{**r, "committed_at": datetime.fromisoformat(r["committed_at"])})
        for r in _read_jsonl(data / "ops.jsonl")
    ]


def cmd_evaluate(args: argparse.Namespace) -> None:
    data = Path(args.data)
    ops = _read_ops(data)
    truth = [TruthPair(**r) for r in _read_jsonl(data / "truth.jsonl")]
    expectations = [
        Expectation(**{**r, "statuses": frozenset(r["statuses"])})
        for r in _read_jsonl(data / "expectations.jsonl")
    ]
    settings = {
        r["merchant_id"]: MerchantSettings(**r["settings"])
        for r in _read_jsonl(data / "merchants.jsonl")
    }
    invoices, payments, decisions = to_facts(apply_ops(ops))
    started = time.perf_counter()
    result = reconcile(invoices, payments, decisions, settings)
    elapsed = time.perf_counter() - started
    print(f"reconciled {len(invoices)} invoices and {len(payments)} payments in {elapsed:.2f}s\n")
    print(report(score(result, truth, expectations)))


def cmd_load_postgres(args: argparse.Namespace) -> None:
    from mizan.source.postgres import load

    ops = [op for op in _read_ops(Path(args.data)) if op.seq <= (args.until_seq or op.seq)]
    started = time.perf_counter()
    n = load(ops, args.dsn, rate=args.rate)
    print(f"applied {n} source operations in {time.perf_counter() - started:.1f}s")


def _sink(dest: str):
    from mizan.source.bridge import FolderSink, VolumeSink

    return VolumeSink(dest) if dest.startswith("/Volumes/") else FolderSink(Path(dest))


def cmd_bridge(args: argparse.Namespace) -> None:
    import logging

    from mizan.source.bridge import run

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    n = run(
        _sink(args.dest),
        bootstrap=args.bootstrap,
        group_id=args.group,
        max_records=args.max_records,
        max_wait_s=args.max_wait,
        once=args.once,
    )
    print(f"shipped {n} change records to {args.dest}")


def cmd_upload_ubl(args: argparse.Namespace) -> None:
    from mizan.source.bridge import upload_folder

    n = upload_folder(Path(args.data) / "ubl", _sink(args.dest))
    print(f"uploaded {n} UBL files to {args.dest}")


def cmd_upload_reference(args: argparse.Namespace) -> None:
    sink = _sink(args.dest)
    path = Path(args.data) / "merchants.jsonl"
    sink.write("merchants.jsonl", path.read_bytes())
    print(f"uploaded merchant settings to {args.dest}/merchants.jsonl")


def cmd_isolation_check(args: argparse.Namespace) -> None:
    from mizan.isolation import run

    if not run(CATALOG, args.merchant, args.warehouse):
        raise SystemExit(1)


def cmd_drill(args: argparse.Namespace) -> None:
    from mizan import drill_tools as d

    actions = {
        "redeliver": lambda: d.redeliver(CATALOG),
        "stale": lambda: d.stale(CATALOG),
        "early-payment": lambda: d.early_payment(args.step),
        "schema-change": lambda: d.schema_change(CATALOG),
        "replay-quarantine": lambda: d.replay_quarantine(CATALOG),
        "explain": lambda: d.explain_report(CATALOG, args.merchant),
        "verify": lambda: {
            "1": lambda: d.verify(CATALOG, "1"),
            "2": lambda: d.verify(CATALOG, "2"),
            "3": lambda: d.verify_early_payment(CATALOG, args.step),
            "4": lambda: d.verify_schema_change(CATALOG, args.step),
        }[args.drill](),
    }
    if actions[args.action]() is False:
        raise SystemExit(1)


def cmd_demo(args: argparse.Namespace) -> None:
    from mizan import demo

    {"pay": demo.pay, "invoice": demo.invoice, "status": lambda: demo.status(CATALOG)}[args.step]()


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="mizan")
    sub = parser.add_subparsers(required=True)

    g = sub.add_parser("generate", help="write synthetic source data with known answers")
    g.add_argument("--out", default="data/sample")
    g.add_argument("--seed", type=int, default=7)
    g.add_argument("--scenarios", type=int, default=2000)
    g.add_argument("--merchants", type=int, default=20)
    g.add_argument("--start", default="2026-11-01")
    g.add_argument("--days", type=int, default=28)
    g.set_defaults(func=cmd_generate)

    e = sub.add_parser("evaluate", help="reconcile generated data and score it")
    e.add_argument("--data", default="data/sample")
    e.set_defaults(func=cmd_evaluate)

    lp = sub.add_parser("load-postgres", help="replay source operations into Postgres")
    lp.add_argument("--data", default="data/sample")
    lp.add_argument("--dsn", default=os.environ.get("MIZAN_PG_DSN", LOCAL_DSN))
    lp.add_argument("--rate", type=float, default=0.0, help="events per second; 0 = max")
    lp.add_argument("--until-seq", type=int, default=0, help="stop after this log position")
    lp.set_defaults(func=cmd_load_postgres)

    br = sub.add_parser("bridge", help="ship change topics to a UC Volume or a folder")
    br.add_argument("--dest", default=f"/Volumes/{CATALOG}/bronze/landing/cdc")
    br.add_argument("--bootstrap", default="localhost:19092")
    br.add_argument("--group", default="mizan-bridge")
    br.add_argument("--max-records", type=int, default=1000)
    br.add_argument("--max-wait", type=float, default=30.0, help="seconds before a flush")
    br.add_argument("--once", action="store_true", help="exit when caught up")
    br.set_defaults(func=cmd_bridge)

    ub = sub.add_parser("upload-ubl", help="upload generated UBL invoice files")
    ub.add_argument("--data", default="data/sample")
    ub.add_argument("--dest", default=f"/Volumes/{CATALOG}/bronze/landing/ubl")
    ub.set_defaults(func=cmd_upload_ubl)

    ur = sub.add_parser("upload-reference", help="upload per-merchant matching settings")
    ur.add_argument("--data", default="data/sample")
    ur.add_argument("--dest", default=f"/Volumes/{CATALOG}/bronze/landing/reference")
    ur.set_defaults(func=cmd_upload_reference)

    ic = sub.add_parser("isolation-check", help="query as separate principals; prove isolation")
    ic.add_argument("--merchant", default="M001")
    ic.add_argument("--warehouse", default=None, help="SQL warehouse id; default: the first")
    ic.set_defaults(func=cmd_isolation_check)

    dr = sub.add_parser("drill", help="inject a failure drill's fault, or verify the outcome")
    dr.add_argument(
        "action",
        choices=["redeliver", "stale", "early-payment", "schema-change", "replay-quarantine",
                 "explain", "verify"],
    )  # fmt: skip
    dr.add_argument("drill", nargs="?", choices=["1", "2", "3", "4"], help="for verify")
    dr.add_argument("--step", help="drill 3: pay | invoice; drill 4: quarantined | resolved")
    dr.add_argument("--merchant", default="M001", help="drill 11")
    dr.set_defaults(func=cmd_drill)

    dm = sub.add_parser("demo", help="the demo video's live story: payment, then invoice")
    dm.add_argument("step", choices=["pay", "invoice", "status"])
    dm.set_defaults(func=cmd_demo)

    args = parser.parse_args(argv)
    args.func(args)


if __name__ == "__main__":
    main()
