"""Record the Databricks half of the demo video.

    uv run --no-sync python demo/record.py rehearse   no job runs: query and catalog scenes only
    uv run --no-sync python demo/record.py live       the full story, two real job runs (~15 min)

`live` needs the Docker stack up (Postgres, Debezium, Redpanda), because it writes a new
payment and invoice into Postgres and ships the changes with the bridge.

Each scene is saved as its own clip in data/demo/clips. A job run is recorded in real time
and its task changes are written next to the clip (run-1.json), so the assembler can speed
it up and say by how much.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
import time
from contextlib import suppress
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from browser import session, settle, url  # noqa: E402
from playwright.sync_api import BrowserContext, Page  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
CLIPS = ROOT / "data" / "demo" / "clips"
RAW = ROOT / "data" / "demo" / "raw"
QUERIES_FILE = ROOT / "data" / "demo" / "queries.json"
CATALOG = "mizan_dev"
JOB_ID = 900256621884774
PIPELINE_ID = "9303b97b-d430-4b30-9ca2-2add3486ebba"

DRILLS_SQL = f"""SELECT drill,
       count(*) AS checks,
       count_if(passed) AS passed,
       max(recorded_at) AS last_run
FROM {CATALOG}.ops.drill_results
GROUP BY drill
ORDER BY try_cast(regexp_extract(drill, '(\\\\d+)', 1) AS INT), drill"""


def _status_sql() -> str:
    from mizan.demo import status_sql

    return status_sql(CATALOG)


QUERIES = {
    "status": ("Mizan demo - early payment", _status_sql),
    "drills": ("Mizan demo - failure drills", lambda: DRILLS_SQL),
}


# ---- workspace queries ---------------------------------------------------------------------


def save_query(key: str) -> str:
    """Create or update the saved query, and return its id."""
    from databricks.sdk.service.sql import CreateQueryRequestQuery, UpdateQueryRequestQuery

    from mizan.warehouse import client, default_warehouse

    w = client()
    name, text = QUERIES[key]
    ids = json.loads(QUERIES_FILE.read_text()) if QUERIES_FILE.exists() else {}
    if key in ids:
        with suppress(Exception):
            w.queries.update(
                ids[key],
                update_mask="query_text,display_name",
                query=UpdateQueryRequestQuery(display_name=name, query_text=text()),
            )
            return ids[key]
    q = w.queries.create(
        query=CreateQueryRequestQuery(
            display_name=name, query_text=text(), warehouse_id=default_warehouse(w),
            catalog=CATALOG,
        )
    )  # fmt: skip
    ids[key] = q.id
    QUERIES_FILE.parent.mkdir(parents=True, exist_ok=True)
    QUERIES_FILE.write_text(json.dumps(ids, indent=2))
    return q.id


# ---- browser scenes ------------------------------------------------------------------------


def _dismiss(page: Page) -> None:
    """Close the what's-new and tip popups, which otherwise cover the results."""
    for name in ("Don't show again", "Dismiss", "Got it"):
        for b in page.get_by_role("button", name=name).all():
            with suppress(Exception):
                b.click(timeout=1500)
    with suppress(Exception):
        page.keyboard.press("Escape")


def _close_stray_tabs(page: Page) -> None:
    """The SQL editor reopens every tab it had; close the unsaved drafts."""
    for tab in page.get_by_role("tab").filter(has_text=re.compile(r"New Query \d")).all():
        with suppress(Exception):
            tab.hover(timeout=2000)
            tab.locator('[aria-label*="close the tab"]').click(timeout=2000)
            page.wait_for_timeout(400)


class Scene:
    """One page with its own video, saved as data/demo/clips/<name>.webm on exit.

    `mark` notes a moment in the clip (seconds from its start) in <name>.json, so the
    assembler can cut the loading seconds and know where things happen.
    """

    def __init__(self, ctx: BrowserContext, name: str):
        self.ctx, self.name = ctx, name
        self.meta: dict = {"marks": {}}

    def __enter__(self) -> Scene:
        self.page = self.ctx.new_page()
        self.t0 = time.monotonic()
        return self

    def now(self) -> float:
        return round(time.monotonic() - self.t0, 2)

    def mark(self, label: str) -> None:
        self.meta["marks"][label] = self.now()

    def __exit__(self, *exc) -> None:
        self.mark("end")
        video = self.page.video
        self.page.close()
        CLIPS.mkdir(parents=True, exist_ok=True)
        target = CLIPS / f"{self.name}.webm"
        video.save_as(str(target))
        video.delete()
        (CLIPS / f"{self.name}.json").write_text(json.dumps(self.meta, indent=1))
        print(f"  clip {target.name} ({self.meta['marks']['end']:.0f}s)")


def query_scene(ctx: BrowserContext, name: str, key: str) -> None:
    qid = save_query(key)
    with Scene(ctx, name) as sc:
        page = sc.page
        page.goto(url(f"/sql/editor/{qid}"))
        page.get_by_role("button", name=re.compile(r"^Run")).first.wait_for(timeout=60_000)
        settle(page, 1000)
        _dismiss(page)
        _close_stray_tabs(page)
        page.wait_for_timeout(800)
        sc.mark("ready")
        page.wait_for_timeout(1200)
        page.get_by_role("button", name=re.compile(r"^Run")).first.click()
        sc.mark("run")
        page.get_by_text(re.compile(r"^\d+ rows?")).first.wait_for(timeout=180_000)
        sc.mark("results")
        page.wait_for_timeout(800)
        _dismiss(page)
        page.wait_for_timeout(5000)


def catalog_scene(ctx: BrowserContext, name: str) -> None:
    """silver.payments: the masked payer_name column, then the row filter's function."""
    with Scene(ctx, name) as sc:
        page = sc.page
        page.goto(url(f"/explore/data/{CATALOG}/silver/payments"))
        page.get_by_text("Columns", exact=True).first.wait_for(timeout=60_000)
        settle(page, 1000)
        _dismiss(page)
        sc.mark("ready")
        page.wait_for_timeout(2000)
        page.get_by_role("button", name="2", exact=True).first.click()
        sc.mark("columns")
        page.wait_for_timeout(1500)
        with suppress(Exception):
            page.get_by_text(re.compile(r"^Column mas")).first.hover(timeout=5000)
            sc.mark("mask")
            page.wait_for_timeout(2500)
        page.get_by_text("Row filter", exact=True).last.click()
        sc.mark("filter")
        page.wait_for_timeout(4500)


def pipeline_scene(ctx: BrowserContext, name: str) -> None:
    with Scene(ctx, name) as sc:
        sc.page.goto(url(f"/pipelines/{PIPELINE_ID}"))
        sc.page.get_by_text("Pipeline details").first.wait_for(timeout=60_000)
        settle(sc.page, 1000)
        _dismiss(sc.page)
        sc.mark("ready")
        sc.page.wait_for_timeout(6000)


def run_scene(ctx: BrowserContext, name: str, timeout_s: int = 1800) -> None:
    """Start the job and record its run page until it ends, noting each task change."""
    from mizan.warehouse import client

    w = client()
    run_id = w.jobs.run_now(JOB_ID).run_id
    print(f"  job run {run_id} started")
    with Scene(ctx, name) as sc:
        page = sc.page
        page.goto(url(f"/jobs/{JOB_ID}/runs/{run_id}"))
        settle(page, 500)
        _dismiss(page)
        sc.mark("ready")
        events: list[dict] = []
        seen: dict[str, str] = {}
        while True:
            run = w.jobs.get_run(run_id)
            t = sc.now()
            for task in run.tasks or []:
                state = _state(task.state)
                if seen.get(task.task_key) != state:
                    seen[task.task_key] = state
                    events.append({"t": t, "task": task.task_key, "state": state})
                    print(f"  {t:7.1f}s  {task.task_key:15} {state}")
            life = run.state.life_cycle_state.value if run.state.life_cycle_state else ""
            if life in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
                result = run.state.result_state.value if run.state.result_state else life
                events.append({"t": t, "task": "run", "state": result})
                break
            if t > timeout_s:
                raise SystemExit(f"run {run_id} still going after {timeout_s}s")
            page.wait_for_timeout(5000)
        sc.mark("done")
        page.wait_for_timeout(5000)  # let the page show the final state
        sc.meta.update(run_id=run_id, result=result, events=events)
    if result != "SUCCESS":
        raise SystemExit(f"run {run_id} ended {result}; send me the output above")


def _state(s) -> str:
    if s is None:
        return "PENDING"
    if s.result_state is not None:
        return s.result_state.value
    return s.life_cycle_state.value if s.life_cycle_state else "PENDING"


# ---- terminal steps ------------------------------------------------------------------------


def terminal(name: str, *args: str) -> str:
    """Run a mizan command as a terminal cast, and return its output."""
    cmd = [sys.executable, "demo/terminal.py", "cast", name, "--", "uv", "run", "--no-sync",
           "mizan", *args]  # fmt: skip
    out = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, encoding="utf-8")
    print(out.stdout.rstrip())
    if out.returncode:
        print(out.stderr)
        raise SystemExit(f"mizan {' '.join(args)} failed")
    data = json.loads((ROOT / "data/demo/casts" / f"{name}.json").read_text(encoding="utf-8"))
    if data["exit"]:
        raise SystemExit(f"mizan {' '.join(args)} exited {data['exit']}")
    return "\n".join(line for _, line in data["lines"])


def ship(name: str) -> None:
    """Bridge the new change to the Volume. Debezium needs a moment to publish it first."""
    for attempt in range(6):
        time.sleep(5)
        out = terminal(name, "bridge", "--once", "--max-wait", "5")
        m = re.search(r"shipped (\d+) change records", out)
        if m and int(m.group(1)) > 0:
            return
        print(f"  nothing shipped yet (try {attempt + 1}); waiting for Debezium")
    raise SystemExit("the bridge shipped nothing: is the Debezium connector running?")


def expect(statuses: dict[str, str]) -> None:
    from mizan.demo import status_sql, take
    from mizan.warehouse import client, default_warehouse, query

    w = client()
    rows = query(w, default_warehouse(w), status_sql(CATALOG))
    got = {r[1]: r[2] for r in rows}
    t = take()
    want = {t[k]: v for k, v in statuses.items()}
    print(f"  gold now: {rows}")
    if any(got.get(k) != v for k, v in want.items()):
        raise SystemExit(f"gold is not as expected: wanted {want}, got {got}")


# ---- the two modes -------------------------------------------------------------------------


def rehearse() -> None:
    RAW.mkdir(parents=True, exist_ok=True)
    with session(video_dir=RAW) as ctx:
        query_scene(ctx, "drills", "drills")
        catalog_scene(ctx, "catalog")


def live() -> None:
    RAW.mkdir(parents=True, exist_ok=True)
    print("1/4  a payment arrives for an invoice nobody has sent yet")
    terminal("demo-pay", "demo", "pay")
    ship("bridge-1")
    with session(video_dir=RAW) as ctx:
        print("2/4  the job runs: govern, ingest, reconcile, report")
        run_scene(ctx, "run-1")
        pipeline_scene(ctx, "pipeline")
        expect({"payment_id": "open"})
        query_scene(ctx, "status-open", "status")
    print("3/4  the invoice arrives")
    terminal("demo-invoice", "demo", "invoice")
    ship("bridge-2")
    with session(video_dir=RAW) as ctx:
        run_scene(ctx, "run-2")
        expect({"payment_id": "allocated", "invoice_id": "paid"})
        query_scene(ctx, "status-paid", "status")
        print("4/4  drills and governance")
        query_scene(ctx, "drills", "drills")
        catalog_scene(ctx, "catalog")
    print("done: every clip is in data/demo/clips")


if __name__ == "__main__":
    modes = {"rehearse": rehearse, "live": live}
    if sys.argv[1:] and sys.argv[1] in modes:
        modes[sys.argv[1]]()
    else:
        raise SystemExit("usage: record.py rehearse | live")
