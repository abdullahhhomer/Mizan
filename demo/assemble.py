"""Join the recorded clips into the demo video and a short GIF for the README.

    uv run --no-sync python demo/assemble.py

There is no voice-over. Instead every scene has a title band above it and a narration
strip below it that explains, in plain sentences, what is happening on screen. Job runs
are cut at their real task changes (recorded in run-N.json), so each task is explained
while it runs; each stretch is sped up only as far as its narration can still be read,
and the band says by how much.

Writes docs/media/demo.mp4 (for GitHub), docs/media/demo.webm (plays in editor previews,
which lack H.264) and docs/media/demo.gif.
"""

from __future__ import annotations

import html
import json
import os
import shutil
import subprocess
from dataclasses import dataclass, field
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
CLIPS = ROOT / "data" / "demo" / "clips"
WORK = ROOT / "data" / "demo" / "build"
MEDIA = ROOT / "docs" / "media"
FFMPEG = (
    os.environ.get("FFMPEG")
    or shutil.which("ffmpeg")
    or (
        "C:/Users/L O Q/AppData/Local/Microsoft/WinGet/Packages/"
        "Gyan.FFmpeg_Microsoft.Winget.Source_8wekyb3d8bbwe/ffmpeg-9.1-full_build/bin/ffmpeg.exe"
    )
)
W, CLIP_H, BAND, SUB = 1600, 900, 84, 112
H = BAND + CLIP_H + SUB
FPS = 30
READ_CPS = 19  # characters a viewer reads per second
SPEEDS = (1, 2, 3, 4, 5, 6, 8, 10, 12, 15, 16, 20, 24, 30, 32, 40, 48, 60, 64, 80, 96)
TASKS = ("govern", "ingest", "reconcile", "publish_report")
REPO = "github.com/abdullahhhomer/Mizan"


@dataclass
class Scene:
    clip: str
    step: str
    caption: str
    narration: list[str] | dict[str, list[str]] = field(default_factory=list)
    mark: str | None = "ready"  # where the clip starts being worth showing


RUN_1 = {
    "govern": [
        "The job starts on serverless compute. Its four tasks run in order, each only after "
        "the one before it has succeeded.",
        "govern: sets up who may see what (the merchant access table, the row filter and the "
        "payer-name mask) before any data moves.",
    ],
    "ingest": [
        "ingest: a Lakeflow pipeline reads the new change files from the volume and checks "
        "every record against its data contract.",
        "Valid records update the silver tables, newest version wins. Records that break the "
        "contract go to quarantine instead of loading as nulls.",
    ],
    "reconcile": [
        "reconcile: finds which merchants have new data and re-matches only those, so each "
        "run stays small.",
        "The matching kernel pairs payments with invoices and writes allocations, statuses "
        "and their history to the gold tables.",
    ],
    "publish_report": [
        "publish_report: refreshes the aging view of open items and saves a snapshot of the "
        "report figures, so they can be explained later.",
    ],
    "done": ["All four tasks succeeded. Next: the pipeline, and what gold now says."],
}

RUN_2 = {
    "govern": ["Same job, second run. govern checks the access rules again first."],
    "ingest": [
        "ingest: the pipeline picks up the one new change file, the invoice. Records it has "
        "already loaded are not read again.",
    ],
    "reconcile": [
        "reconcile: only merchant M001 has new data, so only M001 is re-matched.",
        "This time the payment's reference, INV-2026-925000, points to an invoice that exists.",
    ],
    "publish_report": [
        "publish_report: the payment drops out of the aging view of open items.",
    ],
    "done": ["Run finished. Now ask gold again."],
}

STORY: list[Scene | str] = [
    "title",
    Scene(
        "term-demo-pay",
        "1 · Source",
        "A payment arrives that names an invoice nobody has sent yet",
        [
            "A customer of merchant M001 pays SAR 1,150 by bank transfer. The payment is written "
            "to Postgres, the merchant's source database.",
            "The bank text says it is for invoice INV-2026-925000, but that invoice has not been "
            "issued yet. A naive matcher would drop the payment, or guess.",
        ],
        None,
    ),
    Scene(
        "term-bridge-1",
        "1 · Source",
        "Debezium captures the change; the bridge ships it to Databricks",
        [
            "Debezium reads the Postgres change log and publishes the new row to Redpanda, a "
            "Kafka-compatible stream.",
            "The bridge copies new change events into a Unity Catalog volume on Databricks: "
            "here, one change record.",
        ],
        None,
    ),
    Scene("run-1", "2 · Databricks job", "One job: govern, ingest, reconcile, report", RUN_1),
    Scene(
        "pipeline",
        "2 · Databricks job",
        "The ingest pipeline (Lakeflow)",
        [
            "The ingest pipeline's graph. Change events come in on the left, and each kind of "
            "record gets its own silver table on the right.",
            "The quarantine table holds records that failed a contract check, so they can be "
            "fixed and replayed rather than lost.",
        ],
    ),
    Scene(
        "status-open",
        "3 · Gold",
        "The payment stays open, nothing is force-matched",
        [
            "A query against the gold status table, for the demo payment and its invoice.",
            "The payment is kept open with the reason reference_not_found, and the invoice "
            "number it named is remembered. Nothing is guessed.",
        ],
    ),
    Scene(
        "term-demo-invoice",
        "4 · Source",
        "Three days later the invoice arrives",
        [
            "Three days later the merchant issues invoice INV-2026-925000 for SAR 1,150. It is "
            "written to Postgres, just like the payment was.",
        ],
        None,
    ),
    Scene(
        "term-bridge-2",
        "4 · Source",
        "Shipped to Databricks the same way",
        [
            "Debezium and the bridge carry it to the volume the same way: one change record.",
        ],
        None,
    ),
    Scene("run-2", "5 · Databricks job", "The job runs again", RUN_2),
    Scene(
        "status-paid",
        "6 · Gold",
        "Matched by its reference: the invoice is paid",
        [
            "The same query, after the second run.",
            "The payment is now allocated to the invoice by its reference, and the invoice is "
            "paid: SAR 1,150 settled, nothing left. The change is kept in gold's history.",
        ],
    ),
    Scene(
        "drills",
        "7 · Proof",
        "Failure drills, run on Databricks",
        [
            "Failure drills recreate what goes wrong in real systems: duplicate deliveries, "
            "updates out of order, a renamed column, a crash mid-run.",
            "Each drill runs against the real tables and checks that the results stay exactly "
            "right. All 49 checks across 6 drills pass.",
        ],
    ),
    Scene(
        "catalog",
        "8 · Governance",
        "Tenant isolation in Unity Catalog",
        [
            "The silver payments table in Unity Catalog. The payer_name column has a mask, so "
            "only allowed users see real names.",
            "A row filter, ops.can_see_merchant, runs on every query: each merchant sees only "
            "its own rows. An isolation check proved it, 22 of 22.",
        ],
    ),
    Scene(
        "term-evaluate",
        "9 · Proof",
        "Scored against known answers",
        [
            "The data generator knows the right answer for every payment, so the matching can "
            "be scored against it.",
            "Precision is 1.000: every allocation made is correct. Recall is 0.964: the rest are "
            "ambiguous or currency-mismatch cases, left for a person.",
        ],
        None,
    ),
    Scene(
        "term-pytest",
        "9 · Proof",
        "Unit and property tests",
        [
            "50 unit and property tests cover the matching rules, the data generator and the "
            "access policies.",
        ],
        None,
    ),
    "end",
]

CARDS = {
    "title": """<div class="k">Mizan</div>
<h1>Multi-tenant invoice reconciliation<br>on Databricks</h1>
<p>Payments matched to invoices, per merchant, from change data to gold tables</p>
<div class="chips"><span>precision 1.000</span><span>recall 0.964</span>
<span>49 / 49 drill checks</span><span>22 / 22 isolation checks</span></div>
<div class="hint">No voice-over: the strip at the bottom explains each step as it happens.</div>""",
    "end": f"""<div class="k">Mizan</div>
<h1>Postgres · Debezium · Redpanda<br>Lakeflow · Unity Catalog · Jobs</h1>
<p>Code, design notes and drill results</p>
<div class="chips"><span>{REPO}</span></div>""",
}

STYLE = """<style>
html,body{margin:0;width:%dpx;height:%dpx;background:#0b1220;color:#e5e7eb;
  font-family:'Segoe UI',system-ui,sans-serif;overflow:hidden}
.band{height:%dpx;display:flex;align-items:center;gap:18px;padding:0 34px;box-sizing:border-box;
  background:linear-gradient(90deg,#0b1220,#111a2e);border-bottom:1px solid #1f2a44}
.step{font-size:16px;font-weight:600;color:#93c5fd;background:#172554;border:1px solid #1e3a8a;
  padding:6px 12px;border-radius:999px;white-space:nowrap}
.cap{font-size:25px;font-weight:500;color:#f3f4f6;white-space:nowrap;overflow:hidden;
  text-overflow:ellipsis}
.speed{margin-left:auto;font-size:16px;font-weight:600;color:#fbbf24;border:1px solid #92400e;
  background:#291a05;padding:6px 12px;border-radius:999px;white-space:nowrap}
.sub{height:100%%;box-sizing:border-box;display:flex;align-items:center;gap:20px;
  padding:0 40px;background:#0b1220;border-top:1px solid #1f2a44}
.sub i{flex:none;width:5px;align-self:stretch;margin:22px 0;border-radius:3px;background:#3b82f6}
.sub span{font-size:25px;line-height:1.4;color:#f3f4f6}
.card{height:100%%;display:flex;flex-direction:column;justify-content:center;padding:0 140px}
.k{font-size:22px;letter-spacing:.3em;text-transform:uppercase;color:#60a5fa;font-weight:600}
h1{font-size:64px;line-height:1.15;margin:22px 0 18px;font-weight:650;color:#f9fafb}
p{font-size:28px;color:#9ca3af;margin:0 0 40px}
.chips{display:flex;gap:14px;flex-wrap:wrap}
.chips span{font-size:22px;padding:10px 18px;border-radius:10px;background:#0f2a1f;
  color:#6ee7b7;border:1px solid #065f46}
.hint{margin-top:56px;font-size:22px;color:#93c5fd}
</style>"""


@dataclass
class Part:
    """A stretch of one clip, shown at one speed, with the narration read over it."""

    start: float
    end: float
    cues: list[str]
    speed: float = 1
    pad: float = 0  # seconds the last frame is held so the narration can be read

    @property
    def shown(self) -> float:
        return (self.end - self.start) / self.speed + self.pad


def read_time(text: str) -> float:
    return max(2.8, 1.0 + len(text) / READ_CPS)


def _fit(part: Part, run: bool) -> Part:
    """Speed a run stretch up as far as its narration allows; hold the end if it is short."""
    need = sum(read_time(c) for c in part.cues) + 0.4
    length = part.end - part.start
    if run:
        part.speed = max((s for s in SPEEDS if length / s >= need), default=1)
    part.pad = max(0.0, need - length / part.speed)
    return part


def _parts(scene: Scene, marks: dict, events: list[dict], end: float) -> list[Part]:
    start = max(0.0, marks.get(scene.mark, 0.0) - 0.3) if scene.mark else 0.0
    if isinstance(scene.narration, list):
        return [_fit(Part(start, end, scene.narration), run=False)]
    # A job run: one stretch per task, from when it starts running to when the next does.
    starts = []
    for task in TASKS:
        t = next((e["t"] for e in events if e["task"] == task and e["state"] == "RUNNING"), None)
        if t is not None:
            starts.append((task, max(t, start)))
    starts[0] = (starts[0][0], start)  # the wait before the first task belongs to it
    bounds = [t for _, t in starts] + [marks["done"]]
    parts = [Part(bounds[i], bounds[i + 1], scene.narration[task]) for i, (task, _) in
             enumerate(starts)]  # fmt: skip
    parts.append(Part(marks["done"], end, scene.narration["done"]))
    return [_fit(p, run=True) for p in parts]


def _shot(page, body: str, height: int, out: Path) -> Path:
    page.set_viewport_size({"width": W, "height": height})
    page.set_content(f"<!doctype html><meta charset=utf-8>{STYLE % (W, height, BAND)}{body}")
    page.screenshot(path=str(out))
    return out


def _band(step: str, caption: str, speed: float) -> str:
    sp = f'<span class="speed">shown at {speed:g}×</span>' if speed > 1 else ""
    return (f'<div class="band"><span class="step">{html.escape(step)}</span>'
            f'<span class="cap">{html.escape(caption)}</span>{sp}</div>')  # fmt: skip


def _ff(*args: str) -> None:
    subprocess.run([FFMPEG, "-loglevel", "error", "-y", *args], check=True)


def _probe_seconds(path: Path) -> float:
    out = subprocess.run([FFMPEG, "-i", str(path)], capture_output=True, text=True).stderr
    h, m, s = out.split("Duration: ")[1].split(",")[0].split(":")
    return int(h) * 3600 + int(m) * 60 + float(s)


def _encode(inputs: list[str], vf: str, seconds: float, out: Path) -> None:
    _ff(*inputs, "-filter_complex", vf, "-map", "[out]", "-an", "-t", f"{seconds:.3f}",
        "-c:v", "libx264", "-preset", "slow", "-crf", "27", "-pix_fmt", "yuv420p",
        "-r", str(FPS), str(out))  # fmt: skip


def _render_part(page, clip: Path, scene: Scene, part: Part, tag: str, first: bool,
                 last: bool) -> Path:  # fmt: skip
    band = _shot(page, _band(scene.step, scene.caption, part.speed), BAND,
                 WORK / f"{tag}-band.png")  # fmt: skip
    subs = [_shot(page, f'<div class="sub"><i></i><span>{html.escape(c)}</span></div>', SUB,
                  WORK / f"{tag}-sub{k}.png") for k, c in enumerate(part.cues)]  # fmt: skip
    # Each cue gets a share of the stretch in proportion to how long it takes to read.
    weights = [read_time(c) for c in part.cues]
    times, t = [], 0.0
    for wgt in weights:
        span = part.shown * wgt / sum(weights)
        times.append((t, t + span))
        t += span
    chain = (f"[0:v]setpts=(PTS-STARTPTS)/{part.speed},fps={FPS},"
             f"tpad=stop_mode=clone:stop_duration={part.pad + 1:.2f},"
             f"pad={W}:{H}:0:{BAND}:color=0x0b1220[v0];[v0][1:v]overlay=0:0[v1]")  # fmt: skip
    for k, (a, b) in enumerate(times):
        chain += (f";[v{k + 1}][{k + 2}:v]overlay=0:{BAND + CLIP_H}:"
                  f"enable='between(t,{a:.3f},{b:.3f})'[v{k + 2}]")  # fmt: skip
    fades = []
    if first:
        fades.append("fade=in:0:9")
    if last:
        fades.append(f"fade=out:st={part.shown - 0.35:.2f}:d=0.35")
    chain += f";[v{len(times) + 1}]{','.join([*fades, 'format=yuv420p'])}[out]"
    inputs = ["-ss", f"{part.start:.2f}", "-t", f"{part.end - part.start:.2f}", "-i", str(clip),
              "-i", str(band)] + [x for s in subs for x in ("-i", str(s))]  # fmt: skip
    out = WORK / f"{tag}.mp4"
    _encode(inputs, chain, part.shown, out)
    return out


def build() -> Path:
    shutil.rmtree(WORK, ignore_errors=True)
    WORK.mkdir(parents=True)
    MEDIA.mkdir(parents=True, exist_ok=True)
    segments: list[Path] = []
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page()
        for i, scene in enumerate(STORY):
            if isinstance(scene, str):
                png = _shot(page, f'<div class="card">{CARDS[scene]}</div>', H,
                            WORK / f"{scene}.png")  # fmt: skip
                seg = WORK / f"{i:02d}-{scene}.mp4"
                hold = 6.0 if scene == "title" else 4.5
                _encode(["-loop", "1", "-i", str(png)],
                        f"[0:v]fps={FPS},fade=in:0:12,fade=out:st={hold - 0.4}:d=0.4,"
                        "format=yuv420p[out]", hold, seg)  # fmt: skip
                segments.append(seg)
                continue
            clip = CLIPS / f"{scene.clip}.webm"
            if not clip.exists():
                print(f"skipped {scene.clip}: not recorded yet")
                continue
            meta_file = CLIPS / f"{scene.clip}.json"
            meta = json.loads(meta_file.read_text()) if meta_file.exists() else {}
            marks = meta.get("marks", {})
            end = marks.get("end") or _probe_seconds(clip)
            parts = _parts(scene, marks, meta.get("events", []), end)
            for j, part in enumerate(parts):
                tag = f"{i:02d}{j}-{scene.clip}"
                segments.append(_render_part(page, clip, scene, part, tag, j == 0,
                                             j == len(parts) - 1))  # fmt: skip
            shown = sum(pt.shown for pt in parts)
            speeds = "/".join(f"{pt.speed:g}x" for pt in parts if pt.speed > 1)
            print(f"{scene.clip}: {end:.0f}s recorded -> {shown:.1f}s shown {speeds}")
        browser.close()
    listing = WORK / "parts.txt"
    listing.write_text("".join(f"file '{s.as_posix()}'\n" for s in segments))
    video = MEDIA / "demo.mp4"
    _ff("-f", "concat", "-safe", "0", "-i", str(listing), "-c", "copy",
        "-movflags", "+faststart", str(video))  # fmt: skip
    print(f"{video}: {_probe_seconds(video):.0f}s, {video.stat().st_size / 1e6:.1f} MB")
    webm = MEDIA / "demo.webm"
    _ff("-i", str(video), "-c:v", "libvpx-vp9", "-crf", "48", "-b:v", "0", "-row-mt", "1",
        "-deadline", "good", "-cpu-used", "2", "-an", str(webm))  # fmt: skip
    print(f"{webm}: {webm.stat().st_size / 1e6:.1f} MB")
    return video


def gif(clip_name: str, out_name: str, crop: str, speed: int = 20, width: int = 900) -> None:
    """A looping GIF of a job run, cropped to the run page's title, task graph and status.

    crop is ffmpeg's w:h:x:y in the recorded clip's pixels. The stretch goes through H.264
    first: it smooths the recording's VP9 noise, which GIF would otherwise store per frame.
    """
    clip = CLIPS / f"{clip_name}.webm"
    marks = json.loads((CLIPS / f"{clip_name}.json").read_text())["marks"]
    start, length = marks["ready"], marks["end"] - marks["ready"]
    smooth = WORK / f"{clip_name}-gif.mp4"
    _ff("-ss", f"{start:.2f}", "-t", f"{length:.2f}", "-i", str(clip), "-vf",
        f"setpts=PTS/{speed},crop={crop},fps={FPS}", "-an", "-c:v", "libx264", "-crf", "27",
        "-pix_fmt", "yuv420p", str(smooth))  # fmt: skip
    out = MEDIA / out_name
    palette = WORK / "palette.png"
    vf = f"fps=10,scale={width}:-1:flags=lanczos"
    _ff("-i", str(smooth), "-vf", f"{vf},palettegen=stats_mode=diff", str(palette))
    _ff("-i", str(smooth), "-i", str(palette), "-lavfi",
        f"{vf}[x];[x][1:v]paletteuse=dither=bayer:bayer_scale=4", str(out))  # fmt: skip
    print(f"{out}: {out.stat().st_size / 1e6:.1f} MB")


if __name__ == "__main__":
    build()
    gif("run-1", "demo.gif", crop="1390:540:205:60")
