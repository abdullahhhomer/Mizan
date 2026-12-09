"""Terminal clips for the demo: record a real command's output, then replay it on video.

    uv run --no-sync python demo/terminal.py cast pytest -- uv run --no-sync pytest -q
    uv run --no-sync python demo/terminal.py render pytest

`cast` runs the command and saves every output line with the second it appeared.
`render` replays that in a terminal window and records it. Pauses longer than
MAX_GAP seconds are shortened, and the clip says so in its title bar.
"""

from __future__ import annotations

import html
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
CASTS = ROOT / "data" / "demo" / "casts"
CLIPS = ROOT / "data" / "demo" / "clips"
SIZE = {"width": 1600, "height": 900}
MAX_GAP = 1.2
TYPE_MS = 28
ANSI = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
PRIVATE = [("abdullahhhomer@gmail.com", "demo@example.com"), ("abdullahhhomer", "demo")]


def _clean(text: str) -> str:
    text = ANSI.sub("", text).rstrip()
    for word, stand_in in PRIVATE:
        text = text.replace(word, stand_in)
    return text


def cast(name: str, command: list[str]) -> None:
    CASTS.mkdir(parents=True, exist_ok=True)
    env = {**os.environ, "PYTHONUNBUFFERED": "1", "NO_COLOR": "1", "PYTHONIOENCODING": "utf-8"}
    start = time.monotonic()
    proc = subprocess.Popen(
        command, cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, encoding="utf-8", errors="replace",
    )  # fmt: skip
    lines = []
    for line in proc.stdout:
        lines.append([round(time.monotonic() - start, 2), _clean(line)])
        print(line, end="")
    proc.wait()
    shown = " ".join(c for c in command if c != "--no-sync")
    data = {"command": shown, "lines": lines, "seconds": round(time.monotonic() - start, 1),
            "exit": proc.returncode}  # fmt: skip
    (CASTS / f"{name}.json").write_text(json.dumps(data, indent=1), encoding="utf-8")
    print(f"\ncast saved: {name} ({data['seconds']}s, exit {proc.returncode})")


def _colour(text: str) -> str:
    t = html.escape(text)
    t = re.sub(r"\bPASS\b", '<b class="ok">PASS</b>', t)
    t = re.sub(r"\bFAIL\b", '<b class="bad">FAIL</b>', t)
    t = re.sub(
        r"(\d+/\d+ checks passed|\d+ passed|precision 1\.0+\s+recall [\d.]+)",
        r'<b class="ok">\1</b>',
        t,
    )
    return t


PAGE = """<!doctype html><html><head><meta charset="utf-8"><style>
html,body{margin:0;height:100%;background:#0b1220;font-family:'Cascadia Mono',Consolas,monospace}
.win{position:absolute;inset:36px 48px;background:#111827;border-radius:12px;
     box-shadow:0 20px 60px rgba(0,0,0,.5);display:flex;flex-direction:column;overflow:hidden}
.bar{height:38px;background:#1f2937;display:flex;align-items:center;padding:0 16px;gap:8px;
     color:#9ca3af;font:14px 'Segoe UI',sans-serif}
.dot{width:12px;height:12px;border-radius:50%}
.title{margin-left:14px}
.note{margin-left:auto;color:#fbbf24}
pre{flex:1;margin:0;padding:22px 26px;color:#e5e7eb;font-size:21px;line-height:1.45;
    white-space:pre-wrap;overflow:hidden}
.p{color:#60a5fa}.cmd{color:#f9fafb}.ok{color:#34d399}.bad{color:#f87171}
.cur{display:inline-block;width:11px;height:22px;background:#e5e7eb;vertical-align:-3px;
     animation:b 1s steps(1) infinite}@keyframes b{50%{opacity:0}}
</style></head><body><div class="win"><div class="bar">
<span class="dot" style="background:#f87171"></span>
<span class="dot" style="background:#fbbf24"></span>
<span class="dot" style="background:#34d399"></span><span class="title">__TITLE__</span>
<span class="note">__NOTE__</span></div><pre id="t"></pre></div>
<script>
const data = __DATA__, out = document.getElementById('t');
const TYPE = __TYPE__, GAP = __GAP__, MINLINE = __MINLINE__, PAUSE = 2500, HOLD = __HOLD__;
const sleep = ms => new Promise(r => setTimeout(r, ms));
(async () => {
  await sleep(700);
  const line = document.createElement('div');
  line.innerHTML = '<span class="p">PS D:\\\\mizan&gt;</span> '
    + '<span class="cmd"></span><span class="cur"></span>';
  out.appendChild(line);
  const cmd = line.querySelector('.cmd');
  for (const ch of data.command) { cmd.textContent += ch; await sleep(TYPE); }
  await sleep(400); line.querySelector('.cur').remove();
  let last = 0;
  for (const [t, text, pause] of data.lines) {
    await sleep(Math.max(Math.min(t - last, GAP) * 1000, MINLINE)); last = t;
    const d = document.createElement('div'); d.innerHTML = text || '&nbsp;'; out.appendChild(d);
    out.scrollTop = out.scrollHeight;
    if (pause) await sleep(PAUSE);
  }
  await sleep(HOLD); document.title = 'done';
})();
</script></body></html>"""


def render(name: str, hold_ms: int = 3500, min_line_ms: int = 0, pause_on: str = "") -> Path:
    """Replay a cast. min_line_ms paces output that arrived all at once; lines matching
    the regular expression pause_on stay on screen for an extra 2.5 seconds."""
    data = json.loads((CASTS / f"{name}.json").read_text(encoding="utf-8"))
    gaps = [b[0] - a[0] for a, b in zip(data["lines"], data["lines"][1:], strict=False)]
    note = f"{data['seconds']:.0f}s run, pauses shortened" if any(g > MAX_GAP for g in gaps) else ""
    pause = re.compile(pause_on) if pause_on else None
    lines = [[t, _colour(x), bool(pause and pause.search(x))] for t, x in data["lines"]]
    page_html = (
        PAGE.replace("__TITLE__", html.escape(data["command"]))
        .replace("__NOTE__", note)
        .replace("__TYPE__", str(TYPE_MS))
        .replace("__GAP__", str(MAX_GAP))
        .replace("__MINLINE__", str(min_line_ms))
        .replace("__HOLD__", str(hold_ms))
        .replace("__DATA__", json.dumps({**data, "lines": lines}))  # last: data is free text
    )
    CLIPS.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch()
        ctx = browser.new_context(viewport=SIZE, record_video_dir=str(CLIPS),
                                  record_video_size=SIZE)  # fmt: skip
        page = ctx.new_page()
        page.set_content(page_html)
        page.wait_for_function("document.title === 'done'", timeout=600_000)
        video = page.video
        ctx.close()
        browser.close()
        target = CLIPS / f"term-{name}.webm"
        target.unlink(missing_ok=True)
        Path(video.path()).rename(target)
    print(target)
    return target


if __name__ == "__main__":
    if len(sys.argv) >= 4 and sys.argv[1] == "cast" and sys.argv[3] == "--":
        cast(sys.argv[2], sys.argv[4:])
    elif len(sys.argv) >= 3 and sys.argv[1] == "render":
        opts = dict(a.split("=", 1) for a in sys.argv[3:])
        render(sys.argv[2], min_line_ms=int(opts.get("pace", 0)), pause_on=opts.get("pause", ""))
    else:
        raise SystemExit("usage: terminal.py cast <name> -- <command...> | render <name>")
