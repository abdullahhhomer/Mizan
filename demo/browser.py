"""A recorded Chromium session on the Databricks workspace, for the demo video.

The login is kept in a persistent profile under data/ (git-ignored), so you log in once:

    uv run --no-sync python demo/browser.py login

Every page has the signed-in user's email replaced before anything is captured, and kept
replaced as the page changes. Playwright records the page only, never the address bar.
"""

from __future__ import annotations

import json
import sys
from contextlib import contextmanager, suppress
from pathlib import Path

from playwright.sync_api import BrowserContext, Page, sync_playwright

ROOT = Path(__file__).resolve().parents[1]
PROFILE = ROOT / "data" / "browser-profile"
HOST = "https://dbc-8988fec9-5084.cloud.databricks.com"
ORG = "7474657146961189"
SIZE = {"width": 1600, "height": 900}
# Longest first, so the email is replaced whole before the bare username.
PRIVATE = [("abdullahhhomer@gmail.com", "demo@example.com"), ("abdullahhhomer", "demo")]

MASK_JS = r"""
((pairs) => {
  const fix = (v) => pairs.reduce((acc, [w, s]) => acc.split(w).join(s), v);
  const dirty = (v) => v && pairs.some(([w]) => v.includes(w));
  const scrub = (root) => {
    if (!root) return;
    if (root.nodeType === 3) {
      if (dirty(root.nodeValue)) root.nodeValue = fix(root.nodeValue);
      return;
    }
    const walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT);
    for (let n = walker.nextNode(); n; n = walker.nextNode())
      if (dirty(n.nodeValue)) n.nodeValue = fix(n.nodeValue);
    if (root.querySelectorAll) root.querySelectorAll('[title],[aria-label],input').forEach(el => {
      for (const a of ['title', 'aria-label', 'value']) {
        const v = el.getAttribute(a);
        if (dirty(v)) el.setAttribute(a, fix(v));
      }
    });
  };
  const start = () => {
    scrub(document.body);
    new MutationObserver(ms => ms.forEach(m => {
      m.addedNodes.forEach(scrub);
      if (m.type === 'characterData') scrub(m.target);
    })).observe(document.body, {childList: true, subtree: true, characterData: true});
  };
  document.body ? start() : document.addEventListener('DOMContentLoaded', start);
})
"""


def url(path: str) -> str:
    sep = "&" if "?" in path else "?"
    return f"{HOST}{path}{sep}o={ORG}"


@contextmanager
def session(video_dir: Path | None = None, headless: bool = True):
    with sync_playwright() as p:
        ctx: BrowserContext = p.chromium.launch_persistent_context(
            str(PROFILE),
            headless=headless,
            viewport=SIZE,
            device_scale_factor=1,
            record_video_dir=str(video_dir) if video_dir else None,
            record_video_size=SIZE if video_dir else None,
        )
        ctx.add_init_script(f"({MASK_JS})({json.dumps(PRIVATE)})")
        try:
            yield ctx
        finally:
            ctx.close()


def settle(page: Page, ms: int = 2500) -> None:
    """Wait for the single-page app to finish drawing."""
    with suppress(Exception):  # Databricks keeps some connections open
        page.wait_for_load_state("networkidle", timeout=20_000)
    page.wait_for_timeout(ms)


def login() -> None:
    PROFILE.mkdir(parents=True, exist_ok=True)
    with session(headless=False) as ctx:
        page = ctx.pages[0] if ctx.pages else ctx.new_page()
        page.goto(url("/"))
        print("Log in to Databricks in the window that opened, then close the window.")
        page.wait_for_event("close", timeout=0)


def shoot(paths: list[str], out: Path) -> None:
    """Screenshots of workspace pages, for rehearsing what the video will show."""
    out.mkdir(parents=True, exist_ok=True)
    with session() as ctx:
        page = ctx.new_page()
        for i, path in enumerate(paths):
            page.goto(url(path))
            settle(page)
            target = out / f"{i:02d}.png"
            page.screenshot(path=str(target))
            print(target)


if __name__ == "__main__":
    if sys.argv[1:] == ["login"]:
        login()
    elif sys.argv[1:2] == ["shoot"]:
        shoot(sys.argv[3:], Path(sys.argv[2]))
    else:
        raise SystemExit("usage: browser.py login | shoot <out-dir> <path>...")
