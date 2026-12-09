"""Upload the demo video to GitHub's attachment storage, for a playable video in the README.

GitHub plays a video inline only from a user-attachments link, which it creates when a
file is dropped into a comment box. This script opens the repository's new-issue page,
attaches the file, reads the link GitHub writes into the box, and leaves without
submitting anything. The link is then written into README.md under the
<!-- github-video --> marker, where GitHub shows it as a player.

    uv run --no-sync python demo/attach.py docs/media/demo.mp4

A browser window opens. If you are not signed in to GitHub in it, sign in; the upload
starts by itself once you are. The login is kept in data/github-profile (git-ignored).
"""

from __future__ import annotations

import re
import sys
import time
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
PROFILE = ROOT / "data" / "github-profile"
REPO = "abdullahhhomer/Mizan"
ASSET = re.compile(r"https://github\.com/user-attachments/assets/[0-9a-f-]+")
README = ROOT / "README.md"
MARKER = "<!-- github-video -->"


def to_readme(link: str) -> None:
    """Put the link under the marker, replacing a link from an earlier upload."""
    text = README.read_text(encoding="utf-8")
    if MARKER not in text:
        raise SystemExit(f"{MARKER} is not in README.md; add the link by hand: {link}")
    old = re.compile(re.escape(MARKER) + r"(\n\n" + ASSET.pattern + r")?")
    README.write_text(old.sub(lambda _: f"{MARKER}\n\n{link}", text, count=1), encoding="utf-8")
    print("README.md updated")


def upload(file: Path, login_timeout_s: int = 600) -> str:
    PROFILE.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        ctx = p.chromium.launch_persistent_context(
            str(PROFILE), headless=False, viewport={"width": 1280, "height": 900}
        )
        page = ctx.pages[0] if ctx.pages else ctx.new_page()
        page.goto("https://github.com/login")
        deadline = time.monotonic() + login_timeout_s
        while not any(c["name"] == "logged_in" and c["value"] == "yes" for c in ctx.cookies()):
            if time.monotonic() > deadline:
                raise SystemExit("not signed in to GitHub in time")
            page.wait_for_timeout(2000)
        print("signed in; uploading", file.name, f"({file.stat().st_size / 1e6:.1f} MB)")
        page.goto(f"https://github.com/{REPO}/issues/new")
        box = page.locator("textarea").first
        box.wait_for(timeout=60_000)
        page.locator("input[type=file]").first.set_input_files(str(file))
        deadline = time.monotonic() + 300
        while not (m := ASSET.search(box.input_value())):
            if time.monotonic() > deadline:
                raise SystemExit(f"no attachment link after 5 minutes: {box.input_value()!r}")
            page.wait_for_timeout(1500)
        box.fill("")  # nothing is submitted; clear the draft so it is not kept
        ctx.close()
        print(m.group(0))
        return m.group(0)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: attach.py <file>")
    to_readme(upload(Path(sys.argv[1]).resolve()))
