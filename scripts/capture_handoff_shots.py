"""Capture consistent 1280x800 UI screenshots into docs/images/."""

from __future__ import annotations

import argparse
from pathlib import Path
from playwright.sync_api import sync_playwright

CHROME_CANDIDATES = [
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
    r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
]


def find_browser_exe() -> str:
    for path in CHROME_CANDIDATES:
        if Path(path).is_file():
            return path
    raise FileNotFoundError("No installed Chrome/Edge executable found")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--prefix", required=True, choices=("before", "after", "v2"))
    parser.add_argument("--url", default="http://127.0.0.1:8765")
    parser.add_argument("--out-dir", default="docs/images")
    args = parser.parse_args()

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    exe = find_browser_exe()

    with sync_playwright() as p:
        browser = p.chromium.launch(executable_path=exe, headless=True)
        context = browser.new_context(viewport={"width": 1280, "height": 800}, device_scale_factor=1)
        page = context.new_page()
        page.goto(args.url, wait_until="networkidle")
        page.wait_for_timeout(1200)

        # 1. Normal meeting screen
        main_path = out_dir / f"{args.prefix}_main.png"
        page.screenshot(path=str(main_path))
        print(f"Saved {main_path}")

        # 2. Expanded hand-raise screen (+ side preview panel for v2)
        handup_btn = page.locator("[data-testid='handup-toggle'], .handup-toggle").first
        if handup_btn.count() > 0:
            handup_btn.scroll_into_view_if_needed()
            page.wait_for_timeout(200)
            handup_btn.click()
            page.wait_for_timeout(350)
            first_art = page.locator("[data-testid='artifact-card']").first
            if args.prefix in ("after", "v2") and first_art.count() > 0:
                first_art.evaluate("el => el.scrollIntoView({ block: 'start' })")
                page.wait_for_timeout(250)
            if args.prefix == "v2":
                open_aux = page.locator("[data-testid='codex-handup-row'] [data-testid='open-in-aux-btn']").first
                if open_aux.count() > 0:
                    open_aux.click()
                    page.wait_for_timeout(400)
        handup_path = out_dir / f"{args.prefix}_handup.png"
        page.screenshot(path=str(handup_path))
        print(f"Saved {handup_path}")

        # 3. Board opened screen
        if args.prefix in ("after", "v2"):
            if handup_btn.count() > 0:
                handup_btn.click()
                page.wait_for_timeout(200)
            page.evaluate("const t = document.getElementById('timeline'); if (t) t.scrollTop = t.scrollHeight;")
            page.wait_for_timeout(200)
            board_tab = page.locator("[data-testid='aux-tab-board']").first
            drawer = page.locator("[data-testid='board-drawer']").first
            if drawer.get_attribute("aria-hidden") == "true":
                page.locator("[data-testid='toggle-board-btn']").first.click()
                page.wait_for_timeout(400)
            elif board_tab.count() > 0:
                board_tab.click()
                page.wait_for_timeout(300)
        else:
            if handup_btn.count() > 0:
                handup_btn.click()
                page.wait_for_timeout(200)
            page.evaluate("const t = document.getElementById('timeline'); if (t) t.scrollTop = t.scrollHeight;")
            page.wait_for_timeout(300)

        board_path = out_dir / f"{args.prefix}_board.png"
        page.screenshot(path=str(board_path))
        print(f"Saved {board_path}")

        browser.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
