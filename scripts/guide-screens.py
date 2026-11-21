# /// script
# dependencies = ["playwright>=1.48"]
# ///
"""Screenshots for a scenario guide, in light and dark (docs/guides/img).

    uv run scripts/guide-screens.py energy-storage device=EMS0000030 stopped=EMS0000043

Signs in to the local Hopwake (http://localhost:8090) as the test user of the
local sign-in provider (deploy/compose.yaml), then shoots the fleet, the
device pages named, and the mapping page. Set CHROME to a Chromium binary if
Playwright's own is not installed (playwright install chromium).

For a Hopwake whose sign-in is a real provider (Google, Entra ID), sign in
yourself in a browser started with --remote-debugging-port and pass it:

    HOPWAKE_URL=https://hopwake.example.org HOPWAKE_CDP=http://127.0.0.1:9333 \
      uv run scripts/guide-screens.py azure device=dev-00001

The signed-in person's name is hidden from the screenshots.
"""
import os
import sys
from urllib.parse import quote
from pathlib import Path

from playwright.sync_api import sync_playwright

BASE = os.environ.get("HOPWAKE_URL", "http://localhost:8090")
USER, PASSWORD = "owner@hopwake.test", "hopwake-owner"  # local test user only
scenario = sys.argv[1]
named = dict(a.split("=", 1) for a in sys.argv[2:])
out = Path("docs/guides/img")
out.mkdir(parents=True, exist_ok=True)

pages = [("fleet", "#/")]
for name, device in named.items():
    pages.append((name, f"#/device/{quote(device, safe='')}"))
pages.append(("mappings", "#/mappings"))


def sign_in(page):
    page.goto(BASE + "/")
    if "/auth/" in page.url or page.locator("text=Sign in").count():
        page.get_by_role("link", name="Sign in").first.click() if page.get_by_role("link", name="Sign in").count() else page.goto(BASE + "/auth/login")
    page.wait_for_load_state("networkidle")
    if page.locator("#login").count():
        page.fill("#login", USER)
        page.fill("#password", PASSWORD)
        page.click("#submit-login")
    page.wait_for_url(BASE + "/**", timeout=20000)
    if "/p/" not in page.url:
        page.goto(BASE + "/p/" + scenario + "/")


def shoot(page, scheme):
    # The page's own memory of recent devices and theme must not leak in.
    page.evaluate("() => { try { localStorage.removeItem('hopwake-recent'); localStorage.removeItem('hopwake-theme'); } catch (e) {} }")
    base = page.url.split("#")[0]
    for name, frag in pages:
        page.goto(base + frag)
        page.wait_for_load_state("networkidle")
        page.wait_for_timeout(2500)
        if CDP:  # a real person's e-mail address never goes into a picture
            page.add_style_tag(content="#me { visibility: hidden !important; }")
        path = out / f"{scenario}-{name}-{scheme}.png"
        page.screenshot(path=str(path))
        print(path)


CDP = os.environ.get("HOPWAKE_CDP")
if CDP:
    with sync_playwright() as p:
        ctx = p.chromium.connect_over_cdp(CDP).contexts[0]
        for scheme in ("light", "dark"):
            page = ctx.new_page()
            cdp = ctx.new_cdp_session(page)
            cdp.send("Emulation.setDeviceMetricsOverride", {"width": 1440, "height": 900, "deviceScaleFactor": 1, "mobile": False})
            page.emulate_media(color_scheme=scheme)
            page.goto(BASE + "/p/" + scenario + "/")
            page.wait_for_load_state("networkidle")
            if "/auth/" in page.url or page.locator("#me").count() == 0:
                sys.exit("not signed in: sign in to " + BASE + " in that browser first")
            shoot(page, scheme)
            page.close()
    sys.exit(0)

with sync_playwright() as p:
    chrome = os.environ.get("CHROME")
    if not chrome:  # a Chromium Playwright downloaded earlier, if the current one is not installed
        found = sorted(Path.home().glob("Library/Caches/ms-playwright/chromium-*/chrome-mac*/*.app/Contents/MacOS/*")) + \
            sorted(Path.home().glob(".cache/ms-playwright/chromium-*/chrome-linux*/chrome"))
        chrome = str(found[-1]) if found else None
    browser = p.chromium.launch(executable_path=chrome)
    for scheme in ("light", "dark"):
        ctx = browser.new_context(viewport={"width": 1440, "height": 900}, color_scheme=scheme, device_scale_factor=1)
        page = ctx.new_page()
        sign_in(page)
        shoot(page, scheme)
        ctx.close()
    browser.close()
