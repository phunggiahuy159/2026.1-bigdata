"""Ảnh chụp dashboard Streamlit cho report (dash-feed, dash-campaign, dash-domain).

Cần Streamlit đang chạy ở BASE (mặc định http://127.0.0.1:8599) đọc MongoDB,
và Playwright với Chromium:
    pip install playwright && playwright install chromium-headless-shell
    python dashboard.py [BASE]
Trình duyệt chỉ được tải từ BASE; mọi request khác bị chặn, nên không domain nghi vấn nào được mở.
"""

import sys
from pathlib import Path

from PIL import Image
from playwright.sync_api import sync_playwright

OUT = Path(__file__).resolve().parent.parent / "latex" / "figures"
BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8599"
# tên ảnh, đường dẫn, rộng x cao (px CSS), chiều cao cắt (px ảnh, scale 3), domain chọn trên trang
SHOTS = [
    ("dash-feed", "/", 1100, 560, None, None),
    ("dash-campaign", "/campaign", 800, 700, 1650, None),
    ("dash-domain", "/domain", 800, 700, 1650, "freefrebaku"),
]
HIDE = (
    '[data-testid="stSidebar"],[data-testid="stSidebarCollapsedControl"],[data-testid="stHeader"],'
    '[data-testid="stToolbar"],[data-testid="stDecoration"],[data-testid="stStatusWidget"],'
    '[data-testid="stHeaderActionElements"]{display:none !important}'
    '[data-testid="stMainBlockContainer"]{padding:1.2rem 1.5rem 0.5rem 1.5rem !important}'
)


def only_base(route):
    url = route.request.url
    local = url.startswith((BASE, BASE.replace("http", "ws", 1), "data:", "blob:"))
    route.continue_() if local else route.abort()


with sync_playwright() as p:
    browser = p.chromium.launch()
    for name, path, width, height, crop, pick in SHOTS:
        ctx = browser.new_context(
            viewport={"width": width, "height": height}, device_scale_factor=3
        )
        ctx.route("**/*", only_base)
        page = ctx.new_page()
        page.goto(BASE + path)
        page.wait_for_selector('[data-testid="stMainBlockContainer"]', timeout=60000)
        page.wait_for_timeout(5000)
        if pick:
            page.click('[data-testid="stSelectbox"]')
            page.keyboard.type(pick)
            page.wait_for_timeout(800)
            page.keyboard.press("Enter")
            page.wait_for_timeout(5000)
            page.evaluate("document.activeElement && document.activeElement.blur()")
            page.mouse.move(width - 10, height - 10)
        page.add_style_tag(content=HIDE)
        page.wait_for_timeout(2000)
        target = OUT / f"{name}.png"
        page.screenshot(path=str(target))
        if crop:
            im = Image.open(target).convert("RGB")
            im.crop((0, 0, im.width, crop)).save(target, optimize=True)
        print("saved", target.name)
        ctx.close()
    browser.close()
