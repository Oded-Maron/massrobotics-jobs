#!/usr/bin/env python3
"""
Measure where each sponsor logo actually sits inside its image file, so the
page can crop away empty margins and show every logo at a similar size.

Prints a LOGO_CROPS dict to paste into scrape_jobs.py. Run it after adding or
changing a company in SPONSORS or ASSOCIATES:

    python measure_logos.py

Each entry is (left, top, right, bottom, image_aspect): the visible logo's
edges as fractions of the image's width/height, and the image's own
width/height ratio. "Visible" means any pixel that is not near-white when the
logo is drawn on a white background.
"""

import base64

from playwright.sync_api import sync_playwright

from scrape_jobs import ASSOCIATES, LOGO_FILTERS, SPONSORS

# Draw a PNG into a canvas and return the bounding box of non-white pixels.
SCAN = """async (src) => {
  const img = new Image(); img.src = src; await img.decode();
  const c = document.createElement('canvas'); c.width = img.width; c.height = img.height;
  const g = c.getContext('2d'); g.drawImage(img, 0, 0);
  const a = g.getImageData(0, 0, c.width, c.height).data;
  let x0 = c.width, y0 = c.height, x1 = -1, y1 = -1;
  for (let y = 0; y < c.height; y++) for (let x = 0; x < c.width; x++) {
    const k = (y * c.width + x) * 4;
    if (Math.min(a[k], a[k + 1], a[k + 2]) < 235) {
      if (x < x0) x0 = x; if (x > x1) x1 = x; if (y < y0) y0 = y; if (y > y1) y1 = y;
    }
  }
  return [c.width, c.height, x0, y0, x1 + 1, y1 + 1];
}"""


def main():
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(user_agent="Mozilla/5.0 (Macintosh) Chrome/131")
        scan = browser.new_page()
        print("LOGO_CROPS = {")
        for name, _url, logo in SPONSORS + ASSOCIATES:
            # Render on white at a fixed width (works for SVG too), screenshot it
            filt = f"filter:{LOGO_FILTERS[name]};" if name in LOGO_FILTERS else ""
            page.set_content('<body style="margin:0;background:#fff">'
                             f'<img id="i" src="{logo}" style="width:800px;display:block;{filt}">')
            page.wait_for_function("document.getElementById('i').complete && "
                                   "document.getElementById('i').naturalWidth > 0",
                                   timeout=30000)
            png = page.locator("#i").screenshot()
            w, h, x0, y0, x1, y1 = scan.evaluate(
                SCAN, "data:image/png;base64," + base64.b64encode(png).decode())
            print(f"    {name!r}: ({x0 / w:.4f}, {y0 / h:.4f}, {x1 / w:.4f}, "
                  f"{y1 / h:.4f}, {w / h:.4f}),")
        print("}")
        browser.close()


if __name__ == "__main__":
    main()
