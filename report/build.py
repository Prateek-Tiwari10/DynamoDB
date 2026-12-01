#!/usr/bin/env python3
"""Build the final report PDF from title.html and body.html with headless Chrome.

Steps: render the body, find the page of every heading with pdftotext, write those
page numbers into the table of contents, render again, then join the title page
and the body with pdfunite. Needs google-chrome, pdftotext and pdfunite.
"""
from __future__ import annotations

import html
import re
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
OUT = HERE / "Dynamo_KV_Store_Final_Report.pdf"
CHROME = "google-chrome"

HEADING = re.compile(
    r'<h([23]) id="([^"]+)"[^>]*>(?:<span class="num">([^<]*)</span>)?(.*?)</h\1>', re.S
)
LIGATURES = {"ﬀ": "ff", "ﬁ": "fi", "ﬂ": "fl", "ﬃ": "ffi", "ﬄ": "ffl"}


def render(src: Path, pdf: Path) -> None:
    """Print one HTML file to PDF with headless Chrome."""
    subprocess.run(
        [CHROME, "--headless=new", "--disable-gpu", "--no-pdf-header-footer",
         "--allow-file-access-from-files", "--virtual-time-budget=5000",
         f"--print-to-pdf={pdf}", src.as_uri()],
        check=True, capture_output=True,
    )


def headings(text: str) -> list[tuple[int, str, str, str]]:
    """Return (level, id, number, title) for every numbered or listed heading."""
    found = []
    for level, hid, num, title in HEADING.findall(text):
        clean = html.unescape(re.sub(r"<[^>]+>", "", title)).replace("\xa0", " ").strip()
        found.append((int(level), hid, (num or "").strip(), clean))
    return found


def toc(heads: list[tuple[int, str, str, str]], pages: dict[str, int]) -> str:
    """HTML rows of the table of contents."""
    rows = []
    for level, hid, num, title in heads:
        kind = "sec" if level == 2 else "sub"
        rows.append(
            f'<div class="row {kind}"><span class="n">{html.escape(num)}</span>'
            f'<span class="t">{html.escape(title)}</span><span class="dots"></span>'
            f'<span class="pg">{pages.get(hid, 0)}</span></div>'
        )
    return "\n".join(rows)


def normalise(line: str) -> str:
    for lig, plain in LIGATURES.items():
        line = line.replace(lig, plain)
    return " ".join(line.split())


def heading_pages(pdf: Path, heads: list[tuple[int, str, str, str]]) -> dict[str, int]:
    """Page number (1-based) of every heading, searched in document order after the contents page."""
    text = subprocess.run(["pdftotext", "-layout", str(pdf), "-"],
                          check=True, capture_output=True, text=True).stdout
    page_lines = [[normalise(l) for l in page.splitlines()] for page in text.split("\f")]
    start = next(i for i, lines in enumerate(page_lines) if "Contents" in lines) + 1
    pages, page = {}, start
    for _, hid, num, title in heads:
        want = normalise(f"{num} {title}" if num else title)
        while page < len(page_lines) and want not in page_lines[page]:
            page += 1
        if page == len(page_lines):
            sys.exit(f"heading not found in the PDF: {want!r}")
        pages[hid] = page + 1
    return pages


def main() -> None:
    source = (HERE / "body.html").read_text(encoding="utf-8")
    heads = headings(source)
    work = HERE / "_build_body.html"
    body_pdf, title_pdf = HERE / "_body.pdf", HERE / "_title.pdf"
    pages: dict[str, int] = {}
    try:
        for _ in range(4):
            work.write_text(source.replace("<!-- TOC -->", toc(heads, pages)), encoding="utf-8")
            render(work, body_pdf)
            new_pages = heading_pages(body_pdf, heads)
            if new_pages == pages:
                break
            pages = new_pages
        else:
            sys.exit("contents page numbers did not settle")
        render(HERE / "title.html", title_pdf)
        subprocess.run(["pdfunite", str(title_pdf), str(body_pdf), str(OUT)], check=True)
    finally:
        for tmp in (work, body_pdf, title_pdf):
            tmp.unlink(missing_ok=True)
    print(f"wrote {OUT}")
    for _, hid, num, title in heads:
        print(f"  p{pages[hid]:>3}  {num:<4} {title}")


if __name__ == "__main__":
    main()
