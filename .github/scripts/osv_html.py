"""Make the pinned OSV-Scanner HTML report work without a server or network."""

import json
import re
import sys
from html import escape
from pathlib import Path


def advisory(record):
    identifier = escape(record["id"])
    related = record.get("aliases", []) + record.get("upstream", [])
    return f"""<template id="advisory-{identifier}">
<meta charset="utf-8">
<style>
body {{ color: #eee; background: #292929; font: 16px/1.6 system-ui; max-width: 80ch; margin: 1rem auto; }}
p {{ white-space: pre-wrap; overflow-wrap: anywhere; }}
</style>
<h1>{identifier}</h1>
<h2>{escape(record.get("summary", ""))}</h2>
<p>{escape(record.get("details", ""))}</p>
<p>{escape(", ".join(related))}</p>
<p>Updated {escape(record["modified"][:10])}</p>
</template>"""


def standalone(page, report):
    # OSV loads its fonts, icons and logo from the web.
    page = page.replace("<head>", '<head>\n  <meta charset="utf-8">', 1)
    page = re.sub(r"<link [^>]*>", "", page)
    page = re.sub(r'<img [^>]*class="logo"[^>]*>', "<strong>OSV-Scanner</strong>", page)
    page = page.replace("background-image: url(https://osv.dev/static/img/external-link.svg);", 'content: "↗";')
    page = page.replace(".material-icons {", ".material-icons { display: inline-block; font-style: normal;")
    for name, symbol in [("keyboard_arrow_down", "▼"), ("play_arrow", "▶"), ("search", "⌕")]:
        page = page.replace(f'<i class="material-icons">{name}</i>', f'<i class="material-icons">{symbol}</i>')
    page = page.replace('closeIcon.textContent = "close";', 'closeIcon.textContent = "×";')

    # Keep OSV's search, filters and tabs. Populate each tab from the local scan.
    records = {
        item["id"]: item
        for result in report["results"]
        for package in result["packages"]
        for item in package.get("vulnerabilities", [])
    }
    ids = set(re.findall(r'data-vuln-id="([^"]+)"', page))
    if ids - records.keys():
        raise ValueError("OSV HTML and JSON refer to different advisories")
    if "iframe.src = osvURL;" not in page or "</body>" not in page:
        raise ValueError("Unexpected OSV HTML template")
    page = page.replace(
        "iframe.src = osvURL;",
        'iframe.setAttribute("sandbox", "");\n'
        '  iframe.srcdoc = document.getElementById("advisory-" + inputString).innerHTML;',
    )
    panels = "\n".join(advisory(records[key]) for key in sorted(ids))
    return page.replace("</body>", panels + "\n</body>")


if __name__ == "__main__":
    print(standalone(Path(sys.argv[1]).read_text(encoding="utf-8"), json.load(sys.stdin)))
