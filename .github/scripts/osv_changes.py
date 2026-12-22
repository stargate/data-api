"""Render only changes in OSV findings between the PR base and the proposed merge."""

import json
import sys
from html import escape

from osv_summary import group_packages, group_scores


def findings(report):
    # An upgrade can leave the same advisory in place. Compare by package and advisory group.
    _, packages = group_packages(report)
    return {
        (ecosystem, name, ids): score
        for (ecosystem, name), entries in packages.items()
        for ids, score in group_scores(entries).items()
    }


def severity(scores, key):
    if key not in scores:
        return "—"
    score = scores[key]
    return "Unscored" if score is None else f"{score:.1f}"


def changes(base, proposed, arch, base_sha):
    before, after = findings(base), findings(proposed)
    sections = {
        "New": after.keys() - before.keys(),
        "Resolved": before.keys() - after.keys(),
        "Severity changed": {key for key in before.keys() & after.keys() if before[key] != after[key]},
    }
    lines = [f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<title>OSV changes for linux/{escape(arch)}</title>
<style>
:root {{ color-scheme: light dark; }}
body {{ font: 15px/1.5 system-ui; margin: 2rem; }}
h1 {{ font-size: 1.4rem; }} h2 {{ font-size: 1.1rem; margin-top: 2rem; }}
table {{ width: 100%; border-collapse: collapse; }}
th, td {{ border-bottom: 1px solid #8886; padding: .6rem; text-align: left; overflow-wrap: anywhere; }}
</style></head><body>
<h1>OSV changes for linux/{escape(arch)}</h1>
<p>Compared with <code>main</code> at <code>{escape(base_sha[:12])}</code>.</p>"""]
    if not any(sections.values()):
        lines.append("<p>No findings were added or resolved, and no severity scores changed.</p>")
    for label, keys in sections.items():
        if not keys:
            continue
        lines.extend([
            f"<h2>{label} ({len(keys)})</h2>",
            "<table><thead><tr><th>Ecosystem</th><th>Package</th><th>Advisory group</th>"
            "<th>Main CVSS</th><th>PR CVSS</th></tr></thead><tbody>",
        ])
        for key in sorted(keys):
            ecosystem, name, ids = key
            cells = (ecosystem, name, ", ".join(ids), severity(before, key), severity(after, key))
            lines.append("<tr>" + "".join(f"<td>{escape(value)}</td>" for value in cells) + "</tr>")
        lines.append("</tbody></table>")
    lines.append("</body></html>")
    return "\n".join(lines)


if __name__ == "__main__":
    with open(sys.argv[1]) as base, open(sys.argv[2]) as proposed:
        print(changes(json.load(base), json.load(proposed), sys.argv[3], sys.argv[4]))
