"""Render the public job summary from OSV-Scanner's private JSON report."""

import json
import re
import sys
from collections import defaultdict
from pathlib import PurePosixPath


def cell(value):
    # Package metadata can contain Markdown, table delimiters or line breaks.
    return re.sub(r"[^a-zA-Z0-9 .:+_-]", lambda m: f"&#{ord(m[0])};", value)


def group_count(entries):
    # OSV can list the same group under several packages or in a different ID order.
    return len({tuple(sorted(g["ids"])) for p in entries for g in p.get("groups", [])})


def summary(report, arch):
    ecosystems = defaultdict(list)
    packages = defaultdict(list)
    for result in report["results"]:
        for entry in result["packages"]:
            package = entry["package"]
            ecosystem = package["ecosystem"]
            name = package["name"]
            if name == "unknown:unknown":
                # Quarkus generates several JARs without Maven coordinates.
                name = PurePosixPath(result["source"]["path"]).name
            ecosystems[ecosystem].append(entry)
            packages[ecosystem, name].append(entry)

    if not {"Maven", "Red Hat"}.issubset(ecosystems):
        raise ValueError("Expected both Maven and Red Hat packages in the JVM image")

    lines = [
        f"### OSV-Scanner (linux/{arch})",
        "",
        "| Ecosystem | Scan entries | Distinct advisory groups |",
        "| --- | ---: | ---: |",
    ]
    for ecosystem, entries in sorted(ecosystems.items()):
        lines.append(f"| {cell(ecosystem)} | {len(entries)} | {group_count(entries)} |")

    lines += [
        "",
        "An advisory can match several packages. Red Hat matches can include other products and releases.",
        "Findings are informational.",
        "",
    ]
    rows = []
    for (ecosystem, name), entries in packages.items():
        versions = sorted({p["package"]["version"] for p in entries})
        rows.append((group_count(entries), ecosystem, name, versions, len(entries)))
    rows.sort(key=lambda row: (-row[0], row[1], row[2]))

    for matched, label in [(True, "Packages with matches"), (False, "Packages without matches")]:
        section = [row for row in rows if bool(row[0]) == matched]
        if not section:
            continue
        lines += [
            "<details open>" if matched else "<details>",
            f"<summary>{label} ({len(section)})</summary>",
            "",
            "| Package | Ecosystem | Installed versions | Entries | Advisory groups |",
            "| --- | --- | --- | ---: | ---: |",
        ]
        for count, ecosystem, name, versions, entries in section:
            installed = ", ".join(map(cell, versions))
            lines.append(f"| {cell(name)} | {cell(ecosystem)} | {installed} | {entries} | {count} |")
        lines += ["", "</details>", ""]
    return "\n".join(lines)


if __name__ == "__main__":
    print(summary(json.load(sys.stdin), sys.argv[1]))
