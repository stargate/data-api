"""Render the public job summary from OSV-Scanner's private JSON report."""

import json
import re
import sys
from collections import defaultdict
from pathlib import PurePosixPath


def cell(value):
    # Package metadata can contain Markdown, table delimiters or line breaks.
    return re.sub(r"[^a-zA-Z0-9 .:+_-]", lambda m: f"&#{ord(m[0])};", value)


def group_scores(entries):
    # OSV can list the same group under several packages or in a different ID order.
    scores = {}
    for entry in entries:
        for group in entry.get("groups", []):
            ids = tuple(sorted(group["ids"]))
            score = group.get("max_severity")
            if score in (None, ""):
                scores.setdefault(ids, None)
            else:
                scores[ids] = max(scores.get(ids) or 0, float(score))
    return scores


def group_counts(entries):
    scores = group_scores(entries)
    critical = sum(score >= 9.0 for score in scores.values() if score is not None)
    high = sum(7.0 <= score < 9.0 for score in scores.values() if score is not None)
    return len(scores), critical, high


def group_packages(report):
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
    return ecosystems, packages


def summary(report, arch):
    ecosystems, packages = group_packages(report)
    lines = [
        f"### OSV-Scanner (linux/{arch})",
        "",
        "| Ecosystem | Scan entries | Distinct advisory groups | Critical | High |",
        "| --- | ---: | ---: | ---: | ---: |",
    ]
    failed = False
    for ecosystem, entries in sorted(ecosystems.items()):
        count, critical, high = group_counts(entries)
        if critical or high:
            failed = True
        lines.append(f"| {cell(ecosystem)} | {len(entries)} | {count} | {critical} | {high} |")

    lines += [
        "",
        "**Failed on Critical or High findings (CVSS 7.0 or higher).**"
        if failed
        else "No Critical or High findings.",
        "",
        "An advisory can match several packages. Red Hat matches can include other products and releases.",
        "",
    ]
    rows = []
    for (ecosystem, name), entries in packages.items():
        versions = sorted({p["package"]["version"] for p in entries})
        installed = ", ".join(map(cell, versions))
        count, critical, high = group_counts(entries)
        row = (
            f"| {cell(name)} | {cell(ecosystem)} | {installed} | {len(entries)} |"
            f" {count} | {critical} | {high} |"
        )
        rows.append((count, ecosystem, name, row))
    rows.sort(key=lambda row: (-row[0], row[1], row[2]))

    for matched, label in [(True, "Packages with matches"), (False, "Packages without matches")]:
        section = [row for count, _, _, row in rows if bool(count) == matched]
        if not section:
            continue
        lines += [
            "<details open>" if matched else "<details>",
            f"<summary>{label} ({len(section)})</summary>",
            "",
            "| Package | Ecosystem | Installed versions | Entries | Advisory groups | Critical | High |",
            "| --- | --- | --- | ---: | ---: | ---: | ---: |",
            *section,
            "",
            "</details>",
            "",
        ]
    return "\n".join(lines), failed


if __name__ == "__main__":
    text, failed = summary(json.load(sys.stdin), sys.argv[1])
    print(text)
    sys.exit(int(failed))
