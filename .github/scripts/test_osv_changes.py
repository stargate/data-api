import unittest

from osv_changes import changes


def report(*matches):
    packages = [
        {"package": {"ecosystem": ecosystem, "name": "clean"}}
        for ecosystem in ("Maven", "Red Hat")
    ]
    for name, version, ids, score in matches:
        packages.append({
            "package": {"ecosystem": "Maven", "name": name, "version": version},
            "groups": [{"ids": ids, "max_severity": score}],
        })
    return {"results": [{"packages": packages}]}


class ChangesTest(unittest.TestCase):
    def test_shows_only_changed_findings(self):
        common = ("stable", "1", ["UNCHANGED"], "9.1")
        base = report(common, ("old", "1", ["A"], "8.0"), ("lib", "1", ["B"], "6.7"))
        proposed = report(common, ("<new>", "2", ["A"], "8.0"), ("lib", "2", ["B"], "7.0"))
        page = changes(base, proposed, "amd64", "abc123")
        for label in ("New", "Resolved", "Severity changed"):
            self.assertIn(f"<h2>{label} (1)</h2>", page)
        self.assertIn("&lt;new&gt;", page)
        self.assertIn("<td>—</td><td>8.0</td>", page)
        self.assertIn("<td>8.0</td><td>—</td>", page)
        self.assertIn("<td>6.7</td><td>7.0</td>", page)
        self.assertNotIn("UNCHANGED", page)
        self.assertNotIn("stable", page)

    def test_ignores_repeat_matches_id_order_and_version_only_changes(self):
        base = report(("lib", "1", ["B", "A"], "9.0"), ("lib", "2", ["A", "B"], "5"))
        proposed = report(("lib", "3", ["A", "B"], "9"))
        page = changes(base, proposed, "arm64", "abc123")
        self.assertIn("No findings were added or resolved", page)
        self.assertIn("linux/arm64", page)
        self.assertIn("abc123", page)
        self.assertNotIn("<table>", page)

    def test_distinguishes_unscored_from_a_zero_score_and_a_missing_finding(self):
        base = report(("lib", "1", ["A"], ""), ("lib", "1", ["B"], None))
        page = changes(base, report(("lib", "1", ["A"], 0)), "amd64", "abc123")
        self.assertIn("<td>Unscored</td><td>0.0</td>", page)
        self.assertIn("<td>Unscored</td><td>—</td>", page)

    def test_incomplete_scans_cannot_make_every_finding_look_new_or_resolved(self):
        for base, proposed in [({"results": []}, report()), (report(), {"results": []})]:
            with self.assertRaises(ValueError):
                changes(base, proposed, "arm64", "abc123")
