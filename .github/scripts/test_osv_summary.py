import unittest

from osv_summary import summary


def entry(ecosystem, name, version, *groups):
    return {
        "package": {"ecosystem": ecosystem, "name": name, "version": version},
        "groups": [{"ids": ids} for ids in groups],
    }


class SummaryTest(unittest.TestCase):
    def test_counts_distinct_groups_per_package_and_per_ecosystem(self):
        packages = [
            entry("Maven", "lib", "1"),
            entry("Red Hat", "lib", "2", ["A", "B"]),
            entry("Red Hat", "lib", "1", ["B", "A"], ["C"]),
            entry("Red Hat", "lib", "1", ["C"]),
            entry("Red Hat", "other", "3", ["C"]),
        ]
        text, failed = summary({"results": [{"packages": packages}]}, "amd64")
        self.assertFalse(failed)
        self.assertIn("| Red Hat | 4 | 2 | 0 | 0 |", text)
        self.assertEqual(text.count("| lib | Red Hat |"), 1)
        self.assertIn("| lib | Red Hat | 1, 2 | 3 | 2 |", text)
        self.assertIn("| other | Red Hat | 3 | 1 | 1 |", text)
        self.assertIn("| lib | Maven | 1 | 1 | 0 |", text)
        self.assertLess(text.index("| other |"), text.index("| lib | Maven |"))

    def test_missing_coordinates_use_jar_names_without_paths(self):
        jar = {"ecosystem": "Maven", "name": "unknown:unknown", "version": "unknown"}
        results = [
            {"source": {"path": f"/private/{name}.jar"}, "packages": [{"package": jar}]}
            for name in ("one", "two")
        ]
        results.append({"packages": [entry("Red Hat", "rpm", "1")]})
        text, failed = summary({"results": results}, "arm64")
        self.assertFalse(failed)
        self.assertIn("Packages without matches (3)", text)
        self.assertIn("one.jar", text)
        self.assertIn("two.jar", text)
        self.assertNotIn("/private", text)
        self.assertNotIn("Packages with matches", text)

    def test_does_not_print_advisories_or_interpret_package_markup(self):
        packages = [
            entry("Maven", "a|b\n::warning::", "<tag>", ["GHSA-private"]),
            entry("Red Hat", "rpm", "1"),
        ]
        text, _ = summary({"results": [{"packages": packages}]}, "arm64")
        for unsafe in ("GHSA-private", "a|b", "\n::warning::", "<tag>"):
            self.assertNotIn(unsafe, text)

    def test_only_high_and_critical_scores_fail_the_scan(self):
        for score, critical, high in [
            ("", 0, 0),
            ("3.9", 0, 0),
            ("6.9", 0, 0),
            ("7.0", 0, 1),
            ("8.9", 0, 1),
            ("9.0", 1, 0),
            ("10.0", 1, 0),
        ]:
            with self.subTest(score=score):
                lib = entry("Maven", "lib", "1", ["GHSA-private"])
                lib["groups"][0]["max_severity"] = score
                packages = [lib, entry("Red Hat", "rpm", "1")]
                text, failed = summary({"results": [{"packages": packages}]}, "amd64")
                self.assertEqual(failed, bool(critical or high))
                self.assertIn(f"| Maven | 1 | 1 | {critical} | {high} |", text)
                self.assertIn(f"| lib | Maven | 1 | 1 | 1 | {critical} | {high} |", text)
                self.assertNotIn("GHSA-private", text)

    def test_counts_a_repeated_group_once_at_its_highest_score(self):
        first = entry("Red Hat", "lib", "1", ["A", "B"], ["C"])
        first["groups"][0]["max_severity"] = "9.1"
        first["groups"][1]["max_severity"] = "7.0"
        second = entry("Red Hat", "other", "2", ["B", "A"])
        second["groups"][0]["max_severity"] = "7.5"
        packages = [entry("Maven", "lib", "1"), first, second]
        text, failed = summary({"results": [{"packages": packages}]}, "arm64")
        self.assertTrue(failed)
        self.assertIn("| Red Hat | 2 | 2 | 1 | 1 |", text)
        self.assertIn("| lib | Red Hat | 1 | 1 | 2 | 1 | 1 |", text)
        self.assertIn("| other | Red Hat | 2 | 1 | 1 | 0 | 1 |", text)

    def test_rejects_incomplete_inventories(self):
        for ecosystem in ("Maven", "Red Hat"):
            with self.subTest(ecosystem=ecosystem), self.assertRaises(ValueError):
                summary({"results": [{"packages": [entry(ecosystem, "lib", "1")]}]}, "amd64")
