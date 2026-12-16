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
        text = summary({"results": [{"packages": packages}]}, "amd64")
        self.assertIn("| Red Hat | 4 | 2 |", text)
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
        text = summary({"results": results}, "arm64")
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
        text = summary({"results": [{"packages": packages}]}, "arm64")
        for unsafe in ("GHSA-private", "a|b", "\n::warning::", "<tag>"):
            self.assertNotIn(unsafe, text)

    def test_rejects_incomplete_inventories(self):
        for ecosystem in ("Maven", "Red Hat"):
            with self.subTest(ecosystem=ecosystem), self.assertRaises(ValueError):
                summary({"results": [{"packages": [entry(ecosystem, "lib", "1")]}]}, "amd64")
