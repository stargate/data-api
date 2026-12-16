import unittest

from osv_html import standalone


PAGE = """<html><head>
<link rel="stylesheet" href="https://example.com/icons.css">
</head><body>
<img src="https://example.com/logo.png" class="logo" />
<i class="material-icons">play_arrow</i>
<script>iframe.src = osvURL;</script>
</body></html>"""


class HtmlTest(unittest.TestCase):
    def test_keeps_a_clean_report_usable_offline(self):
        page = standalone(PAGE, {"results": []})
        self.assertNotIn("https://", page)
        self.assertNotIn("play_arrow", page)
        self.assertIn("▶", page)
        self.assertNotIn("<template", page)

    def test_embeds_one_escaped_panel_per_advisory(self):
        record = {
            "id": "A",
            "summary": "A & B",
            "details": "</template><script>unexpected()</script>",
            "modified": "2026-12-16T00:00:00Z",
            "upstream": ["CVE-2026-1234"],
        }
        report = {"results": [{"packages": [{"vulnerabilities": [record]}]}]}
        rows = '<tr data-vuln-id="A"></tr>' * 2
        page = standalone(PAGE.replace("<body>", "<body>" + rows), report)
        self.assertEqual(page.count('<template id="advisory-A">'), 1)
        self.assertIn("A &amp; B", page)
        self.assertIn("CVE-2026-1234", page)
        self.assertNotIn("<script>unexpected()", page)
        self.assertIn("&lt;script&gt;", page)
        self.assertIn("iframe.srcdoc", page)
        self.assertNotIn("iframe.src =", page)

    def test_rejects_an_advisory_missing_from_json(self):
        page = PAGE.replace("<body>", '<body><tr data-vuln-id="missing"></tr>')
        with self.assertRaisesRegex(ValueError, "different advisories"):
            standalone(page, {"results": []})

    def test_rejects_a_changed_scanner_template(self):
        with self.assertRaisesRegex(ValueError, "Unexpected OSV HTML"):
            standalone("<html><body></body></html>", {"results": []})
