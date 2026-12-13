#!/usr/bin/env python3
"""Checks for the changelog extractor and the backfill decision."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = Path(__file__).resolve().parent
CHANGELOG = ROOT / "documentation" / "docs" / "pages" / "docs" / "changelog.mdx"


def load(name: str, filename: str):
    path = SCRIPTS / filename
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


EXTRACT = load("extract_changelog", "extract-changelog.py")
BACKFILL = load("backfill_release_notes", "backfill-release-notes.py")


class ExtractTests(unittest.TestCase):
    def section(self, version: str, text: str | None = None) -> str:
        if text is None:
            text = EXTRACT.read_changelog(CHANGELOG)
        return EXTRACT.extract_section(text, version)

    def test_real_versions_drop_links_and_stop_at_next_heading(self):
        notes = self.section("1.2.0")
        self.assertTrue(notes.startswith("### Bug fixes\n"))
        self.assertIn("fixed size array", notes)
        self.assertIn("reorg_safe_distance", notes)
        self.assertNotIn("github branch", notes)
        self.assertNotIn("linux binary", notes)
        self.assertNotIn("Single-contract indexer codegen", notes)
        self.assertNotIn("StartDetails", notes)

        one_one = self.section("1.1.0")
        self.assertIn("StartDetails", one_one)
        self.assertNotIn("fixed size array", one_one)
        self.assertNotIn("github branch", one_one)

        one_zero = self.section("1.0.0")
        self.assertTrue(one_zero.startswith("1.0.0 is the first stable release of rindexer.\n"))
        self.assertIn("### Breaking changes", one_zero)
        self.assertNotIn("linux binary", one_zero)
        self.assertNotIn("Chain-wide", one_zero)

        beta = self.section("0.43.4")
        self.assertIn("rindexer_live_tip_empty_logs_total", beta)
        self.assertNotIn("Chain-wide", beta)
        self.assertNotIn("github branch", beta)

        missing = self.section("0.36.0")
        self.assertEqual(missing, "")
        self.assertEqual(self.section("9.9.9"), "")
        self.assertEqual(self.section("1.2"), "")

        # 0.17.3 is an h1 heading and 0.17.2 is an h2 heading. Stopping only
        # on `# ` would swallow every older release into 0.17.3.
        point = self.section("0.17.3")
        self.assertIn("Improve RPC Efficiency", point)
        self.assertNotIn("await register call", point)
        older = self.section("0.17.2")
        self.assertIn("await register call", older)
        self.assertNotIn("0.17.1-beta", older)
        self.assertNotIn("Release of rindexer", older)

    def test_exact_version_and_shared_headings(self):
        fixture = """\
# 1.2.1 - unreleased leak that must be ignored
- feat: do not use this

## Releases
-------------------------------------------------

# 1.2.10 - 1st January 2026

github branch - https://example.invalid/1.2.10
- linux binary - https://example.invalid/linux

### Bug fixes
-------------------------------------------------
- fix: ten

# 1.2.1 - 2nd January 2026

### Bug fixes
-------------------------------------------------
- fix: one

## 0.17.2-beta - 30th May 2025

github branch - https://example.invalid/0.17.2
- mac apple silicon binary - https://example.invalid/mac

### Bug fixes
-------------------------------------------------
- fix: h2 section
"""
        self.assertIn("fix: ten", self.section("1.2.10", fixture))
        self.assertNotIn("fix: one", self.section("1.2.10", fixture))
        self.assertIn("fix: one", self.section("1.2.1", fixture))
        self.assertNotIn("fix: ten", self.section("1.2.1", fixture))
        self.assertNotIn("do not use this", self.section("1.2.1", fixture))
        self.assertEqual(self.section("1.2.100", fixture), "")
        h2 = self.section("0.17.2", fixture)
        self.assertIn("fix: h2 section", h2)
        self.assertNotIn("github branch", h2)
        self.assertNotIn("binary", h2)

        shared = self.section("0.43.2")
        same = self.section("0.43.1")
        self.assertEqual(shared, same)
        self.assertIn("Atomic custom-table writes", shared)
        self.assertNotIn("Chain-wide", shared)
        paired = self.section("0.40.0")
        self.assertEqual(paired, self.section("0.39.0"))
        self.assertNotEqual(paired, "")

    def test_crlf_and_older_h2(self):
        raw = EXTRACT.read_changelog(CHANGELOG).replace("\n", "\r\n").encode("utf-8")
        with tempfile.NamedTemporaryFile(suffix=".mdx", delete=False) as handle:
            handle.write(raw)
            path = Path(handle.name)
        try:
            text = EXTRACT.read_changelog(path)
        finally:
            path.unlink()
        self.assertNotIn("\r", text)
        notes = EXTRACT.extract_section(text, "v0.10.0")
        self.assertIn("insert_bulk", notes)
        self.assertNotIn("github branch", notes)
        # Next release is 0.9.0; its heading text must not leak in.
        self.assertNotIn("0.9.0-beta", notes)
        oldest = EXTRACT.extract_section(text, "0.1.0-beta")
        self.assertIn("Release of rindexer", oldest)
        self.assertFalse(oldest.startswith("---"))
        self.assertNotIn("github branch", oldest)

    def test_cli_missing_version_exits_clean(self):
        script = SCRIPTS / "extract-changelog.py"
        result = subprocess.run(
            [sys.executable, str(script), "9.9.9", str(CHANGELOG)],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0)
        self.assertEqual(result.stdout, "")

    def test_release_body_keeps_install_snippet(self):
        text = EXTRACT.read_changelog(CHANGELOG)
        body = EXTRACT.render_release_body("1.2.0", EXTRACT.extract_section(text, "1.2.0"))
        self.assertTrue(body.startswith("Release v1.2.0\n\n## Installation\n```bash\n"))
        self.assertIn(
            "curl -L https://rindexer.xyz/install.sh | bash -s -- --version 1.2.0\n```\n\n## Changelog\n",
            body,
        )
        self.assertIn("fixed size array", body)
        self.assertNotIn("linux binary", body.split("## Changelog", 1)[1])
        empty = EXTRACT.render_release_body("0.36.0", "")
        self.assertNotIn("## Changelog", empty)
        self.assertIn("## Installation", empty)


class BackfillTests(unittest.TestCase):
    def test_decision_and_idempotency(self):
        install = EXTRACT.render_release_body("1.2.0", "").rstrip("\n")
        section = "### Bug fixes\n-------------------------------------------------\n- fix: example\n"
        self.assertEqual(BACKFILL.classify(install, section), "update")
        updated = BACKFILL.append_changelog(install, section)
        self.assertTrue(updated.startswith(install))
        self.assertIn("\n\n## Changelog\n\n### Bug fixes\n", updated)
        self.assertEqual(BACKFILL.classify(updated, section), "changelog")

        handwritten = install + "\n\ngithub branch - https://example.invalid\n\n### Bug fixes\n- fix: kept\n"
        self.assertEqual(BACKFILL.classify(handwritten, section), "notes")

        old = "# Install\n\n```bash\ncurl -L https://rindexer.xyz/install.sh | bash -s -- --version 0.1.0\n```\n\n# Changelog\n\n### Features\n- Release of rindexer\n"
        self.assertEqual(BACKFILL.classify(old, section), "changelog")
        self.assertEqual(BACKFILL.classify(install, ""), "missing")

        spaced = install.replace("# Specific version", "# Specific version  ")
        self.assertEqual(BACKFILL.classify(spaced, section), "update")


if __name__ == "__main__":
    unittest.main()
