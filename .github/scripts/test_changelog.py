"""Tests for changelog.py: python3 -m unittest discover -s .github/scripts -p 'test_*.py'"""

import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import changelog

SCRIPT = Path(__file__).with_name("changelog.py")
REPO = Path(__file__).resolve().parents[2]

CHANGELOG = """\
# Changelog

Intro.

## [Unreleased]

### Changed

- Existing change.

### Added

- Existing addition.

## [0.1.0] - 2026-12-06

### Fixed

- Old fix.
"""


class ChangelogTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root)
        (self.root / "changelog.d").mkdir()
        (self.root / "changelog.d" / "README.md").write_text("# Not a fragment\n")

    def fragment(self, name, text):
        (self.root / "changelog.d" / name).write_text(text)

    def run_script(self, *args):
        return subprocess.run(
            [sys.executable, str(SCRIPT), *args, "--root", str(self.root)],
            capture_output=True,
            text=True,
            check=False,
        )

    def test_well_formed_fragments_pass(self):
        self.fragment("a-fix.md", "### Fixed\n\n- A fix\n  over two lines.\n")
        self.fragment("b-two.md", "### Security\n\n- One.\n- Two.\n")
        self.assertEqual(changelog.check(self.root), [])
        self.assertEqual(self.run_script("check").returncode, 0)

    def test_malformed_fragments_are_reported(self):
        cases = {
            "Upper.md": "### Fixed\n\n- x\n",
            "no-heading.md": "- x\n",
            "bad-section.md": "### Improved\n\n- x\n",
            "no-blank.md": "### Fixed\n- x\n",
            "no-bullet.md": "### Fixed\n\nText.\n",
            "two-sections.md": "### Fixed\n\n- x\n\n### Added\n\n- y\n",
            "empty.md": "",
            "notes.txt": "### Fixed\n\n- x\n",
        }
        for name, text in cases.items():
            self.fragment(name, text)
        errors = changelog.check(self.root)
        self.assertEqual(len(errors), len(cases), errors)
        result = self.run_script("check")
        self.assertEqual(result.returncode, 1)
        self.assertIn("changelog.d/bad-section.md: unknown section 'Improved'", result.stderr)

    def test_a_subdirectory_is_not_a_fragment(self):
        (self.root / "changelog.d" / "fixed").mkdir()
        self.assertEqual(len(changelog.check(self.root)), 1)

    def test_assemble_merges_in_keep_a_changelog_order_and_deletes_fragments(self):
        (self.root / "CHANGELOG.md").write_text(CHANGELOG)
        self.fragment("b-fix.md", "### Fixed\n\n- New fix\n  over two lines.\n")
        self.fragment("a-fix.md", "### Fixed\n\n- First fix.\n")
        self.fragment("added.md", "### Added\n\n- New addition.\n")
        self.fragment("removed.md", "### Removed\n\n- A removal.\n- Another.\n")
        result = self.run_script("assemble")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            (self.root / "CHANGELOG.md").read_text(),
            """\
# Changelog

Intro.

## [Unreleased]

### Added

- Existing addition.
- New addition.

### Changed

- Existing change.

### Removed

- A removal.
- Another.

### Fixed

- First fix.
- New fix
  over two lines.

## [0.1.0] - 2026-12-06

### Fixed

- Old fix.
""",
        )
        self.assertEqual([p.name for p in (self.root / "changelog.d").iterdir()], ["README.md"])

    def test_assemble_into_an_empty_unreleased_section(self):
        (self.root / "CHANGELOG.md").write_text("# Changelog\n\n## [Unreleased]\n")
        self.fragment("x.md", "### Changed\n\n- A change.\n")
        self.assertEqual(changelog.assemble(self.root), 1)
        self.assertEqual(
            (self.root / "CHANGELOG.md").read_text(),
            "# Changelog\n\n## [Unreleased]\n\n### Changed\n\n- A change.\n",
        )

    def test_assemble_without_fragments_leaves_the_changelog_alone(self):
        (self.root / "CHANGELOG.md").write_text(CHANGELOG + "\n\n")
        self.assertEqual(changelog.assemble(self.root), 0)
        self.assertEqual((self.root / "CHANGELOG.md").read_text(), CHANGELOG + "\n\n")

    def test_assemble_refuses_a_malformed_fragment_and_changes_nothing(self):
        (self.root / "CHANGELOG.md").write_text(CHANGELOG)
        self.fragment("good.md", "### Fixed\n\n- x\n")
        self.fragment("bad.md", "### Nope\n\n- x\n")
        result = self.run_script("assemble")
        self.assertEqual(result.returncode, 1)
        self.assertEqual((self.root / "CHANGELOG.md").read_text(), CHANGELOG)
        self.assertTrue((self.root / "changelog.d" / "good.md").exists())

    def test_assemble_needs_an_unreleased_section(self):
        (self.root / "CHANGELOG.md").write_text("# Changelog\n\n## [0.1.0]\n")
        self.fragment("x.md", "### Fixed\n\n- x\n")
        self.assertEqual(self.run_script("assemble").returncode, 1)
        self.assertTrue((self.root / "changelog.d" / "x.md").exists())

    def test_the_repository_changelog_keeps_its_released_sections(self):
        shutil.copy(REPO / "CHANGELOG.md", self.root / "CHANGELOG.md")
        before = (self.root / "CHANGELOG.md").read_text()
        if before.count("\n## [") < 2:
            self.skipTest("nothing released yet")
        newest = before.index("\n## [", before.index("## [Unreleased]"))
        released = before[newest:]
        self.fragment("x.md", "### Security\n\n- A security fix.\n")
        self.assertEqual(changelog.assemble(self.root), 1)
        after = (self.root / "CHANGELOG.md").read_text()
        self.assertTrue(after.endswith(released))
        unreleased = after[after.index("## [Unreleased]") : after.index(released)]
        self.assertTrue(unreleased.rstrip().endswith("### Security\n\n- A security fix."))


if __name__ == "__main__":
    unittest.main()
