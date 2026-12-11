"""Changelog fragments.

Each change adds one file to `changelog.d/`, `<short-slug>.md`, instead of editing the
`[Unreleased]` section of CHANGELOG.md. A fragment is a section heading, a blank line and
the entry's bullets:

    ### Fixed

    - `varve consume` no longer ...

The heading is one of Keep a Changelog's sections: Added, Changed, Deprecated, Removed,
Fixed or Security.

    changelog.py check      fails if a fragment is malformed
    changelog.py assemble   moves every fragment into CHANGELOG.md's [Unreleased] section,
                            in Keep a Changelog order, and deletes the fragments (when
                            preparing a release, before the section is renamed)

Within a section, entries already in [Unreleased] come first, then the fragments in order
of file name. `--root DIR` works on another checkout (the tests use it).
"""

import argparse
import re
import sys
from pathlib import Path

SECTIONS = ["Added", "Changed", "Deprecated", "Removed", "Fixed", "Security"]
FRAGMENTS_DIR = "changelog.d"
README = "README.md"
NAME = re.compile(r"[a-z0-9][a-z0-9-]*\.md")
HEADING = re.compile(r"### (.+)")
UNRELEASED = "## [Unreleased]"


class FragmentError(Exception):
    pass


def fragment_paths(root: Path) -> list[Path]:
    """Every file in changelog.d except its README, sorted by name."""
    directory = root / FRAGMENTS_DIR
    if not directory.is_dir():
        return []
    return sorted(p for p in directory.iterdir() if p.name != README)


def parse_fragment(path: Path) -> tuple[str, str]:
    """Returns the fragment's section and its bullets; raises FragmentError if malformed."""
    if path.is_dir() or not NAME.fullmatch(path.name):
        raise FragmentError(
            f"{FRAGMENTS_DIR}/{path.name}: fragments are files named <short-slug>.md "
            "(lowercase letters, digits and hyphens)"
        )
    name = f"{FRAGMENTS_DIR}/{path.name}"
    lines = path.read_text(encoding="utf-8").splitlines()
    heading = HEADING.fullmatch(lines[0]) if lines else None
    if heading is None:
        raise FragmentError(f"{name}: the first line must be '### <section>'")
    section = heading[1].strip()
    if section not in SECTIONS:
        raise FragmentError(
            f"{name}: unknown section {section!r}; use one of {', '.join(SECTIONS)}"
        )
    if len(lines) < 3 or lines[1] != "":
        raise FragmentError(f"{name}: a blank line, then the entry, must follow the heading")
    body = "\n".join(lines[2:]).strip("\n")
    if not body.startswith("- "):
        raise FragmentError(f"{name}: the entry must be a '- ' bullet")
    if any(line.startswith("#") for line in lines[2:]):
        raise FragmentError(f"{name}: one section per fragment; no other headings")
    return section, body


def check(root: Path) -> list[str]:
    errors = []
    for path in fragment_paths(root):
        try:
            parse_fragment(path)
        except FragmentError as e:
            errors.append(str(e))
    return errors


def unreleased_bounds(lines: list[str]) -> tuple[int, int]:
    """The line range of the [Unreleased] section, its heading excluded."""
    try:
        start = lines.index(UNRELEASED) + 1
    except ValueError:
        raise FragmentError(f"CHANGELOG.md has no '{UNRELEASED}' line") from None
    end = next((i for i in range(start, len(lines)) if lines[i].startswith("## ")), len(lines))
    return start, end


def assemble(root: Path) -> int:
    """Moves the fragments into CHANGELOG.md; returns how many were moved."""
    paths = fragment_paths(root)
    fragments = [parse_fragment(p) for p in paths]
    if not fragments:
        return 0
    changelog = root / "CHANGELOG.md"
    lines = changelog.read_text(encoding="utf-8").splitlines()
    start, end = unreleased_bounds(lines)

    intro: list[str] = []
    sections: dict[str, list[str]] = {}
    current = None
    for line in lines[start:end]:
        heading = HEADING.fullmatch(line)
        if heading:
            current = heading[1].strip()
            sections.setdefault(current, [])
        elif current is None:
            intro.append(line)
        else:
            sections[current].append(line)
    for section, body in fragments:
        entries = sections.setdefault(section, [])
        while entries and not entries[-1].strip():
            entries.pop()
        entries.append(body)

    order = SECTIONS + [s for s in sections if s not in SECTIONS]
    out = [""]
    intro_text = "\n".join(intro).strip("\n")
    if intro_text:
        out += [*intro_text.splitlines(), ""]
    for section in order:
        text = "\n".join(sections.get(section, [])).strip("\n")
        if text:
            out += [f"### {section}", "", *text.splitlines(), ""]
    new = lines[:start] + out + lines[end:]
    while new and not new[-1].strip():
        new.pop()
    changelog.write_text("\n".join(new) + "\n", encoding="utf-8")
    for path in paths:
        path.unlink()
    return len(paths)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("command", choices=["check", "assemble"])
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[2])
    args = parser.parse_args()
    if args.command == "check":
        errors = check(args.root)
        for e in errors:
            print(f"error: {e}", file=sys.stderr)
        if errors:
            return 1
        print(f"{len(fragment_paths(args.root))} changelog fragment(s), all well-formed")
        return 0
    try:
        moved = assemble(args.root)
    except FragmentError as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    print(f"moved {moved} fragment(s) into CHANGELOG.md [Unreleased]")
    return 0


if __name__ == "__main__":
    sys.exit(main())
