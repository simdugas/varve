#!/usr/bin/env python3
"""Fails on escape hatches left in the sources (AGENTS.md, "Comments").

Flags, in every tracked .rs and .py file, a comment containing TODO, FIXME, HACK, XXX,
"workaround" or "for now", in any case; and, in .rs files, an `#[ignore]` attribute with no reason.

Rust doc comments (`///`, `//!`, `/** */`, `/*! */`), Python docstrings, and string and
char literals are not scanned.

Usage: check-escape-hatches.py [FILE...]   (default: `git ls-files '*.rs' '*.py'`)
"""

import io
import re
import subprocess
import sys
import tokenize

BANNED = re.compile(r"\b(TODO|FIXME|HACK|XXX)\b|workaround|for now", re.IGNORECASE)
IGNORE_ATTR = re.compile(r"#\s*\[\s*ignore\s*\]")


def is_ident(c):
    return c.isalnum() or c == "_"


def scan(src):
    """Returns (comments, code): each non-doc comment as (offset, text), and `src` with
    every comment and literal blanked out (newlines kept, so offsets still match)."""
    comments = []
    code = list(src)

    def blank(a, b):
        for k in range(a, b):
            if code[k] != "\n":
                code[k] = " "

    i, n = 0, len(src)
    while i < n:
        c = src[i]
        start = i
        if src.startswith("//", i):
            end = src.find("\n", i)
            i = n if end == -1 else end
            text = src[start:i]
            if not (
                text.startswith("//!") or (text.startswith("///") and not text.startswith("////"))
            ):
                comments.append((start, text))
        elif src.startswith("/*", i):
            depth, i = 1, i + 2
            while i < n and depth:
                if src.startswith("/*", i):
                    depth, i = depth + 1, i + 2
                elif src.startswith("*/", i):
                    depth, i = depth - 1, i + 2
                else:
                    i += 1
            text = src[start:i]
            if not (
                text.startswith("/*!")
                or (text.startswith("/**") and not text.startswith("/***") and text != "/**/")
            ):
                comments.append((start, text))
        elif (
            c == "r"
            and (i == 0 or not is_ident(src[i - 1]) or src[i - 1] in "bc")
            and (m := re.match(r'r(#*)"', src[i:]))
        ):
            close = '"' + m.group(1)
            end = src.find(close, i + len(m.group(0)))
            i = n if end == -1 else end + len(close)
        elif c == '"':
            i += 1
            while i < n and src[i] != '"':
                i += 2 if src[i] == "\\" else 1
            i += 1
        elif c == "'" and src.startswith("\\", i + 1):
            end = src.find("'", i + 3)
            i = n if end == -1 else end + 1
        elif c == "'" and i + 2 < n and src[i + 2] == "'":
            i += 3
        else:
            i += 1
            continue
        blank(start, min(i, n))
    return comments, "".join(code)


def check_python(path, src):
    tokens = tokenize.generate_tokens(io.StringIO(src).readline)
    return [
        f"{path}:{t.start[0]}: escape-hatch comment: {t.line.strip()}"
        for t in tokens
        if t.type == tokenize.COMMENT and BANNED.search(t.string)
    ]


def check(path):
    with open(path, encoding="utf-8") as f:
        src = f.read()
    if path.endswith(".py"):
        return check_python(path, src)
    lines = src.splitlines()
    comments, code = scan(src)
    hits = [(o, "escape-hatch comment") for o, text in comments if BANNED.search(text)]
    hits += [(m.start(), "#[ignore] with no reason") for m in IGNORE_ATTR.finditer(code)]
    found = []
    for offset, what in sorted(hits):
        line = src.count("\n", 0, offset) + 1
        found.append(f"{path}:{line}: {what}: {lines[line - 1].strip()}")
    return found


def main():
    paths = (
        sys.argv[1:]
        or subprocess.run(
            ["git", "ls-files", "*.rs", "*.py"], check=True, capture_output=True, text=True
        ).stdout.split()
    )
    found = [f for p in paths for f in check(p)]
    for f in found:
        print(f)
    if found:
        print(
            f"\n{len(found)} escape hatch(es). Fix the problem instead of annotating or "
            "skipping it; see AGENTS.md.",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
