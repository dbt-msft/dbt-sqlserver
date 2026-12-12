#!/usr/bin/env python3
"""Print the release notes for a version.

Usage:
    python .github/scripts/release_notes.py <version>

A final version reads the section `towncrier build` wrote to ``CHANGELOG.md``;
a pre-release takes its fragments as a draft, since they stay in place until
the final release.

Exits 0 on success, 1 when the section is missing or towncrier fails.
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
CHANGELOG = REPO_ROOT / "CHANGELOG.md"
FINAL_VERSION = re.compile(r"\d+\.\d+\.\d+")


def changelog_section(version: str) -> str:
    heading = f"### v{version}"
    lines = CHANGELOG.read_text().splitlines()
    if heading not in lines:
        raise SystemExit(f"CHANGELOG.md has no {heading!r} section")
    start = lines.index(heading)
    end = start + 1
    while end < len(lines) and not lines[end].startswith("### "):
        end += 1
    return "\n".join(lines[start:end]).rstrip() + "\n"


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print("usage: release_notes.py <version>", file=sys.stderr)
        return 2

    version = argv[1]
    if FINAL_VERSION.fullmatch(version):
        notes = changelog_section(version)
    else:
        draft = subprocess.run(
            ["towncrier", "build", "--draft", "--version", version],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
        )
        if draft.returncode != 0:
            print(draft.stderr or draft.stdout, file=sys.stderr)
            return 1
        notes = draft.stdout

    sys.stdout.write(notes)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
