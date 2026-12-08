#!/usr/bin/env python3
"""Print one version's section from the rindexer changelog.

Usage:
  extract-changelog.py <version> <changelog-path>
  extract-changelog.py --release-body <version> <changelog-path>

The section is everything after the version's release heading, up to the next
release heading. Only the area below ``## Releases`` is read. A missing version
prints nothing and exits 0. ``--release-body`` prints the GitHub release body:
the install snippet, plus a ``## Changelog`` section when notes exist.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

# Shared with backfill-release-notes.py. A release whose body already has this
# heading is left alone.
CHANGELOG_HEADING = "## Changelog"

# One or two hashes, then a version. Three hashes are subsection headings
# (### Bug fixes) and must not end a section.
RELEASE_HEADING_RE = re.compile(r"^(#{1,2}) +(.+)$")
# Full X.Y.Z token. 1.2.1 does not match 1.2.10: the patch is one greedy number.
VERSION_TOKEN_RE = re.compile(r"(?<![0-9.])(\d+\.\d+\.\d+)(?![0-9.])")
VERSION_RE = re.compile(r"\d+\.\d+\.\d+")
DASH_ONLY_RE = re.compile(r"^-{3,}\s*$")
# Download lines only ("- linux binary - https://..."), not prose that mentions
# binaries ("- fix: macOS release binaries statically link OpenSSL").
BINARY_LINK_RE = re.compile(r"^-\s+\S.*\bbinary\s+-\s+\S", re.IGNORECASE)

INSTALL_TEMPLATE = """\
Release v{version}

## Installation
```bash
# Latest version
curl -L https://rindexer.xyz/install.sh | bash

# Specific version
curl -L https://rindexer.xyz/install.sh | bash -s -- --version {version}
```"""


def normalize_version(raw: str) -> str | None:
    text = raw.strip()
    text = re.sub(r"^v", "", text, flags=re.IGNORECASE)
    text = re.sub(r"-beta$", "", text, flags=re.IGNORECASE)
    if VERSION_RE.fullmatch(text):
        return text
    return None


def read_changelog(path: Path) -> str:
    data = path.read_bytes()
    if data.startswith(b"\xef\xbb\xbf"):
        data = data[3:]
    data = data.replace(b"\r\n", b"\n").replace(b"\r", b"\n")
    return data.decode("utf-8")


def _is_release_heading(line: str) -> bool:
    match = RELEASE_HEADING_RE.match(line.strip())
    if not match:
        return False
    return VERSION_TOKEN_RE.search(match.group(2)) is not None


def _heading_versions(line: str) -> set[str]:
    match = RELEASE_HEADING_RE.match(line.strip())
    if not match:
        return set()
    return set(VERSION_TOKEN_RE.findall(match.group(2)))


def _should_drop(line: str) -> bool:
    stripped = line.strip()
    if stripped.lower().startswith("github branch -"):
        return True
    return BINARY_LINK_RE.match(stripped) is not None


def _tidy(lines: list[str]) -> str:
    cleaned: list[str] = []
    for line in lines:
        line = line.rstrip()
        if _should_drop(line):
            continue
        cleaned.append(line)

    collapsed: list[str] = []
    blank = False
    for line in cleaned:
        if line.strip() == "":
            if blank:
                continue
            blank = True
            collapsed.append("")
        else:
            blank = False
            collapsed.append(line)

    while collapsed and collapsed[0] == "":
        collapsed.pop(0)
    while collapsed and collapsed[-1] == "":
        collapsed.pop()
    # A dash line directly under the version heading is that heading's
    # underline (see 0.1.0). The heading itself is not part of the section.
    if collapsed and DASH_ONLY_RE.match(collapsed[0]):
        collapsed.pop(0)
        while collapsed and collapsed[0] == "":
            collapsed.pop(0)
    if not collapsed:
        return ""
    return "\n".join(collapsed) + "\n"


def extract_section(text: str, version: str) -> str:
    """Return the changelog notes for ``version``, or "" if it has no section."""
    normalized = normalize_version(version)
    if normalized is None:
        return ""
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    if text.startswith("\ufeff"):
        text = text[1:]
    lines = text.split("\n")
    start = None
    for index, line in enumerate(lines):
        if line.strip() == "## Releases":
            start = index + 1
            break
    if start is None:
        return ""

    capturing = False
    captured: list[str] = []
    for line in lines[start:]:
        if _is_release_heading(line):
            if capturing:
                break
            if normalized in _heading_versions(line):
                capturing = True
            continue
        if capturing:
            captured.append(line)
    if not capturing:
        return ""
    return _tidy(captured)


def render_release_body(version: str, section: str) -> str:
    body = INSTALL_TEMPLATE.format(version=version)
    notes = section.strip()
    if not notes:
        return body + "\n"
    return f"{body}\n\n{CHANGELOG_HEADING}\n\n{notes}\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version", help="Version to extract, e.g. 1.2.0 or v1.2.0")
    parser.add_argument("changelog", type=Path, help="Path to changelog.mdx")
    parser.add_argument(
        "--release-body",
        action="store_true",
        help="Print the full GitHub release body instead of the section alone",
    )
    args = parser.parse_args(argv)

    if not args.changelog.is_file():
        print(f"changelog not found: {args.changelog}", file=sys.stderr)
        return 1

    text = read_changelog(args.changelog)
    section = extract_section(text, args.version)
    if args.release_body:
        version = normalize_version(args.version)
        if version is None:
            print(f"not a version: {args.version}", file=sys.stderr)
            return 2
        sys.stdout.write(render_release_body(version, section))
        return 0

    sys.stdout.write(section)
    return 0


if __name__ == "__main__":
    sys.exit(main())
