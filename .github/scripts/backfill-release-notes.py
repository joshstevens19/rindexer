#!/usr/bin/env python3
"""Append a missing changelog section to existing GitHub releases.

Dry-run by default. Reads the changelog below ``## Releases`` and, for each
release whose body is only the install snippet, appends a ``## Changelog``
section. Releases that already have that heading (including the older
``# Changelog`` notes) or any other notes past the install snippet are skipped.
A version with no changelog section is skipped without editing.

  backfill-release-notes.py
  TAG=v1.2.0 DRY_RUN=false backfill-release-notes.py
  backfill-release-notes.py --releases-json releases.json --dry-run true

``--releases-json`` never edits anything. It is for checking the plan locally.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_CHANGELOG = (
    SCRIPT_DIR.parents[1] / "documentation" / "docs" / "pages" / "docs" / "changelog.mdx"
)

# Same heading extract-changelog.py writes. ``# Changelog`` is the older
# install-notes format used by v0.1.0-v0.21.0.
CHANGELOG_HEADING_RE = re.compile(r"^#{1,2} Changelog\s*$", re.MULTILINE)
TAG_RE = re.compile(r"v(\d+\.\d+\.\d+)")
BOILERPLATE_RE = re.compile(
    r"^(?:Release v\d+\.\d+\.\d+|## Installation|# Install|# Latest version|# Specific version)\s*$"
)


def _load_extractor():
    path = SCRIPT_DIR / "extract-changelog.py"
    spec = importlib.util.spec_from_file_location("extract_changelog", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


EXTRACTOR = _load_extractor()


def as_bool(value: str) -> bool:
    return str(value).strip().lower() in {"1", "true", "yes", "y"}


def normalize_newlines(text: str) -> str:
    return text.replace("\r\n", "\n").replace("\r", "\n")


def strip_fences(text: str) -> str:
    kept: list[str] = []
    in_fence = False
    for line in text.split("\n"):
        if line.strip().startswith("```"):
            in_fence = not in_fence
            continue
        if not in_fence:
            kept.append(line)
    return "\n".join(kept)


def has_notes_beyond_install(body: str) -> bool:
    """True when the body says something other than the install snippet."""
    remaining = strip_fences(normalize_newlines(body or ""))
    for line in remaining.split("\n"):
        stripped = line.strip()
        if not stripped:
            continue
        if BOILERPLATE_RE.match(stripped):
            continue
        return True
    return False


def classify(body: str, section: str) -> str:
    """How to treat one release: update, changelog, notes, or missing."""
    text = normalize_newlines(body or "")
    if CHANGELOG_HEADING_RE.search(text):
        return "changelog"
    if has_notes_beyond_install(text):
        return "notes"
    if not section.strip():
        return "missing"
    return "update"


REASON = {
    "changelog": "already has a changelog section",
    "notes": "already has notes beyond the install snippet",
    "missing": "no changelog section",
    "tag": "not a version tag",
}


def append_changelog(body: str, section: str) -> str:
    existing = normalize_newlines(body or "")
    notes = section.strip("\n")
    block = f"## Changelog\n\n{notes}\n"
    if not existing.strip():
        return block
    if existing.endswith("\n\n"):
        return existing + block
    if existing.endswith("\n"):
        return existing + "\n" + block
    return existing + "\n\n" + block


def version_from_tag(tag: str) -> str | None:
    match = TAG_RE.fullmatch(tag.strip())
    if not match:
        return None
    return match.group(1)


def canonical_tag(raw: str) -> str:
    text = raw.strip()
    if re.fullmatch(r"\d+\.\d+\.\d+", text):
        return "v" + text
    return text


def load_releases(releases_json: str) -> list[dict]:
    if releases_json:
        data = json.loads(Path(releases_json).read_text(encoding="utf-8"))
        if isinstance(data, dict):
            data = [data]
        return data

    repo = os.environ.get("GH_REPO") or os.environ.get("GITHUB_REPOSITORY")
    if not repo:
        raise SystemExit("GITHUB_REPOSITORY is not set")
    raw = subprocess.check_output(
        [
            "gh",
            "api",
            "--paginate",
            f"/repos/{repo}/releases?per_page=100",
            "--jq",
            ".[] | {tag_name: .tag_name, body: .body}",
        ],
        text=True,
    )
    releases = []
    for line in raw.splitlines():
        line = line.strip()
        if line:
            releases.append(json.loads(line))
    return releases


def edit_release(tag: str, body: str) -> None:
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", suffix=".md", delete=False) as handle:
        handle.write(body)
        path = handle.name
    command = ["gh", "release", "edit", tag, "--notes-file", path]
    repo = os.environ.get("GH_REPO") or os.environ.get("GITHUB_REPOSITORY")
    if repo:
        command.extend(["--repo", repo])
    try:
        subprocess.run(command, check=True)
    finally:
        Path(path).unlink(missing_ok=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tag", default=os.environ.get("TAG", ""))
    parser.add_argument("--dry-run", default=os.environ.get("DRY_RUN", "true"))
    parser.add_argument("--changelog", type=Path, default=DEFAULT_CHANGELOG)
    parser.add_argument(
        "--releases-json",
        default="",
        help="Read releases from a JSON file and never edit them",
    )
    args = parser.parse_args(argv)

    if not args.changelog.is_file():
        print(f"changelog not found: {args.changelog}", file=sys.stderr)
        return 1

    dry_run = as_bool(args.dry_run) or bool(args.releases_json)
    if args.releases_json and not as_bool(args.dry_run):
        print("releases-json mode never edits releases; staying in dry-run", file=sys.stderr)

    changelog = EXTRACTOR.read_changelog(args.changelog)
    releases = load_releases(args.releases_json)
    wanted = canonical_tag(args.tag) if args.tag.strip() else ""
    if wanted:
        releases = [rel for rel in releases if rel.get("tag_name") == wanted]
        if not releases:
            print(f"release not found: {wanted}", file=sys.stderr)
            return 1

    counts = {"update": 0, "changelog": 0, "notes": 0, "missing": 0, "tag": 0}
    for rel in releases:
        tag = rel.get("tag_name") or ""
        body = rel.get("body") or ""
        version = version_from_tag(tag)
        if version is None:
            counts["tag"] += 1
            print(f"skip {tag}: {REASON['tag']}")
            continue
        section = EXTRACTOR.extract_section(changelog, version)
        decision = classify(body, section)
        counts[decision] += 1
        if decision != "update":
            print(f"skip {tag}: {REASON[decision]}")
            continue
        new_body = append_changelog(body, section)
        # A second pass must not want to edit again.
        if classify(new_body, section) != "changelog":
            print(f"refusing to edit {tag}: result would not be idempotent", file=sys.stderr)
            return 1
        if dry_run:
            print(f"--- {tag} (would update) ---")
            sys.stdout.write(new_body)
            if not new_body.endswith("\n"):
                sys.stdout.write("\n")
            print(f"--- end {tag} ---")
        else:
            edit_release(tag, new_body)
            print(f"updated {tag}")

    verb = "would_update" if dry_run else "updated"
    print(
        "SUMMARY "
        f"{verb}={counts['update']} "
        f"skip_changelog={counts['changelog']} "
        f"skip_notes={counts['notes']} "
        f"skip_missing={counts['missing']} "
        f"skip_tag={counts['tag']}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
