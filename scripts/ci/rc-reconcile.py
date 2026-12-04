#!/usr/bin/env python3
"""Decide how to settle release-candidate versions a red run left behind.

A red release-candidate run must never leave a registry pointing at nothing.
The npm, PyPI and Go wrappers all download from
releases/download/v<version>/, so once npm or PyPI serves a version, its GitHub
release must become public, even if a later step of the same run failed. A
draft nothing points to is simply discarded. A published release is never
deleted: with immutable releases its name could never be used again.

Pure decision: every input is a file the workflow fetched; the output is one
JSON object per line, {"version", "action", "reason"}, which the workflow
carries out. Contract: tests/test_rc_reconcile_contract.sh.

Actions:
  finish       draft that a registry already serves: un-draft it and push its
               pkg/go tag, so the wrappers' downloads resolve.
  discard      draft that nothing serves: delete the draft and its tag.
  discard-tag  tag with no release and no registry version: delete the tag.
  attention    a registry serves a version that has no GitHub release at all:
               nothing here can rebuild the artifacts, so a human is told.

Only vX.Y.Z-rc.N versions are considered. Stable versions belong to the
maintainer's own release runs and are never touched automatically.
"""

import argparse
import json
import re
import sys
from pathlib import Path

RELEASE_CANDIDATE = re.compile(
    r"v(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)-rc\.([1-9]\d*)"
)
NPM_RC = re.compile(r"(\d+\.\d+\.\d+)-rc\.([1-9]\d*)")
PYPI_RC = re.compile(r"(\d+\.\d+\.\d+)(?:rc|-rc\.)([1-9]\d*)")


class ReconcileError(Exception):
    pass


def load_json_list(path, what):
    try:
        value = json.loads(Path(path).read_text())
    except (OSError, json.JSONDecodeError) as exc:
        raise ReconcileError(f"cannot read {what} from {path}: {exc}") from exc
    if not isinstance(value, list):
        raise ReconcileError(f"{what} must be a JSON list")
    return value


def registry_tags(versions, pattern):
    tags = set()
    for version in versions:
        if not isinstance(version, str):
            raise ReconcileError(f"registry version is not a string: {version!r}")
        match = pattern.fullmatch(version)
        if match:
            tags.add(f"v{match.group(1)}-rc.{match.group(2)}")
    return tags


def sort_key(tag):
    return tuple(int(part) for part in RELEASE_CANDIDATE.fullmatch(tag).groups())


def decide(releases, tags, npm_versions, pypi_versions):
    release_state = {}
    for release in releases:
        if not isinstance(release, dict) or "tag" not in release or "draft" not in release:
            raise ReconcileError(f"malformed release entry: {release!r}")
        if RELEASE_CANDIDATE.fullmatch(release["tag"]):
            release_state[release["tag"]] = "draft" if release["draft"] else "published"
    tag_set = {tag for tag in tags if RELEASE_CANDIDATE.fullmatch(tag)}
    on_npm = registry_tags(npm_versions, NPM_RC)
    on_pypi = registry_tags(pypi_versions, PYPI_RC)

    decisions = []
    for version in sorted(set(release_state) | tag_set | on_npm | on_pypi, key=sort_key):
        state = release_state.get(version, "absent")
        served = [name for name, held in (("npm", on_npm), ("PyPI", on_pypi)) if version in held]
        if state == "published":
            continue
        who = " and ".join(served)
        verb = "serves" if len(served) == 1 else "serve"
        if state == "draft" and served:
            action, reason = "finish", f"{who} already {verb} it; its downloads need the release public"
        elif state == "draft":
            action, reason = "discard", "draft that no registry serves"
        elif served:
            action, reason = "attention", f"{who} {verb} it but no GitHub release exists; wrapper downloads will 404"
        elif version in tag_set:
            action, reason = "discard-tag", "tag with no release and no registry version"
        else:
            continue
        decisions.append({"version": version, "action": action, "reason": reason})
    return decisions


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--releases-file", required=True, help='JSON list of {"tag", "draft"}')
    parser.add_argument("--tags-file", required=True, help="one git tag per line")
    parser.add_argument("--npm-versions-file", required=True)
    parser.add_argument("--pypi-versions-file", required=True)
    args = parser.parse_args(argv)
    try:
        decisions = decide(
            load_json_list(args.releases_file, "release list"),
            [line.strip() for line in Path(args.tags_file).read_text().splitlines() if line.strip()],
            load_json_list(args.npm_versions_file, "npm versions"),
            load_json_list(args.pypi_versions_file, "PyPI versions"),
        )
    except (ReconcileError, OSError) as exc:
        print(f"rc-reconcile: {exc}", file=sys.stderr)
        return 1
    for decision in decisions:
        print(json.dumps(decision, sort_keys=True))
    print(f"rc-reconcile: {len(decisions)} action(s)", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
