#!/usr/bin/env python3
"""Settle the release-candidate versions a red run left behind.

A red release-candidate run must never leave a registry pointing at nothing.
The npm, PyPI and Go wrappers all download from releases/download/v<version>/,
so once npm or PyPI serves a version, its GitHub release must become public,
even if a later step of the same run failed. A draft nothing points to is
discarded. A published release is never deleted: with immutable releases its
name could never be used again.

  rc-reconcile.py decide --releases-file F --tags-file F \
                         --npm-versions-file F --pypi-versions-file F
      Pure decision over pre-fetched state; one JSON object per line.

  rc-reconcile.py apply [--dry-run] --repo OWNER/NAME [--summary-file F]
      Fetch the state, decide, and carry the decisions out.

Actions:
  finish       draft that a registry already serves: un-draft it and create
               its pkg/go tag (the Go wrapper's module version), so the
               wrappers' downloads resolve.
  go-tag       published RC above the newest stable whose pkg/go tag is
               missing (an un-draft whose tag push failed): create the tag.
  discard      draft that nothing serves: delete the draft and its tag.
  discard-tag  tag with no release and no registry version: delete the tag.
  attention    a registry serves a version that has no GitHub release at all:
               nothing here can rebuild the artifacts, so a human is told.

Only vX.Y.Z-rc.N versions are considered. Stable versions belong to the
maintainer's own release runs and are never touched automatically. Every
action re-reads the current state first: the decision was made from a
snapshot, and npm or PyPI listings can lag a fresh upload, so a discard first
asks both registries for that exact version. Contract:
tests/test_rc_reconcile_contract.sh.
"""

import argparse
import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from release_github import GitHub, Registries, ReleaseApiError  # noqa: E402

N = r"(0|[1-9][0-9]*)"  # canonical, ASCII-only version numbers
RELEASE_CANDIDATE = re.compile(rf"v{N}\.{N}\.{N}-rc\.([1-9][0-9]*)")
STABLE = re.compile(rf"v{N}\.{N}\.{N}")
NPM_RC = re.compile(rf"{N}\.{N}\.{N}-rc\.([1-9][0-9]*)")
PYPI_RC = re.compile(rf"{N}\.{N}\.{N}(?:rc|-rc\.)([1-9][0-9]*)")
GO_PREFIX = "pkg/go/"


class ReconcileError(Exception):
    pass


def registry_tags(versions, pattern):
    tags = set()
    for version in versions:
        if not isinstance(version, str):
            raise ReconcileError(f"registry version is not a string: {version!r}")
        match = pattern.fullmatch(version)
        if match:  # non-canonical spellings (leading zeros) are not ours: ignored
            a, b, c, n = match.groups()
            tags.add(f"v{a}.{b}.{c}-rc.{n}")
    return tags


def rc_key(tag):
    return tuple(int(part) for part in RELEASE_CANDIDATE.fullmatch(tag).groups())


def pep440(tag):
    a, b, c, n = RELEASE_CANDIDATE.fullmatch(tag).groups()
    return f"{a}.{b}.{c}rc{n}"


def decide(releases, tags, npm_versions, pypi_versions):
    release_state = {}
    stables = []
    for release in releases:
        if not isinstance(release, dict) or "tag" not in release or "draft" not in release:
            raise ReconcileError(f"malformed release entry: {release!r}")
        if RELEASE_CANDIDATE.fullmatch(release["tag"]):
            release_state[release["tag"]] = "draft" if release["draft"] else "published"
        stable = STABLE.fullmatch(release["tag"])
        if stable and not release["draft"]:
            stables.append(tuple(int(p) for p in stable.groups()))
    tag_set = {tag for tag in tags if RELEASE_CANDIDATE.fullmatch(tag)}
    go_tags = {tag[len(GO_PREFIX):] for tag in tags if tag.startswith(GO_PREFIX)}
    # The newest PUBLISHED stable: a stable still awaiting approval is a draft,
    # and the release candidates of its line are still current.
    newest_stable = max(stables, default=(-1, -1, -1))
    on_npm = registry_tags(npm_versions, NPM_RC)
    on_pypi = registry_tags(pypi_versions, PYPI_RC)

    decisions = []
    for version in sorted(set(release_state) | tag_set | on_npm | on_pypi, key=rc_key):
        state = release_state.get(version, "absent")
        served = [name for name, held in (("npm", on_npm), ("PyPI", on_pypi)) if version in held]
        who = " and ".join(served)
        verb = "serves" if len(served) == 1 else "serve"
        if state == "published":
            # History is left alone: only the current line above the newest
            # stable is repaired.
            if version not in go_tags and rc_key(version)[:3] > newest_stable:
                decisions.append({"version": version, "action": "go-tag",
                                  "reason": "published without its pkg/go tag"})
            continue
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


def settle(gh, registries, dry_run=False):
    """Decide from the live state and carry the decisions out. Returns summary lines."""
    tags = list(gh.tag_refs("v")) + list(gh.tag_refs(GO_PREFIX + "v"))
    decisions = decide(gh.releases(), tags, registries.npm_versions(), registries.pypi_versions())
    summary = []

    def act(description, call, *args):
        if dry_run:
            print(f"DRY-RUN: {description}")
        else:
            call(*args)

    def release_now(version):
        return {r["tag"]: r["draft"] for r in gh.releases()}.get(version)  # True/False/None

    def ensure_go_tag(version):
        if (GO_PREFIX + version) in gh.tag_refs(GO_PREFIX + version):
            return
        act(f"create tag {GO_PREFIX}{version} at the commit of {version}",
            lambda: gh.create_tag(GO_PREFIX + version, gh.tag_commit(version)))

    for d in decisions:
        version, action, reason = d["version"], d["action"], d["reason"]
        if action == "discard" or action == "discard-tag":
            # The listing behind the decision can lag an upload; ask for the
            # exact version before deleting anything a wrapper might need.
            if registries.npm_has(version[1:]) or registries.pypi_has(pep440(version)):
                action, reason = ("finish", "a registry serves it after all") if action == "discard" else \
                                 ("attention", "a registry serves it after all; no release exists")
        state = release_now(version)
        if action == "finish":
            if state is True:
                act(f"un-draft {version}", gh.undraft, version)
                ensure_go_tag(version)
                summary.append(f"- `{version}`: made public ({reason})")
            else:
                summary.append(f"- `{version}`: no longer a draft; left alone")
        elif action == "go-tag":
            if state is False:
                ensure_go_tag(version)
                summary.append(f"- `{version}`: pkg/go tag created ({reason})")
        elif action == "discard":
            if state is True:
                act(f"delete draft {version} and its tag", gh.delete_draft, version)
                summary.append(f"- `{version}`: draft and tag deleted ({reason})")
            else:
                summary.append(f"- `{version}`: no longer a draft; left alone")
        elif action == "discard-tag":
            if state is None:
                act(f"delete tag {version}", gh.delete_tag, version)
                summary.append(f"- `{version}`: orphan tag deleted ({reason})")
            else:
                summary.append(f"- `{version}`: a release appeared; tag left alone")
        elif action == "attention":
            summary.append(f"- `{version}`: NEEDS A HUMAN: {reason}")
        else:
            raise ReconcileError(f"unknown action {action!r} for {version}")
    return summary


def load_json_list(path, what):
    try:
        value = json.loads(Path(path).read_text())
    except (OSError, json.JSONDecodeError) as exc:
        raise ReconcileError(f"cannot read {what} from {path}: {exc}") from exc
    if not isinstance(value, list):
        raise ReconcileError(f"{what} must be a JSON list")
    return value


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    d = sub.add_parser("decide")
    d.add_argument("--releases-file", required=True, help='JSON list of {"tag", "draft"}')
    d.add_argument("--tags-file", required=True, help="one tag per line (v* and pkg/go/v*)")
    d.add_argument("--npm-versions-file", required=True)
    d.add_argument("--pypi-versions-file", required=True)
    a = sub.add_parser("apply")
    a.add_argument("--repo", required=True)
    a.add_argument("--dry-run", action="store_true")
    a.add_argument("--summary-file")
    args = parser.parse_args(argv)
    try:
        if args.command == "decide":
            decisions = decide(
                load_json_list(args.releases_file, "release list"),
                [line.strip() for line in Path(args.tags_file).read_text().splitlines() if line.strip()],
                load_json_list(args.npm_versions_file, "npm versions"),
                load_json_list(args.pypi_versions_file, "PyPI versions"),
            )
            for decision in decisions:
                print(json.dumps(decision, sort_keys=True))
            print(f"rc-reconcile: {len(decisions)} action(s)", file=sys.stderr)
            return 0
        summary = settle(GitHub(args.repo), Registries(), dry_run=args.dry_run)
    except (ReconcileError, ReleaseApiError, OSError) as exc:
        print(f"rc-reconcile: {exc}", file=sys.stderr)
        return 1
    text = "\n".join(summary) if summary else "Nothing to settle."
    print(text)
    if args.summary_file:
        Path(args.summary_file).write_text(text + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
