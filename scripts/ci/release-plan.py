#!/usr/bin/env python3
"""Decide what one run of release.yml publishes: version, channel, environment.

Every input arrives as a file the workflow fetched beforehand (git tags, the
npm and PyPI version lists, the GitHub release list, the changed files), so the
decision is a pure function of those files and the contract test can drive it
offline: tests/test_release_plan_contract.sh.

Two subcommands:

  diff-base  --published-releases-file F
      Print the newest PUBLISHED (non-draft) release tag, stable or RC, or
      nothing when there is none. The workflow diffs HEAD against it.

  plan       --event schedule|workflow_dispatch ...
      Write key=value lines (GITHUB_OUTPUT format) describing the run.

Rules, each one guarding against a way an unattended run could publish the
wrong thing:

* Only two version shapes exist: vX.Y.Z and vX.Y.Z-rc.N. Anything else is
  refused. PEP 440 reads some suffixes as FINAL releases (v1.0-1 becomes the
  post-release 1.0.post1, served by a plain `pip install`), and the Go wrapper
  understands only -rc.N.
* The deployment environment follows the version's SHAPE, never a separate
  channel flag: only an -rc.N version runs in the unattended `rc` environment.
  Every other shape needs the maintainer's approval in `release`. An unclear
  input therefore fails closed into the approval gate.
* A computed RC number is one more than the highest number ANY source has
  seen for that base: git tags, npm and PyPI. A red run can leave a version on
  a registry without a tag, and registry versions can never be reused, so a
  tag count alone would hand out a number twice.
* A scheduled run builds only when a shipped file changed since the newest
  published release. The list of non-product paths is short and explicit;
  everything else counts as product, so doubt builds an RC rather than
  skipping one.
"""

import argparse
import json
import re
import sys
from pathlib import Path

# [0-9], never \d: Python's \d also matches non-ASCII digits (v0.14.1٣).
STABLE = re.compile(r"v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")
RELEASE_CANDIDATE = re.compile(
    r"v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)-rc\.([1-9][0-9]*)"
)

# Paths whose change never alters a shipped byte. Root-level Markdown is
# excluded EXCEPT THIRD_PARTY.md, which gen-third-party-notices.sh copies into
# every archive. Nested Markdown (the vendored grammar MANIFEST.md, the
# package READMEs that become the npm and PyPI descriptions) stays product.
NON_PRODUCT_PREFIXES = ("docs/", "tests/", "eval-results/", ".github/ISSUE_TEMPLATE/")
SHIPPED_ROOT_MARKDOWN = {"THIRD_PARTY.md"}


class PlanError(Exception):
    """An input the plan must refuse rather than guess around."""


def parse_version(text):
    """Return a sortable key for vX.Y.Z / vX.Y.Z-rc.N, or None for anything else."""
    stable = STABLE.fullmatch(text)
    if stable:
        major, minor, patch = (int(part) for part in stable.groups())
        return (major, minor, patch, 1, 0)
    candidate = RELEASE_CANDIDATE.fullmatch(text)
    if candidate:
        major, minor, patch, number = (int(part) for part in candidate.groups())
        return (major, minor, patch, 0, number)
    return None


def version_text(key):
    major, minor, patch, is_stable, number = key
    base = f"v{major}.{minor}.{patch}"
    return base if is_stable else f"{base}-rc.{number}"


def read_lines(path):
    return [line.strip() for line in Path(path).read_text().splitlines() if line.strip()]


def read_json(path, what):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, json.JSONDecodeError) as exc:
        raise PlanError(f"cannot read {what} from {path}: {exc}") from exc


def published_tags(releases):
    """Strict-shaped tags of releases that are public (not drafts)."""
    if not isinstance(releases, list):
        raise PlanError("published releases must be a JSON list")
    tags = []
    for release in releases:
        if not isinstance(release, dict) or "tag" not in release or "draft" not in release:
            raise PlanError(f"malformed release entry: {release!r}")
        if not release["draft"] and parse_version(release["tag"]):
            tags.append(release["tag"])
    return tags


def newest(tags):
    keys = [parse_version(tag) for tag in tags]
    keys = [key for key in keys if key]
    return version_text(max(keys)) if keys else None


def rc_numbers_seen(base, tags, npm_versions, pypi_versions):
    """Every RC number for `base` that a tag or a registry already holds."""
    major, minor, patch = base[:3]
    plain = f"{major}.{minor}.{patch}"
    seen = set()
    for tag in tags:
        key = parse_version(tag)
        if key and key[:3] == base[:3] and key[3] == 0:
            seen.add(key[4])
    npm_rc = re.compile(re.escape(plain) + r"-rc\.([1-9][0-9]*)")
    for version in npm_versions:
        match = npm_rc.fullmatch(version)
        if match:
            seen.add(int(match.group(1)))
    # PyPI stores the PEP 440 normal form (0.12.2rc1); accept the semver
    # spelling too in case an older upload kept it.
    pypi_rc = re.compile(re.escape(plain) + r"(?:rc|-rc\.)([1-9][0-9]*)")
    for version in pypi_versions:
        match = pypi_rc.fullmatch(version)
        if match:
            seen.add(int(match.group(1)))
    return seen


def is_product_change(path):
    if any(path.startswith(prefix) for prefix in NON_PRODUCT_PREFIXES):
        return False
    if "/" not in path and path.endswith(".md") and path not in SHIPPED_ROOT_MARKDOWN:
        return False
    return True


def stable_tags(tags):
    return [tag for tag in tags if STABLE.fullmatch(tag)]


def plan(args):
    tags = read_lines(args.tags_file)
    npm_versions = read_json(args.npm_versions_file, "npm versions")
    pypi_versions = read_json(args.pypi_versions_file, "PyPI versions")
    for name, values in (("npm", npm_versions), ("PyPI", pypi_versions)):
        if not isinstance(values, list) or not all(isinstance(v, str) for v in values):
            raise PlanError(f"{name} versions must be a JSON list of strings")

    newest_stable = newest(stable_tags(tags))

    if args.event == "workflow_dispatch" and args.requested_version:
        requested = args.requested_version
        key = parse_version(requested)
        if not key:
            raise PlanError(
                f"version must be vX.Y.Z or vX.Y.Z-rc.N, got '{requested}'"
            )
        # A candidate for a line that already shipped (v0.12.1-rc.1 after
        # v0.12.1) would put npm `next` behind `latest` and burn its name.
        if key[3] == 0 and newest_stable and key[:3] <= parse_version(newest_stable)[:3]:
            raise PlanError(
                f"release candidate {requested} is not above the newest stable "
                f"{newest_stable}; npm `next` would sort behind `latest`"
            )
        if args.other_active_runs > 0:
            raise PlanError(
                "another Release run is active; wait for it or cancel it first "
                "(release runs never overlap: they share tags and the VirusTotal quota)"
            )
        return {"skip": "false", "reason": "dispatched", "version": requested, **channel_fields(key, tags)}

    if args.event not in ("schedule", "workflow_dispatch"):
        raise PlanError(f"unsupported event '{args.event}'")

    # A scheduled run, or a dispatch with an empty version (an RC on demand).
    if args.event == "schedule" and args.schedule_enabled != "true":
        return {"skip": "true", "reason": "the RC schedule is switched off (repo variable RC_SCHEDULE)"}
    if args.other_active_runs > 0:
        if args.event == "schedule":
            return {"skip": "true", "reason": "another Release run is active"}
        raise PlanError("another Release run is active; wait for it or cancel it first")

    if newest_stable is None:
        raise PlanError("no stable vX.Y.Z tag found; cannot derive an RC base")
    stable_key = parse_version(newest_stable)
    next_patch = (stable_key[0], stable_key[1], stable_key[2] + 1, 1, 0)
    warning = ""
    base_key = next_patch
    if args.rc_base_version:
        override = parse_version(args.rc_base_version)
        if not override or override[3] != 1:
            raise PlanError(
                f"RC_BASE_VERSION must be vX.Y.Z, got '{args.rc_base_version}'"
            )
        if override > stable_key:
            base_key = override
        else:
            # The usual life of an override: set v0.13.0, then release v0.13.0.
            # An RC below `latest` would sort under it, so the stale value is
            # ignored, loudly, rather than turning every scheduled run red.
            warning = (
                f"RC_BASE_VERSION {args.rc_base_version} is not above the newest "
                f"stable {newest_stable}; ignored, using {version_text(next_patch)}. "
                "Clear or raise the repository variable."
            )

    if args.event == "schedule":
        if args.changed_files_file is None:
            raise PlanError("a scheduled plan needs --changed-files-file")
        changed = read_lines(args.changed_files_file) if args.changed_files_file else []
        diff_known = args.changed_files_file != ""
        if diff_known and not any(is_product_change(path) for path in changed):
            return {
                "skip": "true",
                "reason": "no shipped file changed since the newest published release",
                "warning": warning,
            }

    number = max(rc_numbers_seen(base_key, tags, npm_versions, pypi_versions), default=0) + 1
    key = (base_key[0], base_key[1], base_key[2], 0, number)
    return {
        "skip": "false", "reason": "next release candidate", "version": version_text(key),
        **channel_fields(key, tags), "warning": warning,
    }


def channel_fields(key, tags):
    is_rc = key[3] == 0
    earlier_stables = [
        tag for tag in stable_tags(tags) if parse_version(tag) < key
    ]
    return {
        "channel": "rc" if is_rc else "stable",
        # Shape decides the environment; only an RC may run unattended.
        "environment": "rc" if is_rc else "release",
        "prerelease": "true" if is_rc else "false",
        "npm_dist_tag": "next" if is_rc else "latest",
        "previous_stable": newest(earlier_stables) or "",
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)

    base = sub.add_parser("diff-base")
    base.add_argument("--published-releases-file", required=True)

    run = sub.add_parser("plan")
    run.add_argument("--event", required=True)
    run.add_argument("--requested-version", default="")
    run.add_argument("--rc-base-version", default="")
    run.add_argument("--schedule-enabled", default="false")
    run.add_argument("--tags-file", required=True)
    run.add_argument("--npm-versions-file", required=True)
    run.add_argument("--pypi-versions-file", required=True)
    # Absent for dispatches; "" means the diff base was unavailable (build).
    run.add_argument("--changed-files-file", default=None)
    run.add_argument("--other-active-runs", type=int, required=True)
    run.add_argument("--output", default="-")

    args = parser.parse_args(argv)
    try:
        if args.command == "diff-base":
            releases = read_json(args.published_releases_file, "release list")
            print(newest(published_tags(releases)) or "")
            return 0
        result = plan(args)
    except PlanError as exc:
        print(f"release-plan: {exc}", file=sys.stderr)
        return 1

    lines = "".join(f"{name}={value}\n" for name, value in result.items())
    if args.output == "-":
        sys.stdout.write(lines)
    else:
        with open(args.output, "a", encoding="utf-8") as handle:
            handle.write(lines)
    for name, value in result.items():
        print(f"release-plan: {name}={value}", file=sys.stderr)
    if result.get("warning") and args.output != "-":
        # A workflow command on stdout: shown as an annotation on the run.
        print(f"::warning title=Release plan::{result['warning']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
