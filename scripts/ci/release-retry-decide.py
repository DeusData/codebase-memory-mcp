#!/usr/bin/env python3
"""Decide whether a red Release run gets another attempt.

Pure decision over files the retry controller fetched: the run (event,
branch, workflow path, repository, attempt, conclusion), the jobs of its
latest attempt with their steps, and optionally the jobs of the attempt
before. Prints one JSON object. Contract:
tests/test_release_retry_policy_contract.sh. Used by
scripts/ci/release-retry.py for scheduled release candidates and for
dispatched runs (on-demand candidates and stable releases) alike.

The policy fails CLOSED: a failure is retried only when every failed job and
step is positively known to be retryable. Unknown means stop.

* Gates are never retried. A VirusTotal, security, license, CodeQL or lint
  verdict is a decision about these exact bytes; asking again until it says
  yes is verdict shopping (resubmitting identical bytes has flipped a
  machine-learning verdict within an hour).
* Publishing and its preparation are never retried at job level; a failure
  there is settled by the reconcile step (scripts/ci/rc-reconcile.py), or by
  the maintainer for a stable release. A rejected deployment approval fails
  publish-registries, so a rejection is never retried either.
* Report-only jobs (the memwaste waste sanitizer) take no part in the decision:
  they never gate publication, so their failure neither blocks the retry of a
  failed test leg next to them nor is a reason to retry by itself.
* Infrastructure steps (job setup, checkout, downloads, toolchain installs,
  uploads, the plan's state collection) and a job that failed without any
  failing step (a lost runner) are retried.
* The suite steps themselves (Test, Soak legs, Smoke test, ...) are retried as
  MEASUREMENT: a pass on a later attempt is published labelled "passed on
  retry" with the job named, so the flake gets attributed rather than hidden.
* The same step failing on two or more legs, or failing the same way on the
  previous attempt, is deterministic and is never retried. (Both 12-leg smoke
  failures in the release history were of this kind, and their manual reruns
  failed identically; the two single-leg Windows ARM64 soak failures were not.)
"""

import argparse
import json
import sys
from pathlib import Path

MAX_ATTEMPTS = 3  # the first run plus two reruns
WORKFLOW_PATH = ".github/workflows/release.yml"
REPOSITORY = "DeusData/codebase-memory-mcp"
EVENTS = ("schedule", "workflow_dispatch")

# Job families (the job name up to " (") whose failure is never retried.
NEVER_RETRY_FAMILIES = (
    "preflight", "reconcile", "release-draft", "verify", "package-registries",
    "publish-registries", "publish-final", "publish-mcp-registry",
    "build / select-package", "test / shard-completeness",
)
NEVER_RETRY_FAMILY_PREFIXES = ("lint", "security", "codeql")

# Report-only jobs: their verdict is evidence for the release notes and never a
# publication gate (release.yml keeps them out of release-draft's needs). Their
# failure therefore takes no part in the decision: it neither stops a retry of
# a failed gate-relevant leg nor causes one. A run whose ONLY failures are
# report-only is not retried. (`gh run rerun --failed` re-runs them alongside
# a retried leg; their result stays report-only.)
REPORT_ONLY_FAMILY_PREFIXES = ("memwaste",)

# Fails only because a test leg it summarizes failed: rerun with that leg.
DERIVED_FAMILIES = {"test / shard-completeness": "test / "}

# Steps that are gates wherever they run. The glibc-floor runtime start (the
# standard Linux binary run in the pinned ubuntu:22.04 image, _smoke.yml) is
# one, like the old-glibc check beside it.
GATE_STEPS = {
    "Security audits", "Windows Defender scan", "Frontend integrity scan",
    "Verify release static linking", "Old-glibc compatibility",
    "Runtime start on the glibc floor (plain ubuntu:22.04)",
    "Shard manifest (completeness proof)",
}
GATE_STEP_PREFIXES = ("ClamAV scan",)

INFRA_STEPS = {
    "Set up job", "Compute matrices", "Install deps", "Install deps (Ubuntu)",
    "Install deps (Linux)", "Install build deps", "Install soak dependencies",
    "Install ccache (macOS)", "Install LSan-capable toolchain",
    "Create protected per-user temp root", "Fetch the test selection",
    "Compiler cache (content-verified, restore)", "Compiler cache (content-verified)",
    "Compiler cache (save)", "Download selected release container",
    "Download selected portable release container", "Extract selected release executable",
    "Extract selected portable executable", "Extract release artifact",
    "Upload metrics", "Upload query-leak metrics", "Buildx cache",
    "Build MSan image (cached layers)", "Failing suite logs", "ccache stats",
    "Permit unprivileged user namespaces (Ubuntu)", "Collect release state",
    # build-linux runs in the pinned ubuntu:22.04 container: the image pull
    # (GitHub's own step) and the apt install inside it are infrastructure.
    "Initialize containers", "Install deps (Ubuntu 22.04 container)",
}
INFRA_STEP_PREFIXES = (
    "Run actions/checkout@", "Run actions/download-artifact@", "Run actions/upload-artifact@",
    "Run actions/setup-node@", "Run actions/setup-go@", "Run actions/setup-python@",
    "Run actions/cache@", "Run msys2/setup-msys2@", "Install LLVM",
)

# Suite steps, per job-family prefix: retried as measurement, then labelled.
MEASUREMENT_STEPS = {
    "soak / ": ("Soak legs", "Soak selected portable legs"),
    "smoke / ": ("Smoke test (shared wrapper)", "MCP robustness test"),
    "test / ": ("Test", "MSan suite", "CodeAtlasWeb leg"),
}

FAILED = {"failure", "cancelled", "timed_out"}
NO_FAILING_STEP = "(no failing step: runner lost or job-level failure)"


class DecideError(Exception):
    pass


def family_of(job_name):
    return job_name.split(" (", 1)[0]


def never_retry_family(family):
    return family in NEVER_RETRY_FAMILIES or any(
        family == prefix or family.startswith(prefix + " /") for prefix in NEVER_RETRY_FAMILY_PREFIXES
    )


def report_only_family(family):
    return any(
        family == prefix or family.startswith(prefix + " /") for prefix in REPORT_ONLY_FAMILY_PREFIXES
    )


def classify_step(family, step):
    if step in GATE_STEPS or step.startswith(GATE_STEP_PREFIXES):
        return "gate"
    if step in INFRA_STEPS or step.startswith(INFRA_STEP_PREFIXES):
        return "infra"
    for family_prefix, names in MEASUREMENT_STEPS.items():
        if family.startswith(family_prefix) and any(
            step == name or step.startswith(name + " ") for name in names
        ):
            return "measurement"
    return "unknown"


def failed_steps(job):
    """Names of the failing steps; `steps` may be absent or null (never started)."""
    steps = job.get("steps") or []
    if not isinstance(steps, list):
        raise DecideError(f"malformed steps for job {job.get('name')!r}")
    return [s.get("name", "?") for s in steps if isinstance(s, dict) and s.get("conclusion") in FAILED]


def failures_of(jobs):
    """(job, step) pairs of every failed job; a job with no failing step counts once."""
    if not isinstance(jobs, list):
        raise DecideError("jobs must be a JSON list")
    pairs = []
    for job in jobs:
        if not isinstance(job, dict) or not isinstance(job.get("name"), str):
            raise DecideError(f"malformed job entry: {job!r}")
        if job.get("conclusion") not in FAILED:
            continue
        steps = failed_steps(job)
        pairs.extend((job["name"], step) for step in (steps or [NO_FAILING_STEP]))
    return pairs


def stop(reason, attempt):
    return {"decision": "stop", "reason": reason, "attempt": attempt, "measurement": [], "infra": []}


def decide(run, jobs, previous_jobs=None):
    for field in ("event", "head_branch", "path", "repository", "run_attempt", "conclusion"):
        if field not in run:
            raise DecideError(f"run is missing '{field}'")
    attempt = run["run_attempt"]
    if not isinstance(attempt, int) or attempt < 1:
        raise DecideError(f"run_attempt must be a positive integer, got {attempt!r}")

    # Trust: only this repository's release workflow, on main, started by the
    # schedule or by a dispatch (which only someone with write access can do).
    if run["repository"] != REPOSITORY or run["path"] != WORKFLOW_PATH:
        return stop("not this repository's release workflow", attempt)
    if run["event"] not in EVENTS or run["head_branch"] != "main":
        return stop("only scheduled or dispatched Release runs on main are retried", attempt)
    if run["conclusion"] != "failure":
        return stop(f"run concluded '{run['conclusion']}', not 'failure'", attempt)
    if attempt >= MAX_ATTEMPTS:
        return stop(f"attempt {attempt} was the last of {MAX_ATTEMPTS}", attempt)

    all_failures = failures_of(jobs)
    for job in jobs:
        if job.get("name") == "publish-final" and job.get("conclusion") == "success":
            return stop("the release is already published; remaining failures are reported", attempt)
    if not all_failures:
        return stop("no failed job found", attempt)
    current = [(job, step) for job, step in all_failures if not report_only_family(family_of(job))]
    if not current:
        return stop("only report-only jobs failed; they never gate and are never retried", attempt)

    failed_families = {family_of(job) for job, _ in current}
    measurement, infra = [], []
    for job, step in current:
        family = family_of(job)
        derived_from = DERIVED_FAMILIES.get(family)
        if derived_from and any(f.startswith(derived_from) and f != family for f in failed_families):
            continue  # reruns together with the failed leg it summarizes
        if never_retry_family(family):
            return stop(f"'{job}' failed; that job is never retried", attempt)
        if step == NO_FAILING_STEP:
            infra.append({"job": job, "step": step})
            continue
        kind = classify_step(family, step)
        if kind == "gate":
            return stop(f"gate step '{step}' failed in '{job}'", attempt)
        if kind == "unknown":
            return stop(f"'{step}' in '{job}' is not on the retry allowlist", attempt)
        (measurement if kind == "measurement" else infra).append({"job": job, "step": step})

    if not measurement and not infra:
        return stop("only derived failures found", attempt)

    # The same failure on the previous attempt is no longer a flake.
    if previous_jobs is not None:
        before = set(failures_of(previous_jobs))
        for item in measurement + infra:
            if (item["job"], item["step"]) in before:
                return stop(
                    f"'{item['step']}' in '{item['job']}' failed the same way on attempt "
                    f"{attempt - 1}: deterministic", attempt)

    # Group by the calling reusable workflow (smoke / soak / test), not by the
    # job family: one smoke step failing on a Unix leg AND a Windows leg is the
    # same deterministic failure seen twice.
    legs = {}
    for item in measurement:
        key = (item["job"].split(" / ", 1)[0], item["step"])
        legs.setdefault(key, []).append(item["job"])
    for (workflow, step), failed_jobs in legs.items():
        if len(failed_jobs) >= 2:
            return stop(f"'{step}' failed on {len(failed_jobs)} {workflow} legs: deterministic", attempt)

    return {
        "decision": "rerun",
        "reason": f"attempt {attempt + 1} of {MAX_ATTEMPTS}",
        "attempt": attempt,
        "measurement": measurement,
        "infra": infra,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--run-file", required=True)
    parser.add_argument("--jobs-file", required=True, help="JSON list of jobs with name, conclusion, steps")
    parser.add_argument("--previous-jobs-file", help="the attempt before, same shape")
    args = parser.parse_args(argv)
    try:
        run = json.loads(Path(args.run_file).read_text())
        jobs = json.loads(Path(args.jobs_file).read_text())
        previous = json.loads(Path(args.previous_jobs_file).read_text()) if args.previous_jobs_file else None
        if not isinstance(run, dict):
            raise DecideError("run must be a JSON object")
        result = decide(run, jobs, previous)
    except (DecideError, OSError, json.JSONDecodeError) as exc:
        print(f"release-retry-decide: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    print(f"release-retry-decide: {result['decision']}: {result['reason']}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
