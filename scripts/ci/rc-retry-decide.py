#!/usr/bin/env python3
"""Decide whether a red scheduled release-candidate run gets another attempt.

Pure decision over two files the controller workflow fetched: the run (its
event, branch, workflow path, repository, attempt, conclusion) and its jobs
with their steps. Prints one JSON object. Contract:
tests/test_rc_retry_policy_contract.sh.

The policy fails CLOSED: a failure is retried only when every failed job and
step is positively known to be retryable. Unknown means stop.

* Gates are never retried. A VirusTotal, security, license, CodeQL or lint
  verdict is a decision about these exact bytes; asking again until it says
  yes is verdict shopping (resubmitting identical bytes has flipped a
  machine-learning verdict within an hour).
* Publishing and its preparation are never retried at job level; a failure
  there is settled by the reconcile step (scripts/ci/rc-reconcile.py).
* Infrastructure steps (job setup, checkout, downloads, toolchain installs,
  uploads) and a job that failed without any failing step (a lost runner) are
  retried.
* The suite steps themselves (Test, Soak legs, Smoke test, ...) are retried as
  MEASUREMENT: a pass on a later attempt is published labelled "passed on
  retry" with the job named, so the flake gets attributed rather than hidden.
* A suite step that failed on two or more legs failed the same way twice; that
  is deterministic and is never retried. (Both 12-leg smoke failures in the
  release history were of this kind; the two single-leg Windows ARM64 soak
  failures were not.)
"""

import argparse
import json
import sys
from pathlib import Path

MAX_ATTEMPTS = 3  # the first run plus two reruns
WORKFLOW_PATH = ".github/workflows/release.yml"
REPOSITORY = "DeusData/codebase-memory-mcp"

# Job families (the job name up to " (") whose failure is never retried.
NEVER_RETRY_FAMILIES = (
    "preflight", "plan", "reconcile", "release-draft", "verify",
    "publish-registries", "publish-final", "publish-mcp-registry",
    "build / select-package", "test / shard-completeness",
)
NEVER_RETRY_FAMILY_PREFIXES = ("lint", "security", "codeql", "memwaste")

# Steps that are gates wherever they run.
GATE_STEPS = {
    "Security audits", "Windows Defender scan", "Frontend integrity scan",
    "Verify release static linking", "Old-glibc compatibility",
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
    "Permit unprivileged user namespaces (Ubuntu)",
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


class DecideError(Exception):
    pass


def family_of(job_name):
    return job_name.split(" (", 1)[0]


def never_retry_family(family):
    return family in NEVER_RETRY_FAMILIES or any(
        family == prefix or family.startswith(prefix + " /") for prefix in NEVER_RETRY_FAMILY_PREFIXES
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


def stop(reason, attempt):
    return {"decision": "stop", "reason": reason, "attempt": attempt, "measurement": [], "infra": []}


def decide(run, jobs):
    for field in ("event", "head_branch", "path", "repository", "run_attempt", "conclusion"):
        if field not in run:
            raise DecideError(f"run is missing '{field}'")
    attempt = run["run_attempt"]
    if not isinstance(attempt, int) or attempt < 1:
        raise DecideError(f"run_attempt must be a positive integer, got {attempt!r}")

    # Trust: only this repository's scheduled release workflow on main. A
    # workflow_run trigger matches workflows by NAME, so a fork or another
    # file named "Release" must never steer a job holding write permissions.
    if run["repository"] != REPOSITORY or run["path"] != WORKFLOW_PATH:
        return stop("not this repository's release workflow", attempt)
    if run["event"] != "schedule" or run["head_branch"] != "main":
        return stop("only scheduled release-candidate runs on main are retried", attempt)
    if run["conclusion"] != "failure":
        return stop(f"run concluded '{run['conclusion']}', not 'failure'", attempt)
    if attempt >= MAX_ATTEMPTS:
        return stop(f"attempt {attempt} was the last of {MAX_ATTEMPTS}", attempt)

    if not isinstance(jobs, list):
        raise DecideError("jobs must be a JSON list")
    for job in jobs:
        if job.get("name") == "publish-final" and job.get("conclusion") == "success":
            return stop("the release is already published; remaining failures are reported", attempt)

    measurement, infra = [], []
    for job in jobs:
        if not isinstance(job, dict) or not isinstance(job.get("steps"), list) or "name" not in job:
            raise DecideError(f"malformed job entry: {job!r}")
        if job.get("conclusion") not in FAILED:
            continue
        family = family_of(job["name"])
        if never_retry_family(family):
            return stop(f"'{job['name']}' failed; that job is never retried", attempt)
        failing = [s["name"] for s in job["steps"] if s.get("conclusion") in FAILED]
        if not failing:
            infra.append({"job": job["name"], "step": "(no failing step: runner lost or job-level failure)"})
            continue
        for step in failing:
            kind = classify_step(family, step)
            if kind == "gate":
                return stop(f"gate step '{step}' failed in '{job['name']}'", attempt)
            if kind == "unknown":
                return stop(f"'{step}' in '{job['name']}' is not on the retry allowlist", attempt)
            (measurement if kind == "measurement" else infra).append({"job": job["name"], "step": step})

    if not measurement and not infra:
        return stop("no failed job found", attempt)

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
    args = parser.parse_args(argv)
    try:
        run = json.loads(Path(args.run_file).read_text())
        jobs = json.loads(Path(args.jobs_file).read_text())
        if not isinstance(run, dict):
            raise DecideError("run must be a JSON object")
        result = decide(run, jobs)
    except (DecideError, OSError, json.JSONDecodeError) as exc:
        print(f"rc-retry-decide: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    print(f"rc-retry-decide: {result['decision']}: {result['reason']}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
