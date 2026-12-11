#!/usr/bin/env bash
# Contract: scripts/ci/release-retry-decide.py decides whether a red Release
# run (scheduled release candidate, or a dispatched candidate or stable) gets
# another attempt, and it fails CLOSED.
#
# The fixtures are shaped on real release runs:
#   - two runs failed only `soak / soak-quick-windows-arm64` in "Soak legs":
#     a single-leg suite failure, retried as MEASUREMENT and labelled;
#   - one run failed "Security audits" on eleven smoke legs: a gate, never
#     retried;
#   - one run failed "Smoke test (shared wrapper)" on all twelve smoke legs, and
#     its manual rerun failed identically: the same step on several legs, or
#     on two attempts, is deterministic, never retried;
#   - a test leg that dies before its shard manifest is uploaded also fails
#     `test / shard-completeness`; that derived failure must not block the
#     leg's infra retry;
#   - one run lost `memwaste / scaling-linux` and a test shard to a runner
#     without Ubuntu package sources: a memwaste job's infrastructure step
#     reruns, its lanes and a memwaste job without a failing step never do.
# Pinned besides: the attempt cap, the trust checks, never-retry job families
# (publishing, gates, a rejected approval), infra steps, a lost runner (steps
# absent or null), the plan's retryable state collection, and that an unknown
# step stops instead of retrying.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DECIDE="$ROOT/scripts/ci/release-retry-decide.py"
[ -f "$DECIDE" ] || { echo "FAIL: $DECIDE not found" >&2; exit 2; }
FIX="$(mktemp -d "${TMPDIR:-/tmp}/cbm-release-retry.XXXXXX")"
trap 'rm -rf "$FIX"' EXIT

python3 - "$DECIDE" "$FIX" <<'PY'
import json
import pathlib
import subprocess
import sys

script = sys.argv[1]
fix = pathlib.Path(sys.argv[2])
failures = []

RUN = {
    "event": "schedule", "head_branch": "main", "path": ".github/workflows/release.yml",
    "repository": "DeusData/codebase-memory-mcp", "run_attempt": 1, "conclusion": "failure",
}


def job(name, conclusion="success", failing=(), passing=("Set up job",)):
    steps = [{"name": s, "conclusion": "success"} for s in passing]
    steps += [{"name": s, "conclusion": "failure"} for s in failing]
    return {"name": name, "conclusion": conclusion, "steps": steps}


GREEN = [job("plan"), job("preflight"), job("build / select-package"), job("release-draft"), job("verify")]


def decide(jobs, previous=None, **run_overrides):
    run = dict(RUN, **run_overrides)
    (fix / "run.json").write_text(json.dumps(run))
    (fix / "jobs.json").write_text(json.dumps(jobs))
    cmd = [sys.executable, "-I", script, "--run-file", str(fix / "run.json"), "--jobs-file", str(fix / "jobs.json")]
    if previous is not None:
        (fix / "previous.json").write_text(json.dumps(previous))
        cmd += ["--previous-jobs-file", str(fix / "previous.json")]
    proc = subprocess.run(cmd, capture_output=True, text=True)
    result = json.loads(proc.stdout) if proc.returncode == 0 else None
    return proc.returncode, result, proc.stderr


def expect(label, condition, detail=""):
    if not condition:
        failures.append(f"{label}: {detail}")


def decision(result):
    return result["decision"] if result else None


SOAK_STEP = "Soak legs (quick,query-leak, 10 min each)"
SOAK_ARM = job("soak / soak-quick-windows-arm64", "failure", failing=[SOAK_STEP])

# Real shape 1: a single-leg soak failure is retried as measurement.
code, result, err = decide(GREEN + [SOAK_ARM])
expect("single-leg soak failure reruns", code == 0 and decision(result) == "rerun", f"{code} {result} {err}")
expect("it is labelled as measurement", result and result["measurement"] == [
    {"job": "soak / soak-quick-windows-arm64", "step": SOAK_STEP}], result)

# Real shape 2: a gate step is never retried.
code, result, _ = decide(GREEN + [job("smoke / smoke-unix (macos-15, darwin, arm64)", "failure", failing=["Security audits"])])
expect("Security audits never retries", decision(result) == "stop" and "gate" in result["reason"], result)
for gate in ("Windows Defender scan", "ClamAV scan (Linux)", "Old-glibc compatibility"):
    code, result, _ = decide(GREEN + [job("smoke / smoke-windows (windows-latest, amd64)", "failure", failing=[gate])])
    expect(f"gate '{gate}' never retries", decision(result) == "stop", result)

# Real shape 3: the same suite step on two legs is deterministic, even across job families...
SMOKE_STEP = "Smoke test (shared wrapper)"
UNIX = "smoke / smoke-unix (ubuntu-latest, linux, amd64)"
code, result, _ = decide(GREEN + [
    job(UNIX, "failure", failing=[SMOKE_STEP]),
    job("smoke / smoke-windows (windows-latest, amd64)", "failure", failing=[SMOKE_STEP]),
])
expect("same step on two legs stops", decision(result) == "stop" and "deterministic" in result["reason"], result)
code, result, _ = decide(GREEN + [job(UNIX, "failure", failing=[SMOKE_STEP])])
expect("same step on one leg reruns", decision(result) == "rerun", result)
# ...and so is the same leg failing the same way on the previous attempt.
code, result, _ = decide(GREEN + [job(UNIX, "failure", failing=[SMOKE_STEP])],
                         previous=GREEN + [job(UNIX, "failure", failing=[SMOKE_STEP])], run_attempt=2)
expect("same failure on two attempts stops", decision(result) == "stop" and "same way on attempt 1" in result["reason"], result)
code, result, _ = decide(GREEN + [job(UNIX, "failure", failing=[SMOKE_STEP])],
                         previous=GREEN + [SOAK_ARM], run_attempt=2)
expect("a different failure on the previous attempt still reruns", decision(result) == "rerun", result)

# Infra steps and a lost runner rerun, and are not labelled as measurement.
code, result, _ = decide(GREEN + [
    job("test / test-unix (ubuntu-latest)", "failure", failing=["Run actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1"]),
    job("build / build-unix (ubuntu-latest, linux, amd64)", "failure", failing=["Install deps (Ubuntu)"]),
    {"name": "soak / soak-quick-windows", "conclusion": "failure", "steps": [{"name": "Set up job", "conclusion": "success"}]},
    {"name": "soak / soak-quick", "conclusion": "failure", "steps": None},
    {"name": "soak / soak-quick-linux-portable", "conclusion": "failure"},
])
expect("infra failures and lost runners rerun", decision(result) == "rerun" and result["measurement"] == [] and len(result["infra"]) == 5, result)

# A test leg killed by infra also fails the shard-completeness summary: derived, not a gate.
code, result, _ = decide(GREEN + [
    {"name": "test / test-windows (windows-latest, 2/4)", "conclusion": "failure", "steps": None},
    job("test / shard-completeness", "failure", failing=["Verify cross-shard union per leg"]),
])
expect("shard-completeness next to a failed test leg is derived", decision(result) == "rerun", result)
code, result, _ = decide(GREEN + [job("test / shard-completeness", "failure", failing=["Verify cross-shard union per leg"])])
expect("shard-completeness failing alone stops", decision(result) == "stop", result)

# The plan: collecting state from npm, PyPI and GitHub is infra; the plan itself is not.
code, result, _ = decide([job("plan", "failure", failing=["Collect release state"])])
expect("plan's state collection reruns", decision(result) == "rerun", result)
code, result, _ = decide([job("plan", "failure", failing=["Plan"])])
expect("a refusing plan stops", decision(result) == "stop", result)

# Never-retry families, whatever the step (incl. a rejected approval: publish-registries fails).
for name in ("build / select-package", "verify", "package-registries", "publish-registries", "release-draft",
             "lint / lint", "security / security-static", "codeql / analyze (c-cpp)", "preflight",
             "reconcile", "test / shard-completeness"):
    code, result, _ = decide([job(name, "failure", failing=["Set up job"])])
    expect(f"'{name}' never retries", decision(result) == "stop" and "never retried" in result["reason"], result)

# memwaste: its lanes are never retried, but a failed infrastructure step produced no
# measurement and reruns. Real shape (release run 48639580923, 2026-12-10): a runner with an
# empty ubuntu.sources (actions/runner-images#15501) failed "Install deps" in
# memwaste / scaling-linux and "Install deps (Ubuntu)" in one test shard, Homebrew timed out
# in "Install ccache (macOS)", and shard-completeness failed as their summary.
code, result, _ = decide(GREEN + [
    job("memwaste / scaling-linux", "failure", failing=["Install deps"]),
    job("test / test-unix (ubuntu-latest, gcc, g++, 3/3)", "failure", failing=["Install deps (Ubuntu)"]),
    job("test / test-unix (macos-15-intel, cc, c++, 1/1)", "failure", failing=["Install ccache (macOS)"]),
    job("test / shard-completeness", "failure", failing=["Verify cross-shard union per leg"]),
])
expect("memwaste infra failure with test infra failures reruns",
       decision(result) == "rerun" and result["measurement"] == [] and len(result["infra"]) == 3
       and {"job": "memwaste / scaling-linux", "step": "Install deps"} in result["infra"], result)
for step in ("Install deps", "Set up job", "Run actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1"):
    code, result, _ = decide(GREEN + [job("memwaste / event-linux", "failure", failing=[step])])
    expect(f"memwaste infra step '{step}' reruns", decision(result) == "rerun" and result["infra"] == [
        {"job": "memwaste / event-linux", "step": step}], result)
for step in ("Event lane on this repository", "CPU scaling lane (src/ at 2x against 4x)",
             "Access lane on this repository", "Ratchet (report-only)", "Upload report"):
    code, result, _ = decide(GREEN + [job("memwaste / scaling-linux", "failure", failing=[step])])
    expect(f"memwaste step '{step}' never retries", decision(result) == "stop" and "never retried" in result["reason"], result)
code, result, _ = decide(GREEN + [{"name": "memwaste / event-macos", "conclusion": "failure", "steps": None}])
expect("memwaste without a failing step (the lane may have taken the runner down) stops",
       decision(result) == "stop" and "never retried" in result["reason"], result)
code, result, _ = decide(GREEN + [job("memwaste / scaling-linux", "failure", failing=["Install deps"])],
                         previous=GREEN + [job("memwaste / scaling-linux", "failure", failing=["Install deps"])],
                         run_attempt=2)
expect("memwaste infra failing the same way twice stops", decision(result) == "stop" and "same way" in result["reason"], result)
# The exception is memwaste only: lint, security and CodeQL stay never retried at any step.
for name in ("lint / lint", "security / security-static", "codeql / analyze (c-cpp)"):
    code, result, _ = decide(GREEN + [job(name, "failure", failing=["Install deps"])])
    expect(f"'{name}' infra step still never retries", decision(result) == "stop" and "never retried" in result["reason"], result)

# A compile step is not on the allowlist: stop.
code, result, _ = decide(GREEN + [job("build / build-unix (ubuntu-latest, linux, amd64)", "failure", failing=["Build release binary with UI"])])
expect("unknown step stops (fail closed)", decision(result) == "stop" and "allowlist" in result["reason"], result)

# Attempt cap: the first run plus two reruns.
code, result, _ = decide(GREEN + [SOAK_ARM], run_attempt=2)
expect("attempt 2 still reruns", decision(result) == "rerun", result)
code, result, _ = decide(GREEN + [SOAK_ARM], run_attempt=3)
expect("attempt 3 is the last", decision(result) == "stop", result)

# Already published: nothing to retry.
code, result, _ = decide(GREEN + [job("publish-final"), job("memwaste / event-linux", "failure", failing=["Event lane on this repository"])])
expect("published run is not retried", decision(result) == "stop" and "already published" in result["reason"], result)

# Trust: scheduled and dispatched runs of this workflow on main, nothing else.
code, result, _ = decide(GREEN + [SOAK_ARM], event="workflow_dispatch")
expect("a dispatched run on main is retried", decision(result) == "rerun", result)
for label, overrides in (
    ("a push-triggered run", {"event": "push"}),
    ("another branch", {"head_branch": "feature"}),
    ("another workflow file named Release", {"path": ".github/workflows/evil.yml"}),
    ("a fork", {"repository": "someone/codebase-memory-mcp"}),
    ("a cancelled run", {"conclusion": "cancelled"}),
):
    code, result, _ = decide(GREEN + [SOAK_ARM], **overrides)
    expect(f"{label} is never retried", decision(result) == "stop", result)

# Malformed input is refused, not guessed around.
for label, overrides, jobs in (
    ("run without an attempt", {"run_attempt": None}, GREEN + [SOAK_ARM]),
    ("jobs that are not a list", {}, {"jobs": []}),
    ("a job without a name", {}, [{"conclusion": "failure", "steps": []}]),
    ("steps that are not a list", {}, [{"name": "soak / soak-quick", "conclusion": "failure", "steps": "x"}]),
):
    code, result, err = decide(jobs, **overrides)
    refused = code == 1 and result is None and "release-retry-decide:" in err and "Traceback" not in err
    expect(f"{label} is refused", refused, f"{code} {err.strip()[-200:]}")

if failures:
    print("FAIL: release retry policy contract", file=sys.stderr)
    for failure in failures:
        print(f"  - {failure}", file=sys.stderr)
    sys.exit(1)
print("release retry policy contract: OK")
PY
