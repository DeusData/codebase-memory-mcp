#!/usr/bin/env bash
# Contract: scripts/ci/rc-retry-decide.py decides whether a red scheduled
# release-candidate run gets another attempt, and it fails CLOSED.
#
# The fixtures are shaped on real release runs:
#   - two runs failed only `soak / soak-quick-windows-arm64` in "Soak legs":
#     a single-leg suite failure, retried as MEASUREMENT and labelled;
#   - one run failed "Security audits" on eleven smoke legs: a gate, never
#     retried;
#   - one run failed "Smoke test (shared wrapper)" on all twelve smoke legs:
#     the same step on several legs is deterministic, never retried.
# Pinned besides: the attempt cap, the trust checks a workflow_run trigger
# needs (it matches workflows by NAME), never-retry job families, infra steps,
# a lost runner, and that an unknown step stops instead of retrying.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DECIDE="$ROOT/scripts/ci/rc-retry-decide.py"
[ -f "$DECIDE" ] || { echo "FAIL: $DECIDE not found" >&2; exit 2; }
FIX="$(mktemp -d "${TMPDIR:-/tmp}/cbm-rc-retry.XXXXXX")"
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


GREEN = [job("preflight"), job("build / select-package"), job("release-draft"), job("verify")]


def decide(jobs, **run_overrides):
    run = dict(RUN, **run_overrides)
    (fix / "run.json").write_text(json.dumps(run))
    (fix / "jobs.json").write_text(json.dumps(jobs))
    proc = subprocess.run(
        [sys.executable, "-I", script, "--run-file", str(fix / "run.json"), "--jobs-file", str(fix / "jobs.json")],
        capture_output=True, text=True,
    )
    result = json.loads(proc.stdout) if proc.returncode == 0 else None
    return proc.returncode, result, proc.stderr


def expect(label, condition, detail=""):
    if not condition:
        failures.append(f"{label}: {detail}")


def decision(result):
    return result["decision"] if result else None


SOAK_ARM = job("soak / soak-quick-windows-arm64", "failure", failing=["Soak legs (quick,query-leak, 10 min each)"])

# Real shape 1: a single-leg soak failure is retried as measurement.
code, result, err = decide(GREEN + [SOAK_ARM])
expect("single-leg soak failure reruns", code == 0 and decision(result) == "rerun", f"{code} {result} {err}")
expect("it is labelled as measurement", result and result["measurement"] == [
    {"job": "soak / soak-quick-windows-arm64", "step": "Soak legs (quick,query-leak, 10 min each)"}], result)

# Real shape 2: a gate step is never retried.
code, result, _ = decide(GREEN + [job("smoke / smoke-unix (macos-15, darwin, arm64)", "failure", failing=["Security audits"])])
expect("Security audits never retries", decision(result) == "stop" and "gate" in result["reason"], result)
for gate in ("Windows Defender scan", "ClamAV scan (Linux)", "Old-glibc compatibility"):
    code, result, _ = decide(GREEN + [job("smoke / smoke-windows (windows-latest, amd64)", "failure", failing=[gate])])
    expect(f"gate '{gate}' never retries", decision(result) == "stop", result)

# Real shape 3: the same suite step on two legs is deterministic, even across job families.
SMOKE_STEP = "Smoke test (shared wrapper)"
code, result, _ = decide(GREEN + [
    job("smoke / smoke-unix (ubuntu-latest, linux, amd64)", "failure", failing=[SMOKE_STEP]),
    job("smoke / smoke-windows (windows-latest, amd64)", "failure", failing=[SMOKE_STEP]),
])
expect("same step on two legs stops", decision(result) == "stop" and "deterministic" in result["reason"], result)
code, result, _ = decide(GREEN + [job("smoke / smoke-unix (ubuntu-latest, linux, amd64)", "failure", failing=[SMOKE_STEP])])
expect("same step on one leg reruns", decision(result) == "rerun", result)

# Infra steps and a lost runner rerun, and are not labelled as measurement.
code, result, _ = decide(GREEN + [
    job("test / test-unix (ubuntu-latest)", "failure", failing=["Run actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1"]),
    job("build / build-unix (ubuntu-latest, linux, amd64)", "failure", failing=["Install deps (Ubuntu)"]),
    {"name": "soak / soak-quick-windows", "conclusion": "failure", "steps": [{"name": "Set up job", "conclusion": "success"}]},
])
expect("infra failures rerun", decision(result) == "rerun" and result["measurement"] == [] and len(result["infra"]) == 3, result)

# Never-retry families, whatever the step.
for name in ("build / select-package", "verify", "publish-registries", "release-draft", "lint / lint",
             "security / security-static", "codeql / analyze (c-cpp)", "plan", "preflight",
             "memwaste / event-linux", "test / shard-completeness"):
    code, result, _ = decide([job(name, "failure", failing=["Set up job"])])
    expect(f"'{name}' never retries", decision(result) == "stop" and "never retried" in result["reason"], result)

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

# Trust checks.
for label, overrides in (
    ("a dispatch", {"event": "workflow_dispatch"}),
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
    ("a job without steps", {}, [{"name": "soak / soak-quick", "conclusion": "failure"}]),
):
    code, result, err = decide(jobs, **overrides)
    refused = code == 1 and result is None and "rc-retry-decide:" in err and "Traceback" not in err
    expect(f"{label} is refused", refused, f"{code} {err.strip()[-200:]}")

if failures:
    print("FAIL: rc-retry policy contract", file=sys.stderr)
    for failure in failures:
        print(f"  - {failure}", file=sys.stderr)
    sys.exit(1)
print("rc-retry policy contract: OK")
PY
