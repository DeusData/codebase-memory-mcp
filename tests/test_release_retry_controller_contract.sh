#!/usr/bin/env bash
# Contract: scripts/ci/release-retry.py, one pass of the Release retry
# controller, against an in-memory GitHub (no network, no gh, no PATH shim).
#
# Pinned:
#   1. a retryable failure of the NEWEST Release run is rerun, then recorded
#      with a hidden marker; the tracking issue is created once and reused;
#   2. an attempt already recorded BY THE BOT is left alone; the same marker
#      posted by anyone else does not count (it must not suppress a retry);
#   3. a rerun bypasses `plan`, so a run with a newer Release run behind it is
#      not rerun (it could reuse that run's version or publish behind it): it
#      is recorded as stopped; while another run is active the decision is
#      deferred, not recorded;
#   4. a stopped run is settled by the reconcile step only while no Release
#      run is active;
#   5. the previous attempt reaches the policy: the same failure twice stops;
#   6. one run's API error does not stop the pass and is a warning; any other
#      error makes the pass fail; a dry run changes nothing; runs older than
#      the seven-day window are ignored.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CONTROLLER="$ROOT/scripts/ci/release-retry.py"
[ -f "$CONTROLLER" ] || { echo "FAIL: $CONTROLLER not found" >&2; exit 2; }

python3 - "$CONTROLLER" <<'PY'
import copy
import datetime as dt
import importlib.util
import pathlib
import sys

path = pathlib.Path(sys.argv[1])
sys.path.insert(0, str(path.parent))
spec = importlib.util.spec_from_file_location("release_retry", path)
rr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rr)
failures = []
TODAY = dt.date(2026, 12, 10)
BOT = "github-actions[bot]"


def expect(label, condition, detail=""):
    if not condition:
        failures.append(f"{label}: {detail}")


def run(run_id, created, status="completed", conclusion="failure", attempt=1, event="schedule"):
    return {"id": run_id, "created_at": created, "status": status, "conclusion": conclusion,
            "run_attempt": attempt, "event": event, "head_branch": "main",
            "path": ".github/workflows/release.yml",
            "repository": {"full_name": "DeusData/codebase-memory-mcp"},
            "html_url": f"https://example.invalid/runs/{run_id}"}


def job(name, conclusion="success", failing=()):
    steps = [{"name": "Set up job", "conclusion": "success"}]
    steps += [{"name": s, "conclusion": "failure"} for s in failing]
    return {"name": name, "conclusion": conclusion, "steps": steps}


GREEN = [job("plan"), job("verify")]
FLAKY = GREEN + [job("soak / soak-quick-windows-arm64", "failure", failing=["Soak legs (quick,query-leak, 10 min each)"])]
GATE = GREEN + [job("smoke / smoke-unix (ubuntu-latest, linux, amd64)", "failure", failing=["Security audits"])]


class FakeGitHub:
    repo = "DeusData/codebase-memory-mcp"

    def __init__(self, runs, jobs, issues=(), comments=None):
        self.runs = runs
        self.jobs = jobs                    # (run id, attempt) -> jobs
        self.issues = list(issues)
        self.comments = comments or {}
        self.calls = []
        self.broken = set()                 # run ids whose jobs endpoint fails

    def release_runs(self):
        return copy.deepcopy(self.runs)

    def attempt_jobs(self, run_id, attempt):
        if run_id in self.broken:
            raise rr.ReleaseApiError("HTTP 502")
        return copy.deepcopy(self.jobs[(run_id, attempt)])

    def rerun_failed(self, run_id):
        self.calls.append(("rerun", run_id))

    def bot_issues(self):
        return copy.deepcopy(self.issues)

    def create_issue(self, title, body):
        number = 100 + len(self.issues)
        self.issues.append({"number": number, "title": title, "user": {"login": BOT}})
        self.calls.append(("create_issue", title))
        return number

    def issue_comments(self, number):
        return copy.deepcopy(self.comments.get(number, []))

    def comment(self, number, body):
        self.comments.setdefault(number, []).append({"user": {"login": BOT}, "body": body})
        self.calls.append(("comment", number, body.splitlines()[0], body))


def controller(gh, dry_run=False):
    settled = []

    def settle(gh_, registries, dry_run=False):
        settled.append(dry_run)
        return ["- `v0.12.2-rc.4`: draft and tag deleted (draft that no registry serves)"]

    c = rr.Controller(gh, registries=None, today=TODAY, dry_run=dry_run, settle=settle, log=lambda *_: None)
    return c, settled


# 1. the newest run, flaky, nothing active: rerun, then record; issue created once.
gh = FakeGitHub([run(7, "2026-12-09T20:20:00Z")], {(7, 1): FLAKY})
c, settled = controller(gh)
errors = c.run_pass()
expect("pass succeeds", errors == [], errors)
expect("flaky newest run is rerun", ("rerun", 7) in gh.calls, gh.calls)
expect("rerun BEFORE the record (a failed rerun is retried next pass)",
       [k[0] for k in gh.calls if k[0] in ("rerun", "comment")] == ["rerun", "comment"], gh.calls)
expect("record carries the marker", any(k[0] == "comment" and k[2] == "<!-- release-run:7:1 -->" for k in gh.calls), gh.calls)
expect("tracking issue created once", [k for k in gh.calls if k[0] == "create_issue"] == [("create_issue", "Release run retries")], gh.calls)

# 2. the same pass again: already recorded by the bot -> nothing new, issue reused.
gh.calls.clear()
c, _ = controller(gh)
c.run_pass()
expect("an attempt recorded by the bot is left alone", gh.calls == [], gh.calls)

# ...but a marker forged by someone else does not count.
gh = FakeGitHub([run(7, "2026-12-09T20:20:00Z")], {(7, 1): FLAKY},
                issues=[{"number": 5, "title": "Release run retries", "user": {"login": BOT}}],
                comments={5: [{"user": {"login": "mallory"}, "body": "<!-- release-run:7:1 -->"}]})
c, _ = controller(gh)
c.run_pass()
expect("a forged marker does not suppress the retry", ("rerun", 7) in gh.calls, gh.calls)
expect("the existing bot issue is reused", not any(k[0] == "create_issue" for k in gh.calls), gh.calls)

# A look-alike issue opened by someone else is not used.
gh = FakeGitHub([run(7, "2026-12-09T20:20:00Z")], {(7, 1): FLAKY},
                issues=[{"number": 6, "title": "Release run retries", "user": {"login": "mallory"}}])
c, _ = controller(gh)
c.run_pass()
expect("an issue by someone else is not the tracking issue", any(k[0] == "create_issue" for k in gh.calls), gh.calls)

# 3. a newer run exists -> no rerun, recorded as stopped.
gh = FakeGitHub([run(8, "2026-12-09T21:00:00Z", conclusion="success"), run(7, "2026-12-09T20:20:00Z")], {(7, 1): FLAKY})
c, _ = controller(gh)
c.run_pass()
expect("an older run is not rerun", ("rerun", 7) not in gh.calls, gh.calls)
expect("...and recorded as stopped", any(k[0] == "comment" and "newer Release run" in k[3] for k in gh.calls), gh.calls)

# ...another run active (an older one still running) -> deferred, nothing recorded.
gh = FakeGitHub([run(7, "2026-12-09T20:20:00Z"), run(6, "2026-12-09T19:00:00Z", status="in_progress", conclusion=None)],
                {(7, 1): FLAKY})
c, _ = controller(gh)
c.run_pass()
expect("an active run defers the decision", not any(k[0] in ("rerun", "comment") for k in gh.calls), gh.calls)

# 4. a gate failure stops; settled only while nothing is active.
gh = FakeGitHub([run(7, "2026-12-09T20:20:00Z")], {(7, 1): GATE})
c, settled = controller(gh)
c.run_pass()
expect("a gate failure is not rerun", ("rerun", 7) not in gh.calls, gh.calls)
expect("a stopped run is settled", settled == [False], settled)
expect("the settle summary is recorded", any(k[0] == "comment" and "draft and tag deleted" in k[3] for k in gh.calls), gh.calls)
gh = FakeGitHub([run(7, "2026-12-09T20:20:00Z"), run(9, "2026-12-09T23:00:00Z", status="waiting", conclusion=None, event="workflow_dispatch")],
                {(7, 1): GATE})
c, settled = controller(gh)
c.run_pass()
expect("no settling while a run is active", settled == [], settled)
expect("...but the stop is still recorded", any(k[0] == "comment" and "Not settled now" in k[3] for k in gh.calls), gh.calls)

# 5. the previous attempt reaches the policy.
gh = FakeGitHub([run(7, "2026-12-09T20:20:00Z", attempt=2)], {(7, 2): FLAKY, (7, 1): FLAKY})
c, _ = controller(gh)
c.run_pass()
expect("the same failure on two attempts is not rerun", ("rerun", 7) not in gh.calls, gh.calls)

# A dispatched (stable) run is retried too.
gh = FakeGitHub([run(7, "2026-12-09T20:20:00Z", event="workflow_dispatch")], {(7, 1): FLAKY})
c, _ = controller(gh)
c.run_pass()
expect("a dispatched run is retried", ("rerun", 7) in gh.calls, gh.calls)

# 6. error isolation, window, dry run.
gh = FakeGitHub([run(7, "2026-12-09T20:20:00Z"), run(3, "2026-12-08T20:20:00Z")], {(7, 1): FLAKY, (3, 1): GATE})
gh.broken = {7}
c, _ = controller(gh)
errors = c.run_pass()
expect("an API error is a warning, not an error", errors == [] and len(c.transient) == 1, (errors, c.transient))
expect("...and the other run is still handled", any(k[0] == "comment" and "release-run:3:1" in k[2] for k in gh.calls), gh.calls)

gh = FakeGitHub([run(7, "2026-12-09T20:20:00Z")], {(7, 1): [{"conclusion": "failure", "steps": []}]})
c, _ = controller(gh)
errors = c.run_pass()
expect("malformed data fails the pass", len(errors) == 1, errors)

gh = FakeGitHub([run(7, "2026-12-01T20:20:00Z")], {(7, 1): FLAKY})
c, _ = controller(gh)
c.run_pass()
expect("runs older than seven days are ignored", gh.calls == [], gh.calls)

gh = FakeGitHub([run(7, "2026-12-09T20:20:00Z")], {(7, 1): FLAKY})
c, _ = controller(gh, dry_run=True)
c.run_pass()
expect("a dry run changes nothing", gh.calls == [], gh.calls)

if failures:
    print("FAIL: release retry controller contract", file=sys.stderr)
    for failure in failures:
        print(f"  - {failure}", file=sys.stderr)
    sys.exit(1)
print("release retry controller contract: OK")
PY
