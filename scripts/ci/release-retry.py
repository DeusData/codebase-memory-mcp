#!/usr/bin/env python3
"""One pass of the Release retry controller (.github/workflows/release-retry.yml).

For every Release run of the last seven days whose latest attempt failed
(scheduled release candidates and dispatched runs alike),
scripts/ci/release-retry-decide.py decides from the jobs of that attempt and
the attempt before:

  rerun  -> `gh run rerun --failed`, then recorded on the tracking issue;
  stop   -> recorded once; when no Release run is active, the reconcile step
            (scripts/ci/rc-reconcile.py) settles what the run left behind.

A rerun bypasses `plan`, which planned the version for the first attempt, so
it is allowed only for the NEWEST Release run and only while no other Release
run is active. An older run could otherwise reuse a version a newer run took,
or publish a release candidate behind a stable that shipped in between. While
another run is active the decision is deferred to a later pass, not recorded.

Each record carries a hidden marker <!-- release-run:ID:ATTEMPT -->. Only
markers written by github-actions[bot] count: anyone can comment on a public
issue, and a forged marker must not be able to suppress a retry.

Errors are isolated per run: one run whose data cannot be read does not stop
the others. A GitHub API error (the jobs endpoint answers HTTP 502 now and
then) is reported as a warning, since the next hourly pass reads it again; any
other error turns the pass red at the end, so a defect is visible.

Why a scheduled pass and not a workflow_run trigger: a rerun started with the
workflow token most likely fires no workflow_run event when it completes
(events caused by that token do not start workflows), so attempts two and
three would never be judged; and workflow_run matches workflows by NAME.

Contract: tests/test_release_retry_controller_contract.sh.
"""

import argparse
import datetime as dt
import importlib.util
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from release_github import GitHub, Registries, ReleaseApiError  # noqa: E402


def _load(name, filename):
    spec = importlib.util.spec_from_file_location(name, HERE / filename)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


decide_module = _load("release_retry_decide", "release-retry-decide.py")
reconcile_module = _load("rc_reconcile", "rc-reconcile.py")

TITLE = "Release run retries"
BOT = "github-actions[bot]"
WINDOW_DAYS = 7
ISSUE_BODY = (
    "Automated log of failed Release runs: automatic retries, passes on retry, and what was "
    "settled after a run that was not retried. Written by `.github/workflows/release-retry.yml`; "
    "the retry policy is `scripts/ci/release-retry-decide.py`."
)


class Controller:
    def __init__(self, gh, registries, today, dry_run=False, settle=None, decide=None, log=print):
        self.gh = gh
        self.registries = registries
        self.today = today
        self.dry_run = dry_run
        self.settle = settle or reconcile_module.settle
        self.decide = decide or decide_module.decide
        self.log = log
        self._issue = None
        self.transient = []

    # ── the tracking issue ────────────────────────────────────────
    def issue(self):
        if self._issue is None:
            mine = [i for i in self.gh.bot_issues()
                    if i.get("title") == TITLE and "pull_request" not in i and i.get("user", {}).get("login") == BOT]
            if mine:
                self._issue = mine[0]["number"]
            elif self.dry_run:
                self._issue = 0
            else:
                self._issue = self.gh.create_issue(TITLE, ISSUE_BODY)
        return self._issue

    def recorded(self, marker):
        number = self.issue()
        if not number:
            return False
        return any(c.get("user", {}).get("login") == BOT and marker in (c.get("body") or "")
                   for c in self.gh.issue_comments(number))

    def record(self, body):
        if self.dry_run:
            self.log(f"DRY-RUN: comment: {body.splitlines()[1] if len(body.splitlines()) > 1 else body}")
        else:
            self.gh.comment(self.issue(), body)

    # ── one pass ──────────────────────────────────────────────────
    def run_pass(self):
        runs = self.gh.release_runs()
        since = (self.today - dt.timedelta(days=WINDOW_DAYS)).isoformat()
        failed = [r for r in runs if r.get("status") == "completed" and r.get("conclusion") == "failure"
                  and r.get("created_at", "") >= since]
        self.log(f"failed Release runs since {since}: {len(failed)}")
        errors, transient = [], []
        for run in failed:
            try:
                self.log(f"run {run['id']}: {self.handle(run, runs)}")
            except ReleaseApiError as exc:
                # GitHub answers HTTP 502 for this endpoint now and then; the
                # next hourly pass reads it again. Reported, not a red run.
                transient.append(f"run {run.get('id')}: {exc}")
                self.log(f"run {run.get('id')}: API error, next pass retries: {exc}")
            except (decide_module.DecideError, reconcile_module.ReconcileError,
                    KeyError, TypeError, ValueError) as exc:
                errors.append(f"run {run.get('id')}: {exc}")
                self.log(f"run {run.get('id')}: ERROR {exc}")
        self.transient = transient
        return errors

    def handle(self, run, runs):
        run_id, attempt = run["id"], run["run_attempt"]
        meta = {
            "event": run["event"], "head_branch": run["head_branch"], "path": run["path"],
            "repository": run["repository"]["full_name"], "run_attempt": attempt,
            "conclusion": run["conclusion"],
        }
        jobs = self.gh.attempt_jobs(run_id, attempt)
        previous = self.gh.attempt_jobs(run_id, attempt - 1) if attempt > 1 else None
        result = self.decide(meta, jobs, previous)

        marker = f"<!-- release-run:{run_id}:{attempt} -->"
        if self.recorded(marker):
            return "already handled"

        others_active = [r for r in runs if r["id"] != run_id and r.get("status") != "completed"]
        if result["decision"] == "rerun":
            newer = [r for r in runs if r["id"] != run_id and r.get("created_at", "") > run.get("created_at", "")]
            if newer:
                result = dict(result, decision="stop", reason=(
                    f"a newer Release run exists (run {newer[0]['id']}); retrying this one could reuse a "
                    "version that run took or publish behind it"))
            elif others_active:
                return "deferred: another Release run is active"

        url = run.get("html_url", f"https://github.com/{self.gh.repo}/actions/runs/{run_id}")
        failed = "\n".join(f"- `{item['job']}` in `{item['step']}`"
                           for item in result.get("measurement", []) + result.get("infra", []))
        if result["decision"] == "rerun":
            if self.dry_run:
                self.log(f"DRY-RUN: rerun failed jobs of run {run_id}")
            else:
                self.gh.rerun_failed(run_id)
            self.record(f"{marker}\n**Retrying** [run {run_id}]({url}): attempt {attempt} failed; "
                        f"starting attempt {attempt + 1} ({result['reason']}).\n{failed}\n\n"
                        "If a later attempt goes green, its release notes say *passed on retry* and name these jobs.")
            return "rerun"

        if others_active:
            settled = "Not settled now: another Release run is active; the next release candidate run settles it."
        else:
            summary = self.settle(self.gh, self.registries, dry_run=self.dry_run)
            settled = "\n".join(summary) if summary else "Nothing left to settle."
        self.record(f"{marker}\n**Not retried** [run {run_id}]({url}), attempt {attempt}: "
                    f"{result['reason']}.\n\n{settled}")
        return f"stop ({result['reason']})"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY"))
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if not args.repo:
        print("release-retry: --repo or GITHUB_REPOSITORY is required", file=sys.stderr)
        return 2
    controller = Controller(GitHub(args.repo), Registries(), dt.datetime.now(dt.timezone.utc).date(),
                            dry_run=args.dry_run)
    try:
        errors = controller.run_pass()
    except ReleaseApiError as exc:
        print(f"release-retry: {exc}", file=sys.stderr)
        return 1
    for warning in controller.transient:
        print(f"::warning title=Release retry::{warning}")
    for error in errors:
        print(f"::error title=Release retry::{error}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
