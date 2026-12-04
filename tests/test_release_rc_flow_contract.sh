#!/usr/bin/env bash
# Contract: the release-candidate flow's security properties, as wired in the
# workflows. Each one is a way an edit could quietly widen what an unattended
# run can publish:
#   1. no long-lived registry credential is referenced by any workflow: npm and
#      PyPI are reached by OIDC trusted publishing only;
#   2. publish-registries runs in the environment `plan` derived from the
#      version's shape, and asserts that shape before anything else;
#   3. every job that reads a plan output needs `plan` DIRECTLY (a job sees
#      only the outputs of jobs it needs; anything else reads as empty);
#   4. the dispatch input is read by `plan` alone; everything else uses the
#      planned version;
#   5. the pkg/go tag is pushed only in publish-final, after the un-draft, and
#      never forced;
#   6. the npm CLI and the PyPI publish action are pinned exactly;
#   7. the retry controller is scheduled (no workflow_run, which matches by
#      NAME) and does nothing unless RC_SCHEDULE is on;
#   8. every step name the retry policy allowlists exists in the workflows, so
#      renaming a step cannot silently drop retry coverage.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
[ -f "$ROOT/.github/workflows/release.yml" ] || { echo "FAIL: release.yml not found" >&2; exit 2; }

python3 - "$ROOT" <<'PY'
import importlib.util
import pathlib
import re
import sys

root = pathlib.Path(sys.argv[1])
workflows = root / ".github" / "workflows"
release = (workflows / "release.yml").read_text()
retry = (workflows / "rc-retry.yml").read_text()
failures = []


def jobs_of(text):
    """Top-level job blocks: two-space-indented keys below `jobs:`."""
    body = text.split("\njobs:\n", 1)[1]
    blocks, name, current = {}, None, []
    for line in body.splitlines():
        m = re.match(r"^  ([A-Za-z0-9_-]+):\s*$", line)
        if m:
            if name:
                blocks[name] = "\n".join(current)
            name, current = m.group(1), []
        elif name:
            current.append(line)
    if name:
        blocks[name] = "\n".join(current)
    return blocks


def needs_of(block):
    m = re.search(r"^    needs:\s*\[?([^\]\n]*)\]?\s*$", block, re.M)
    return {d.strip() for d in m.group(1).split(",")} if m else set()


jobs = jobs_of(release)

# 1. no registry credential anywhere
for path in sorted(workflows.glob("*.yml")):
    text = path.read_text()
    for secret in ("NPM_TOKEN", "PYPI_TOKEN", "NODE_AUTH_TOKEN:", "TWINE_PASSWORD"):
        for line in text.splitlines():
            if secret in line and not line.strip().startswith("#"):
                failures.append(f"{path.name}: references {secret.rstrip(':')} ({line.strip()})")

# 2. the publish job's environment and its first check
pub = jobs.get("publish-registries", "")
if "environment: ${{ needs.plan.outputs.environment }}" not in pub:
    failures.append("publish-registries: must run in environment ${{ needs.plan.outputs.environment }}")
steps = re.findall(r"^      - name: (.+)$", pub, re.M)
if not steps or steps[0] != "Assert the environment matches the version shape":
    failures.append(f"publish-registries: first named step must assert the environment, got {steps[:1]}")
if "id-token: write" not in pub:
    failures.append("publish-registries: needs id-token: write for trusted publishing")
plan_script = (root / "scripts/ci/release-plan.py").read_text()
if '"environment": "rc" if is_rc else "release"' not in plan_script:
    failures.append("release-plan.py: the environment must follow the version shape")

# 3. direct needs for every plan reader
for name, block in jobs.items():
    if name != "plan" and "needs.plan." in block and "plan" not in needs_of(block):
        failures.append(f"{name}: reads needs.plan.* but does not list plan in needs")

# 4. the dispatch input is plan's alone
for name, block in jobs.items():
    if name != "plan" and "inputs.version" in block:
        failures.append(f"{name}: reads inputs.version; use needs.plan.outputs.version")

# 5. the Go wrapper tag
final = jobs.get("publish-final", "")
for name, block in jobs.items():
    if name == "publish-final":
        continue
    for line in block.splitlines():
        if not line.strip().startswith("#") and "git push" in line and "pkg/go" in line:
            failures.append(f"{name}: pushes a pkg/go tag; only publish-final may, after the un-draft")
undraft = final.find("--draft=false")
go_push = final.find('git push origin "refs/tags/pkg/go/')
if undraft < 0 or go_push < 0 or go_push < undraft:
    failures.append("publish-final: must push refs/tags/pkg/go/<v> AFTER the un-draft step")
if re.search(r"git push[^\n]*pkg/go[^\n]*--force|git push[^\n]*--force[^\n]*pkg/go", release):
    failures.append("release.yml: a pkg/go tag must never be force-pushed")

# 6. pins
if not re.search(r"npm install -g npm@\d+\.\d+\.\d+\s*$", pub, re.M):
    failures.append("publish-registries: the npm CLI must be pinned to an exact version")
if not re.search(r"uses: pypa/gh-action-pypi-publish@[0-9a-f]{40} ", pub):
    failures.append("publish-registries: pypa/gh-action-pypi-publish must be pinned by commit SHA")
if "skip-existing: true" not in pub:
    failures.append("publish-registries: PyPI upload must keep skip-existing for idempotent re-runs")

# Schedule wiring
if not re.search(r"^  schedule:\n    - cron: ", release, re.M):
    failures.append("release.yml: the RC schedule trigger is missing")
if "RC_SCHEDULE: ${{ vars.RC_SCHEDULE }}" not in jobs.get("plan", ""):
    failures.append("plan: must read the RC_SCHEDULE switch")

# 7. the retry controller's trigger
if "workflow_run" in retry:
    failures.append("rc-retry.yml: must not use workflow_run (matches workflows by name)")
if not re.search(r"^  schedule:\n    - cron: ", retry, re.M):
    failures.append("rc-retry.yml: must run on a schedule")
if "vars.RC_SCHEDULE == 'on'" not in retry:
    failures.append("rc-retry.yml: must do nothing unless RC_SCHEDULE is on")

# 8. the retry allowlist names exist
spec = importlib.util.spec_from_file_location("decide", root / "scripts/ci/rc-retry-decide.py")
decide = importlib.util.module_from_spec(spec)
spec.loader.exec_module(decide)
step_names = set()
for path in workflows.glob("*.yml"):
    step_names.update(m.strip().strip("'\"") for m in re.findall(r"^\s+- name: (.+)$", path.read_text(), re.M))
GITHUB_GENERATED = {"Set up job"}  # created by the runner, never written in YAML
for name in sorted((decide.INFRA_STEPS | decide.GATE_STEPS) - GITHUB_GENERATED):
    if name not in step_names:
        failures.append(f"retry policy names step '{name}', which no workflow defines")
for prefix in decide.GATE_STEP_PREFIXES:
    if not any(s.startswith(prefix) for s in step_names):
        failures.append(f"retry policy gate prefix '{prefix}' matches no workflow step")
for family, names in decide.MEASUREMENT_STEPS.items():
    for name in names:
        if not any(s == name or s.startswith(name + " ") for s in step_names):
            failures.append(f"retry policy measurement step '{name}' ({family}) matches no workflow step")

if failures:
    print("FAIL: release-candidate flow contract", file=sys.stderr)
    for failure in failures:
        print(f"  - {failure}", file=sys.stderr)
    sys.exit(1)
print("release-candidate flow contract: OK")
PY
