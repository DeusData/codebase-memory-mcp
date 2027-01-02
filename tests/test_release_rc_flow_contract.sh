#!/usr/bin/env bash
# Contract: the release flow's security properties, as wired in the workflows.
# Each one is a way an edit could quietly widen what an unattended run can
# publish:
#   1. no long-lived registry credential is referenced by any workflow: npm and
#      PyPI are reached by OIDC trusted publishing only;
#   2. publish-registries runs in the environment `plan` derived from the
#      version's shape, asserts that shape first (both shapes, exit on
#      mismatch), checks out and builds nothing, and holds only id-token;
#      package-registries, which runs the build tools, holds no id-token and no
#      environment, installs its toolchain by hash and builds the PyPI package
#      with that hashed backend (--no-isolation);
#   3. every job that reads a plan output needs `plan` DIRECTLY (a job sees
#      only the outputs of jobs it needs; anything else reads as empty);
#   4. the dispatch input is read by `plan` alone;
#   5. tags are never force-pushed; the pkg/go tag is pushed only in
#      publish-final, after the un-draft;
#   6. the npm CLI and the PyPI publish action are pinned exactly; moving npm
#      `next` comes last and cannot fail the job;
#   7. the retry controller is scheduled hourly (no workflow_run, which matches
#      by NAME) and has an off switch;
#   8. every step and job name the retry policy names exists in the workflows,
#      so renaming one cannot silently change what is retried.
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
retry = (workflows / "release-retry.yml").read_text()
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


def step_body(block, name):
    m = re.search(rf"^      - name: {re.escape(name)}\n(.*?)(?=^      - |\Z)", block, re.M | re.S)
    return m.group(1) if m else ""


jobs = jobs_of(release)

# 1. no registry credential anywhere
for path in sorted(workflows.glob("*.yml")):
    for line in path.read_text().splitlines():
        if line.strip().startswith("#"):
            continue
        for secret in ("NPM_TOKEN", "PYPI_TOKEN", "NODE_AUTH_TOKEN:", "TWINE_PASSWORD"):
            if secret in line:
                failures.append(f"{path.name}: references {secret.rstrip(':')} ({line.strip()})")

# 2. the publish job and the packaging job
pub = jobs.get("publish-registries", "")
pack = jobs.get("package-registries", "")
if "environment: ${{ needs.plan.outputs.environment }}" not in pub:
    failures.append("publish-registries: must run in environment ${{ needs.plan.outputs.environment }}")
steps = re.findall(r"^      - (?:name|uses): (.+)$", pub, re.M)
if not steps or steps[0] != "Assert the environment matches the version shape":
    failures.append(f"publish-registries: the first step must assert the environment, got {steps[:1]}")
assert_body = step_body(pub, "Assert the environment matches the version shape")
for fragment in (r"-rc\.[1-9][0-9]*$ ]]; then", "want=rc", "want=release"):
    if fragment not in assert_body:
        failures.append(f"publish-registries: the shape assertion lacks `{fragment}`")
# Both refusals must stop the job: an unknown shape, and a shape/environment mismatch.
if not re.search(r'else\n\s+echo "::error::refusing[^\n]*\n\s+exit 1\n', assert_body):
    failures.append("publish-registries: an unknown version shape must exit 1")
if not re.search(r'if \[ "\$ENVIRONMENT" != "\$want" \]; then\n\s+echo [^\n]*\n\s+exit 1\n', assert_body):
    failures.append("publish-registries: an environment that does not match the shape must exit 1")
if "actions/checkout" in pub:
    failures.append("publish-registries: must not check out the repository (it builds nothing)")
perms = re.search(r"^    permissions:\n((?:      .*\n)+)", pub + "\n", re.M)
if not perms or [l.split("#")[0].strip() for l in perms.group(1).splitlines()] != ["id-token: write"]:
    failures.append("publish-registries: permissions must be exactly `id-token: write`")
if not pack:
    failures.append("package-registries: job missing")
for forbidden in ("id-token", "environment:"):
    if forbidden in pack:
        failures.append(f"package-registries: must not have {forbidden} (it runs the build tools)")
if "package-registries" not in needs_of(pub):
    failures.append("publish-registries: must need package-registries")
for fragment in ("--require-hashes -r requirements-publish.txt", "python -m build --no-isolation"):
    if fragment not in pack:
        failures.append(f"package-registries: missing `{fragment}`")
reqs = (root / "pkg/pypi/requirements-publish.txt").read_text()
if not re.search(r"^hatchling==[0-9.]+ \\\n    --hash=sha256:[0-9a-f]{64}", reqs, re.M):
    failures.append("requirements-publish.txt: the hatchling build backend must be pinned by hash")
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

# 5. tags
for line in release.splitlines():
    if "git push" in line and "--force" in line and not line.strip().startswith("#"):
        failures.append(f"release.yml: a tag push must never be forced ({line.strip()})")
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

# 6. pins and the order of the npm steps
# npm comes from an exactly pinned Node release, never from `npm install`: an
# install not pinned by hash is an open OSSF Scorecard finding, and an open
# code-scanning alert stops every release at its CodeQL gate (alert #96).
if not re.search(r"^          node-version: '\d+\.\d+\.\d+'$", pub, re.M):
    failures.append("publish-registries: Node must be pinned to an exact version (it brings the npm CLI)")
if not re.search(r'test "\$\(npm --version\)" = \d+\.\d+\.\d+', pub):
    failures.append("publish-registries: must assert the exact npm CLI version")
for line in release.splitlines():
    if re.search(r"\bnpm (install|i)\b", line) and not line.strip().startswith("#"):
        failures.append(f"release.yml: no `npm install` (Scorecard pinned-dependencies): {line.strip()}")

# Run names filter the two channels apart.
run_name = re.search(r"^run-name: (.+)$", release, re.M)
for fragment in ("'release-rc (scheduled)'", "'release-rc (next)'", "format('release-rc {0}', inputs.version)",
                 "format('release-stable {0}', inputs.version)", "contains(inputs.version, '-rc.')"):
    if not run_name or fragment not in run_name.group(1):
        failures.append(f"release.yml: run-name lacks {fragment}")
if not re.search(r"uses: pypa/gh-action-pypi-publish@[0-9a-f]{40} ", pub):
    failures.append("publish-registries: pypa/gh-action-pypi-publish must be pinned by commit SHA")
if "skip-existing: true" not in pub:
    failures.append("publish-registries: PyPI upload must keep skip-existing for idempotent re-runs")
named = re.findall(r"^      - name: (.+)$", pub, re.M)
if not named or named[-1] != "Move npm next up to the stable release":
    failures.append("publish-registries: moving npm next must be the last step")
dist_tag = step_body(pub, "Move npm next up to the stable release")
if "if ! npm dist-tag add" not in dist_tag or "::warning::" not in dist_tag:
    failures.append("publish-registries: a failed `npm dist-tag add` must only warn")

# Schedule wiring
if not re.search(r"^  schedule:\n    - cron: ", release, re.M):
    failures.append("release.yml: the RC schedule trigger is missing")
if "RC_SCHEDULE: ${{ vars.RC_SCHEDULE }}" not in jobs.get("plan", ""):
    failures.append("plan: must read the RC_SCHEDULE switch")

# 7. the retry controller's trigger
if "workflow_run" in retry:
    failures.append("release-retry.yml: must not use workflow_run (matches workflows by name)")
if not re.search(r"^  schedule:\n    - cron: '\d+ \* \* \* \*'", retry, re.M):
    failures.append("release-retry.yml: must run hourly")
if "vars.RELEASE_RETRY != 'off'" not in retry:
    failures.append("release-retry.yml: must have the RELEASE_RETRY off switch")

# 8. the retry policy's names exist
spec = importlib.util.spec_from_file_location("decide", root / "scripts/ci/release-retry-decide.py")
decide = importlib.util.module_from_spec(spec)
spec.loader.exec_module(decide)
step_names = set()
for path in workflows.glob("*.yml"):
    step_names.update(m.strip().strip("'\"") for m in re.findall(r"^\s+- name: (.+)$", path.read_text(), re.M))
GITHUB_GENERATED = {"Set up job"}  # created by the runner, never written in YAML
if any(re.search(r"^    container:", path.read_text(), re.M) for path in workflows.glob("*.yml")):
    GITHUB_GENERATED.add("Initialize containers")  # only a job with `container:` gets it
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


def job_exists(name):
    """`job` in release.yml, or `caller / job` through the reusable workflow it calls."""
    if " / " not in name:
        return name in jobs
    caller, inner = name.split(" / ", 1)
    m = re.search(r"uses: \./\.github/workflows/([\w.-]+\.yml)", jobs.get(caller, ""))
    return bool(m) and inner in jobs_of((workflows / m.group(1)).read_text())


for name in decide.NEVER_RETRY_FAMILIES + tuple(decide.DERIVED_FAMILIES):
    if not job_exists(name):
        failures.append(f"retry policy names job '{name}', which release.yml does not run")
for prefix in decide.NEVER_RETRY_FAMILY_PREFIXES:
    if prefix not in jobs:
        failures.append(f"retry policy names job family '{prefix}', which release.yml does not run")

if failures:
    print("FAIL: release flow contract", file=sys.stderr)
    for failure in failures:
        print(f"  - {failure}", file=sys.stderr)
    sys.exit(1)
print("release flow contract: OK")
PY
