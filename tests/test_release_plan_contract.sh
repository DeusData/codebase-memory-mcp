#!/usr/bin/env bash
# Contract: scripts/ci/release-plan.py decides what a release.yml run ships.
#
# Every rule pinned here is a way an unattended release-candidate run could
# publish the wrong thing:
#   1. only vX.Y.Z and vX.Y.Z-rc.N exist; other shapes are refused, because
#      PEP 440 reads v1.0-1 as a FINAL post-release and the Go wrapper only
#      understands -rc.N;
#   2. the environment follows the version's shape: only -rc.N may run in the
#      unattended `rc` environment, everything else needs the `release` approval;
#   3. a computed RC number is one more than the highest number seen on ANY of
#      git tags, npm and PyPI (PyPI spells it 0.12.2rc1), since a red run can
#      leave a registry version without a tag and registry versions are
#      immutable;
#   4. a scheduled run skips only when no SHIPPED file changed: docs, tests and
#      root Markdown are not shipped, THIRD_PARTY.md is (it feeds the notices);
#      an unknown diff builds;
#   5. RC_BASE_VERSION must be a stable shape above the newest stable;
#   6. release runs never overlap: a scheduled run skips, a dispatch fails;
#   7. the diff base is the newest PUBLISHED release; drafts are ignored.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PLAN="$ROOT/scripts/ci/release-plan.py"
[ -f "$PLAN" ] || { echo "FAIL: $PLAN not found" >&2; exit 2; }
FIX="$(mktemp -d "${TMPDIR:-/tmp}/cbm-release-plan.XXXXXX")"
trap 'rm -rf "$FIX"' EXIT

python3 - "$PLAN" "$FIX" <<'PY'
import json
import pathlib
import subprocess
import sys

plan_script = sys.argv[1]
fix = pathlib.Path(sys.argv[2])
failures = []


def write(name, content):
    path = fix / name
    path.write_text(content if isinstance(content, str) else json.dumps(content))
    return str(path)


TAGS = write("tags.txt", "\n".join([
    "v0.9.0", "v0.9.1-rc.1", "v0.10.0", "0.10.7", "v0.12.0", "v0.12.1",
    "v0.12.2-rc.1",
]) + "\n")
# A red run published rc.3 to npm without keeping its tag; PyPI holds rc2 in
# its PEP 440 spelling. The next number must clear all three sources.
NPM = write("npm.json", ["0.12.0", "0.12.1", "0.12.2-rc.1", "0.12.2-rc.3"])
PYPI = write("pypi.json", ["0.12.0", "0.12.1", "0.12.2rc1", "0.12.2rc2"])
EMPTY = write("empty.json", [])
CHANGED_PRODUCT = write("changed-product.txt", "src/main.c\ndocs/x.md\n")
CHANGED_DOCS = write("changed-docs.txt", "docs/x.md\nREADME.md\ntests/test_cli.c\neval-results/a.md\n")
CHANGED_NOTICES = write("changed-notices.txt", "THIRD_PARTY.md\n")
CHANGED_NESTED_MD = write("changed-nested-md.txt", "pkg/pypi/README.md\n")
CHANGED_WORKFLOW = write("changed-workflow.txt", ".github/workflows/release.yml\n")
CHANGED_NONE = write("changed-none.txt", "")


def run(*args, tags=TAGS, npm=NPM, pypi=PYPI, active="0"):
    cmd = [sys.executable, "-I", plan_script, "plan", "--tags-file", tags,
           "--npm-versions-file", npm, "--pypi-versions-file", pypi,
           "--other-active-runs", active, *args]
    proc = subprocess.run(cmd, capture_output=True, text=True)
    out = dict(line.split("=", 1) for line in proc.stdout.splitlines() if "=" in line)
    return proc.returncode, out, proc.stderr


def expect(label, condition, detail=""):
    if not condition:
        failures.append(f"{label}: {detail}")


def refused(code, out, err):
    """A refusal is exit 1 with the script's own message; a crash is not one."""
    return code == 1 and not out and "release-plan:" in err and "Traceback" not in err


SCHEDULE = ("--event", "schedule", "--schedule-enabled", "true")

# 3. numbering clears tags, npm and PyPI
code, out, err = run(*SCHEDULE, "--changed-files-file", CHANGED_PRODUCT)
expect("rc number = max(tag rc.1, npm rc.3, PyPI rc2) + 1", code == 0 and out.get("version") == "v0.12.2-rc.4", f"{code} {out} {err}")
expect("an RC runs in the rc environment", out.get("environment") == "rc", out)
expect("an RC is a prerelease on npm next", out.get("prerelease") == "true" and out.get("npm_dist_tag") == "next", out)
expect("previous stable is the newest stable below", out.get("previous_stable") == "v0.12.1", out)

code, out, _ = run(*SCHEDULE, "--changed-files-file", CHANGED_PRODUCT, npm=EMPTY, pypi=EMPTY)
expect("tags alone still count", out.get("version") == "v0.12.2-rc.2", out)
# Each source must be able to hold the highest number on its own; otherwise a
# source that is never consulted looks consulted.
PYPI_HIGH = write("pypi-high.json", ["0.12.1", "0.12.2rc5"])
code, out, _ = run(*SCHEDULE, "--changed-files-file", CHANGED_PRODUCT, npm=EMPTY, pypi=PYPI_HIGH)
expect("PyPI alone holding rc5 (PEP 440 spelling) -> rc.6", out.get("version") == "v0.12.2-rc.6", out)

# 4. skip rule
for label, changed, skip in (
    ("docs/tests/root README only skip", CHANGED_DOCS, "true"),
    ("no change at all skips", CHANGED_NONE, "true"),
    ("THIRD_PARTY.md ships in the notices", CHANGED_NOTICES, "false"),
    ("nested Markdown (a package README) ships", CHANGED_NESTED_MD, "false"),
    ("release workflow changes count", CHANGED_WORKFLOW, "false"),
):
    code, out, err = run(*SCHEDULE, "--changed-files-file", changed)
    expect(label, code == 0 and out.get("skip") == skip, f"{code} {out} {err}")
code, out, _ = run(*SCHEDULE, "--changed-files-file", "")
expect("an unknown diff builds", out.get("skip") == "false", out)
code, out, _ = run("--event", "schedule", "--changed-files-file", CHANGED_PRODUCT)
expect("schedule switched off skips", code == 0 and out.get("skip") == "true" and "RC_SCHEDULE" in out.get("reason", ""), out)

# 1 + 2. version shapes and environments on dispatch
for requested, env in (("v0.12.2", "release"), ("v0.13.0-rc.1", "rc"), ("v1.0.0", "release")):
    code, out, err = run("--event", "workflow_dispatch", "--requested-version", requested)
    expect(f"dispatch {requested} -> {env}", code == 0 and out.get("version") == requested and out.get("environment") == env, f"{code} {out} {err}")
for bad in ("0.12.2", "v0.12.2-beta.1", "v1.0-1", "v0.12.2-rc.0", "v0.12.2-rc.01", "v01.2.3", "v0.12.2-RC.1", "v0.12.2 ", ""):
    if bad == "":
        continue  # an empty dispatch is the RC-on-demand path, checked below
    code, out, err = run("--event", "workflow_dispatch", "--requested-version", bad)
    expect(f"dispatch {bad!r} is refused", refused(code, out, err), f"{code} {out} {err}")
# A dispatched candidate must be above the newest stable (v0.12.1 here): an RC
# of a line that already shipped would put npm `next` behind `latest`.
for below in ("v0.12.1-rc.1", "v0.12.0-rc.3", "v0.9.1-rc.2"):
    code, out, err = run("--event", "workflow_dispatch", "--requested-version", below)
    expect(f"dispatched RC {below} below the newest stable is refused", refused(code, out, err), f"{code} {out} {err}")
code, out, err = run("--event", "workflow_dispatch", "--requested-version", "v0.12.2-rc.9")
expect("a dispatched RC above the newest stable is accepted", code == 0 and out.get("version") == "v0.12.2-rc.9", f"{code} {out} {err}")

code, out, _ = run("--event", "workflow_dispatch")
expect("an empty dispatch computes the next RC", code == 0 and out.get("version") == "v0.12.2-rc.4" and out.get("environment") == "rc", out)

# 5. RC_BASE_VERSION
code, out, _ = run(*SCHEDULE, "--changed-files-file", CHANGED_PRODUCT, "--rc-base-version", "v0.13.0")
expect("RC_BASE_VERSION above stable starts at rc.1", out.get("version") == "v0.13.0-rc.1" and out.get("warning") == "", out)
# A stale override (its stable already shipped) is ignored with a warning, so
# scheduled runs keep producing release candidates above `latest`.
for stale in ("v0.12.1", "v0.11.9"):
    code, out, err = run(*SCHEDULE, "--changed-files-file", CHANGED_PRODUCT, "--rc-base-version", stale)
    expect(f"stale RC_BASE_VERSION {stale} falls back to stable + 1 patch",
           code == 0 and out.get("version") == "v0.12.2-rc.4" and stale in out.get("warning", ""), f"{code} {out} {err}")
for bad in ("v0.13.0-rc.1", "0.13.0", "v0.13"):
    code, out, err = run(*SCHEDULE, "--changed-files-file", CHANGED_PRODUCT, "--rc-base-version", bad)
    expect(f"malformed RC_BASE_VERSION {bad} is refused", refused(code, out, err), f"{code} {out} {err}")

# Version digits are ASCII only: Python's \d would accept v0.12.2-rc.1 with
# an Arabic-Indic digit.
code, out, err = run("--event", "workflow_dispatch", "--requested-version", "v0.12.٣")
expect("a non-ASCII digit is refused", refused(code, out, err), f"{code} {out} {err}")

# 6. no overlap
code, out, _ = run(*SCHEDULE, "--changed-files-file", CHANGED_PRODUCT, active="1")
expect("a scheduled run skips while another runs", code == 0 and out.get("skip") == "true", out)
code, out, err = run("--event", "workflow_dispatch", "--requested-version", "v0.12.2", active="1")
expect("a dispatch fails while another runs", refused(code, out, err), f"{out} {err}")
code, out, err = run("--event", "workflow_dispatch", active="2")
expect("an RC-on-demand dispatch fails while another runs", refused(code, out, err), f"{out} {err}")

# malformed registry data is refused, never guessed around
BAD = write("bad.json", {"versions": ["0.12.2-rc.9"]})
code, out, err = run(*SCHEDULE, "--changed-files-file", CHANGED_PRODUCT, npm=BAD)
expect("a non-list npm answer is refused", refused(code, out, err), f"{out} {err}")
BAD_ITEMS = write("bad-items.json", ["0.12.2-rc.9", 7])
code, out, err = run(*SCHEDULE, "--changed-files-file", CHANGED_PRODUCT, pypi=BAD_ITEMS)
expect("a non-string PyPI version is refused", refused(code, out, err), f"{out} {err}")
code, out, err = run("--event", "push", "--requested-version", "")
expect("an unknown event is refused", refused(code, out, err), f"{out} {err}")
MALFORMED_RELEASES = write("releases-malformed.json", [{"tag": "v0.12.1"}])
proc = subprocess.run([sys.executable, "-I", plan_script, "diff-base", "--published-releases-file", MALFORMED_RELEASES], capture_output=True, text=True)
expect("a release entry without a draft flag is refused", proc.returncode == 1 and "release-plan:" in proc.stderr and "Traceback" not in proc.stderr, proc.stderr)

# 7. diff base
RELEASES = write("releases.json", [
    {"tag": "v0.12.3-rc.1", "draft": True},
    {"tag": "v0.12.2-rc.2", "draft": False},
    {"tag": "v0.12.1", "draft": False},
    {"tag": "0.10.7", "draft": False},
])
proc = subprocess.run([sys.executable, "-I", plan_script, "diff-base", "--published-releases-file", RELEASES], capture_output=True, text=True)
expect("diff base is the newest published release, drafts ignored", proc.returncode == 0 and proc.stdout.strip() == "v0.12.2-rc.2", f"{proc.returncode} {proc.stdout!r}")
proc = subprocess.run([sys.executable, "-I", plan_script, "diff-base", "--published-releases-file", EMPTY], capture_output=True, text=True)
expect("no published release prints nothing", proc.returncode == 0 and proc.stdout.strip() == "", proc.stdout)

if failures:
    print("FAIL: release-plan contract", file=sys.stderr)
    for failure in failures:
        print(f"  - {failure}", file=sys.stderr)
    sys.exit(1)
print("release-plan contract: OK")
PY
