#!/usr/bin/env bash
# Contract: scripts/ci/rc-reconcile.py settles what a red release-candidate run
# left behind, without ever breaking an installed wrapper or burning a name.
#
# The npm, PyPI and Go wrappers download from releases/download/v<version>/.
# v0.10.1 showed the partial state is real: npm published, then the PyPI
# upload died and the release stayed a draft. Replayed as an RC, deleting that
# draft would leave `npm i codebase-memory-mcp@next` downloading a 404. So:
#   1. a draft any registry serves is FINISHED (made public), never deleted;
#   2. only a draft nothing serves is discarded, together with its tag;
#   3. a published release is never touched (immutable releases burn its name);
#   4. a registry version with no release at all is reported, not "fixed";
#   5. stable versions are never touched automatically, whatever their state;
#   6. malformed inputs are refused, never guessed around.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RECONCILE="$ROOT/scripts/ci/rc-reconcile.py"
[ -f "$RECONCILE" ] || { echo "FAIL: $RECONCILE not found" >&2; exit 2; }
FIX="$(mktemp -d "${TMPDIR:-/tmp}/cbm-rc-reconcile.XXXXXX")"
trap 'rm -rf "$FIX"' EXIT

# "$BASH" by explicit argv — on native Windows a bare "bash" resolves to the
# WSL stub (the trap tests/test_mcpb_registry_entries_contract.sh documents).
python3 - "$RECONCILE" "$FIX" "$BASH" <<'PY'
import json
import pathlib
import re
import subprocess
import sys

script = sys.argv[1]
fix = pathlib.Path(sys.argv[2])
bash_executable = sys.argv[3]
failures = []


def write(name, content):
    path = fix / name
    path.write_text(content if isinstance(content, str) else json.dumps(content))
    return str(path)


def run(releases, tags, npm, pypi):
    proc = subprocess.run(
        [sys.executable, "-I", script,
         "--releases-file", write("releases.json", releases),
         "--tags-file", write("tags.txt", "\n".join(tags) + "\n"),
         "--npm-versions-file", write("npm.json", npm),
         "--pypi-versions-file", write("pypi.json", pypi)],
        capture_output=True, text=True,
    )
    decisions = {}
    for line in proc.stdout.splitlines():
        row = json.loads(line)
        decisions[row["version"]] = row["action"]
    return proc.returncode, decisions, proc.stderr


def expect(label, condition, detail=""):
    if not condition:
        failures.append(f"{label}: {detail}")


code, got, err = run(
    releases=[
        {"tag": "v0.12.2-rc.1", "draft": False},  # 3. published: untouched
        {"tag": "v0.12.2-rc.2", "draft": True},   # 1. npm only (the v0.10.1 shape)
        {"tag": "v0.12.2-rc.3", "draft": True},   # 1. PyPI only
        {"tag": "v0.12.2-rc.4", "draft": True},   # 2. nothing serves it
        {"tag": "v0.12.2", "draft": True},        # 5. stable draft: never touched
        {"tag": "v0.12.1", "draft": False},
    ],
    tags=["v0.12.1", "v0.12.2", "v0.12.2-rc.1", "v0.12.2-rc.2", "v0.12.2-rc.3",
          "v0.12.2-rc.4", "v0.12.2-rc.5", "v0.12.0"],  # rc.5: orphan tag
    npm=["0.12.1", "0.12.2-rc.1", "0.12.2-rc.2", "0.12.2-rc.6"],  # rc.6: no release
    pypi=["0.12.1", "0.12.2rc1", "0.12.2rc3"],
)
expect("runs cleanly", code == 0, f"{code} {err}")
want = {
    "v0.12.2-rc.2": "finish",
    "v0.12.2-rc.3": "finish",
    "v0.12.2-rc.4": "discard",
    "v0.12.2-rc.5": "discard-tag",
    "v0.12.2-rc.6": "attention",
}
expect("exact decision set", got == want, f"got {got}")
for untouched in ("v0.12.2-rc.1", "v0.12.2", "v0.12.1", "v0.12.0"):
    expect(f"{untouched} is never acted on", untouched not in got, got)

code, got, _ = run(
    releases=[{"tag": "v0.9.1-rc.1", "draft": False}, {"tag": "v0.12.1", "draft": False}],
    tags=["v0.9.1-rc.1", "v0.12.1"], npm=["0.9.1-rc.1", "0.12.1"], pypi=["0.9.1rc1", "0.12.1"],
)
expect("a settled history needs nothing", code == 0 and got == {}, got)

for label, args in (
    ("non-list release data", ({"tag": "x"}, [], [], [])),
    ("release entry without draft flag", ([{"tag": "v0.12.2-rc.2"}], [], [], [])),
    ("non-string npm version", ([], [], [12], [])),
):
    code, got, err = run(*args)
    # A refusal is the script's own message; a crash (traceback) is not one.
    refused = code == 1 and got == {} and "rc-reconcile:" in err and "Traceback" not in err
    expect(f"{label} is refused", refused, f"{code} {got} {err.strip()[-200:]}")

# The apply step maps each decision to commands; its dry run needs no network.
apply_script = pathlib.Path(script).with_name("rc-reconcile-apply.sh")
inputs = fix / "apply-in"
inputs.mkdir()
(inputs / "releases.json").write_text(json.dumps([
    {"tag": "v0.12.2-rc.1", "draft": False}, {"tag": "v0.12.2-rc.2", "draft": True},
    {"tag": "v0.12.2-rc.4", "draft": True}, {"tag": "v0.12.2", "draft": True},
]))
(inputs / "tags.txt").write_text("v0.12.2\nv0.12.2-rc.1\nv0.12.2-rc.2\nv0.12.2-rc.4\nv0.12.2-rc.5\n")
(inputs / "npm-versions.json").write_text(json.dumps(["0.12.2-rc.1", "0.12.2-rc.2", "0.12.2-rc.6"]))
(inputs / "pypi-versions.json").write_text(json.dumps(["0.12.2rc1"]))
proc = subprocess.run([bash_executable, str(apply_script), "--dry-run", str(fix / "apply-out"), "--inputs-from", str(inputs)],
                      capture_output=True, text=True)
lines = [line for line in proc.stdout.splitlines() if line.startswith("DRY-RUN: ")]
expect("apply dry run succeeds", proc.returncode == 0, proc.stderr)


def position(fragment):
    for index, line in enumerate(lines):
        if fragment in line:
            return index
    return -1


edit = position("gh release edit v0.12.2-rc.2 --draft=false")
go_tag = position("refs/tags/pkg/go/v0.12.2-rc.2")
expect("finish re-checks the draft first", 0 <= position("check v0.12.2-rc.2 is still a draft") < edit, lines)
expect("finish un-drafts BEFORE the pkg/go tag exists", 0 <= edit < go_tag, lines)
expect("discard re-checks, then deletes draft and tag",
       0 <= position("check v0.12.2-rc.4 is still a draft") < position("gh release delete v0.12.2-rc.4 --yes --cleanup-tag"), lines)
expect("orphan tag is deleted", position("push origin --delete refs/tags/v0.12.2-rc.5") >= 0, lines)
stable_mention = re.compile(r"v0\.12\.2(?![-.\d])")  # v0.12.2, not v0.12.2-rc.N
expect("the stable draft is never touched", not any(stable_mention.search(line) for line in lines), lines)
expect("the registry-only version is reported, not acted on",
       not any("v0.12.2-rc.6" in line for line in lines) and "v0.12.2-rc.6`: NEEDS A HUMAN" in proc.stdout, proc.stdout)
expect("the published RC is never touched", not any("v0.12.2-rc.1" in line for line in lines), lines)

if failures:
    print("FAIL: rc-reconcile contract", file=sys.stderr)
    for failure in failures:
        print(f"  - {failure}", file=sys.stderr)
    sys.exit(1)
print("rc-reconcile contract: OK")
PY
