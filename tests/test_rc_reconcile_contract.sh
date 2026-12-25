#!/usr/bin/env bash
# Contract: scripts/ci/rc-reconcile.py settles what a red release-candidate run
# left behind, without ever breaking an installed wrapper or burning a name.
#
# The npm, PyPI and Go wrappers download from releases/download/v<version>/.
# v0.10.1 showed the partial state is real: npm published, then the PyPI
# upload died and the release stayed a draft. Replayed as an RC, deleting that
# draft would leave `npm i codebase-memory-mcp@next` downloading a 404. So:
#   1. a draft any registry serves is FINISHED (made public, then its pkg/go
#      tag created), never deleted;
#   2. only a draft nothing serves is discarded, and only after asking both
#      registries for that exact version (a listing can lag an upload);
#   3. a published release is never deleted; a published RC above the newest
#      stable that lacks its pkg/go tag gets it, history below is left alone;
#   4. a registry version with no release at all is reported, not "fixed";
#   5. stable versions are never touched automatically, whatever their state;
#   6. every action re-reads the live state; an API error is never read as
#      "absent"; a dry run changes nothing; malformed input is refused.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RECONCILE="$ROOT/scripts/ci/rc-reconcile.py"
[ -f "$RECONCILE" ] || { echo "FAIL: $RECONCILE not found" >&2; exit 2; }
FIX="$(mktemp -d "${TMPDIR:-/tmp}/cbm-rc-reconcile.XXXXXX")"
trap 'rm -rf "$FIX"' EXIT

python3 - "$RECONCILE" "$FIX" <<'PY'
import importlib.util
import json
import pathlib
import subprocess
import sys

script = pathlib.Path(sys.argv[1])
fix = pathlib.Path(sys.argv[2])
failures = []


def expect(label, condition, detail=""):
    if not condition:
        failures.append(f"{label}: {detail}")


# ── 1-5: the pure decision, through the CLI ────────────────────────
def write(name, content):
    path = fix / name
    path.write_text(content if isinstance(content, str) else json.dumps(content))
    return str(path)


def decide_cli(releases, tags, npm, pypi):
    proc = subprocess.run(
        [sys.executable, "-I", str(script), "decide",
         "--releases-file", write("releases.json", releases),
         "--tags-file", write("tags.txt", "\n".join(tags) + "\n"),
         "--npm-versions-file", write("npm.json", npm),
         "--pypi-versions-file", write("pypi.json", pypi)],
        capture_output=True, text=True,
    )
    rows = [json.loads(line) for line in proc.stdout.splitlines()]
    return proc.returncode, {r["version"]: r["action"] for r in rows}, proc.stderr


code, got, err = decide_cli(
    releases=[
        {"tag": "v0.12.2-rc.1", "draft": False},  # 3. published, has its pkg/go tag
        {"tag": "v0.12.2-rc.2", "draft": True},   # 1. npm only (the v0.10.1 shape)
        {"tag": "v0.12.2-rc.3", "draft": True},   # 1. PyPI only
        {"tag": "v0.12.2-rc.4", "draft": True},   # 2. nothing serves it
        {"tag": "v0.12.2-rc.7", "draft": False},  # 3. published, pkg/go tag missing
        {"tag": "v0.9.1-rc.1", "draft": False},   # 3. history: missing tag left alone
        {"tag": "v0.12.2", "draft": True},        # 5. stable draft: never touched
        {"tag": "v0.12.1", "draft": False},
    ],
    tags=["v0.9.1-rc.1", "v0.12.1", "v0.12.2", "v0.12.2-rc.1", "v0.12.2-rc.2", "v0.12.2-rc.3",
          "v0.12.2-rc.4", "v0.12.2-rc.5", "v0.12.2-rc.7", "pkg/go/v0.12.1", "pkg/go/v0.12.2-rc.1"],
    npm=["0.12.1", "0.12.2-rc.1", "0.12.2-rc.2", "0.12.2-rc.6", "0.12.02-rc.9"],  # rc.9: not canonical
    pypi=["0.12.1", "0.12.2rc1", "0.12.2rc3"],
)
expect("decide runs cleanly", code == 0, f"{code} {err}")
want = {
    "v0.12.2-rc.2": "finish",
    "v0.12.2-rc.3": "finish",
    "v0.12.2-rc.4": "discard",
    "v0.12.2-rc.5": "discard-tag",
    "v0.12.2-rc.6": "attention",
    "v0.12.2-rc.7": "go-tag",
}
expect("exact decision set", got == want, f"got {got}")
for untouched in ("v0.12.2-rc.1", "v0.9.1-rc.1", "v0.12.2", "v0.12.1"):
    expect(f"{untouched} is never acted on", untouched not in got, got)

for label, args in (
    ("non-list release data", ({"tag": "x"}, [], [], [])),
    ("release entry without draft flag", ([{"tag": "v0.12.2-rc.2"}], [], [], [])),
    ("non-string npm version", ([], [], [12], [])),
):
    code, got, err = decide_cli(*args)
    refused = code == 1 and got == {} and "rc-reconcile:" in err and "Traceback" not in err
    expect(f"{label} is refused", refused, f"{code} {got} {err.strip()[-200:]}")

# ── 6: settle() against in-memory GitHub and registries ────────────
sys.path.insert(0, str(script.parent))
spec = importlib.util.spec_from_file_location("rc_reconcile", script)
rc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rc)


class FakeGitHub:
    def __init__(self, releases, tags):
        self.rel = dict(releases)          # tag -> draft?
        self.tags = dict(tags)             # tag -> commit
        self.calls = []
        self.fail = False

    def _check(self):
        if self.fail:
            raise rc.ReleaseApiError("simulated API outage")

    def releases(self):
        self._check()
        return [{"tag": t, "draft": d} for t, d in self.rel.items()]

    def tag_refs(self, prefix):
        self._check()
        return {t: s for t, s in self.tags.items() if t.startswith(prefix)}

    def tag_commit(self, tag):
        return self.tags[tag]

    def create_tag(self, tag, sha):
        self.calls.append(("create_tag", tag, sha))
        self.tags[tag] = sha

    def delete_tag(self, tag):
        self.calls.append(("delete_tag", tag))
        self.tags.pop(tag)

    def undraft(self, tag):
        self.calls.append(("undraft", tag))
        self.rel[tag] = False

    def delete_draft(self, tag):
        self.calls.append(("delete_draft", tag))
        self.rel.pop(tag)
        self.tags.pop(tag, None)


class FakeRegistries:
    def __init__(self, npm, pypi, npm_exact=None, pypi_exact=None):
        self.npm, self.pypi = npm, pypi
        self.npm_exact = set(npm) | set(npm_exact or ())   # what an exact query finds
        self.pypi_exact = set(pypi) | set(pypi_exact or ())

    def npm_versions(self):
        return list(self.npm)

    def pypi_versions(self):
        return list(self.pypi)

    def npm_has(self, version):
        return version in self.npm_exact

    def pypi_has(self, version):
        return version in self.pypi_exact


def scenario():
    gh = FakeGitHub(
        releases={"v0.12.2-rc.2": True, "v0.12.2-rc.4": True, "v0.12.2-rc.8": True,
                  "v0.12.2-rc.7": False, "v0.12.2": True, "v0.12.1": False},
        tags={"v0.12.1": "c121", "v0.12.2": "c122", "v0.12.2-rc.2": "crc2", "v0.12.2-rc.4": "crc4",
              "v0.12.2-rc.5": "crc5", "v0.12.2-rc.7": "crc7", "v0.12.2-rc.8": "crc8",
              "pkg/go/v0.12.1": "c121"},
    )
    # rc.8: the listings lag a fresh npm upload; the exact query already finds it.
    reg = FakeRegistries(npm=["0.12.1", "0.12.2-rc.2"], pypi=["0.12.1"], npm_exact=["0.12.2-rc.8"])
    return gh, reg


gh, reg = scenario()
summary = rc.settle(gh, reg)
calls = gh.calls
expect("finish un-drafts, THEN creates the pkg/go tag at the RC's commit",
       calls.index(("undraft", "v0.12.2-rc.2")) < calls.index(("create_tag", "pkg/go/v0.12.2-rc.2", "crc2")), calls)
expect("a lagging listing does not delete a served draft: finished instead",
       ("undraft", "v0.12.2-rc.8") in calls and ("delete_draft", "v0.12.2-rc.8") not in calls, calls)
expect("an unserved draft is deleted", ("delete_draft", "v0.12.2-rc.4") in calls, calls)
expect("an orphan tag is deleted", ("delete_tag", "v0.12.2-rc.5") in calls, calls)
expect("a published RC above stable gets its missing pkg/go tag", ("create_tag", "pkg/go/v0.12.2-rc.7", "crc7") in calls, calls)
expect("the stable draft is never touched", not any("v0.12.2" == c[1] for c in calls), calls)
expect("the summary names every action", len(summary) == 5, summary)

# Re-check against live state: the draft was published between snapshot and action.
gh, reg = scenario()
original = gh.releases
snapshots = {"n": 0}


def releases_that_change():
    snapshots["n"] += 1
    rows = original()
    if snapshots["n"] > 1:  # after the decision snapshot, rc.4 got published by its own run
        rows = [dict(r, draft=False) if r["tag"] == "v0.12.2-rc.4" else r for r in rows]
    return rows


gh.releases = releases_that_change
rc.settle(gh, reg)
expect("a draft published since the snapshot is not deleted", ("delete_draft", "v0.12.2-rc.4") not in gh.calls, gh.calls)

gh, reg = scenario()
rc.settle(gh, reg, dry_run=True)
expect("a dry run changes nothing", gh.calls == [], gh.calls)

gh, reg = scenario()
gh.fail = True
try:
    rc.settle(gh, reg)
    expect("an API outage raises instead of reading as 'absent'", False, gh.calls)
except rc.ReleaseApiError:
    expect("an API outage changes nothing", gh.calls == [], gh.calls)

if failures:
    print("FAIL: rc-reconcile contract", file=sys.stderr)
    for failure in failures:
        print(f"  - {failure}", file=sys.stderr)
    sys.exit(1)
print("rc-reconcile contract: OK")
PY
