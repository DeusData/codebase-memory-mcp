#!/usr/bin/env bash
# Lane-selector contract: scripts/ci/select-lanes.sh decides which PR lanes a
# change set runs, so a wrong answer is a SILENT gate loss -- a lane that
# should have caught a regression simply never starts, and ci-ok (which only
# demands the lanes that were selected) stays green. This pins the decision
# table case by case (tests/fixtures/select-lanes/cases.tsv), and the
# properties the workflows lean on:
#   - fail-safe: an unmatched path, an empty list, the selector itself, any
#     workflow, the test harness, Makefile.cbm and vendored code select FULL;
#   - determinism: order and duplicates never change a byte of the output;
#   - one decision per input channel: stdin, a file, --batch and the
#     github-output form all agree;
#   - a truncated file list (the pulls/files API stops at 3000) selects FULL;
#   - with --base, an edit of Makefile.cbm or tests/test_main.c that only
#     registers files or suites is not a build or harness change; every other
#     edit of them still selects FULL;
#   - glibc-floor (the gating release-container build, pr.yml) is selected
#     exactly when smoke-ubuntu is, in every case.
# The history replay (every September PR push + the real failures) is
# scripts/test-impact/replay-selector.sh, a separate step.
#
# Usage: tests/test_select_lanes.sh [repo-root]

set -euo pipefail

ROOT="${1:-$(cd "$(dirname "$0")/.." && pwd)}"
SELECTOR="$ROOT/scripts/ci/select-lanes.sh"
CASES="$ROOT/tests/fixtures/select-lanes/cases.tsv"
for f in "$SELECTOR" "$CASES"; do
    if [ ! -f "$f" ]; then
        echo "FAIL: $f not found" >&2
        exit 1
    fi
done

# Git exports repository-local variables to hooks. The --base cases make their
# own repository, so keep the caller's index and object paths out of it.
while IFS= read -r variable; do
    unset "$variable"
done < <(git rev-parse --local-env-vars)

WORK=$(mktemp -d "${TMPDIR:-/tmp}/cbm-select-lanes.XXXXXX")
trap 'rm -rf "$WORK"' EXIT

# Embedded Python launches the selector through the CURRENT bash ($BASH, by
# explicit path): a bare "bash" argv can resolve to the WSL alias on Windows.
python3 - "$BASH" "$SELECTOR" "$CASES" "$WORK" <<'PY'
import json
import os
import pathlib
import random
import subprocess
import sys

bash, selector, cases_path, work = sys.argv[1:5]
work = pathlib.Path(work)
failures = []

# Every lane of the full PR pipeline, spelled out here rather than read from
# the selector, so a lane silently dropped from the selector's universe fails.
FULL = {
    "diag", "glibc-floor", "license-gate", "lint", "lint-mem", "lsan-macos",
    "memwaste", "msan", "pkg-wrappers", "security-static",
    "shard-completeness", "smoke-mac", "smoke-ubuntu", "smoke-win",
    "tsan-arm", "tsan-mac", "tsan-x86", "unix-arm64", "unix-macos-intel",
    "unix-macos14", "unix-x86", "windows", "windows-guards",
    "codeql-cpp", "codeql-js", "codeql-py", "codeql-actions",
}
CODEQL = {"codeql-cpp", "codeql-js", "codeql-py", "codeql-actions"}
UNIVERSE = FULL | {"contracts"}


def run(args, stdin=""):
    proc = subprocess.run([bash, selector, *args], input=stdin,
                          capture_output=True, text=True)
    return proc.returncode, proc.stdout, proc.stderr


def expand(spec):
    words = spec.split()
    if words and words[0] == "FULL":
        return FULL - {w[1:] for w in words[1:]}
    return set(words)


cases = []
for number, line in enumerate(open(cases_path, encoding="utf-8"), 1):
    line = line.rstrip("\r\n")
    if not line or line.startswith("#"):
        continue
    cols = line.split("\t")
    if len(cols) != 5:
        failures.append(f"cases.tsv:{number}: expected 5 TAB-separated columns")
        continue
    name, files, tier, full, lanes = cols
    files = [] if files == "-" else files.split()
    cases.append((name, files, tier, full == "true", expand(lanes)))

# 1. The decision table, one selector run per case (stdin channel).
single = {}
for name, files, tier, full, lanes in cases:
    rc, out, err = run([], "".join(f + "\n" for f in files))
    if rc != 0:
        failures.append(f"{name}: selector exited {rc}: {err.strip()}")
        continue
    got = json.loads(out)
    single[name] = out
    if got["tier"] != tier:
        failures.append(f"{name}: tier {got['tier']}, expected {tier}")
    if got["full"] is not full:
        failures.append(f"{name}: full={got['full']}, expected {full}")
    if set(got["lanes"]) != lanes:
        failures.append(
            f"{name}: lanes differ -- missing {sorted(lanes - set(got['lanes']))}, "
            f"unexpected {sorted(set(got['lanes']) - lanes)}")
    if got["lanes"] != sorted(got["lanes"]) or got["reasons"] != sorted(got["reasons"]):
        failures.append(f"{name}: lanes/reasons are not sorted")
    if full and not any(r.startswith("full:") for r in got["reasons"]):
        failures.append(f"{name}: full=true without a 'full:' reason")
    # The release-container build gates whenever the production Linux binary
    # can change -- the same condition that selects the Ubuntu smoke leg.
    if ("glibc-floor" in got["lanes"]) != ("smoke-ubuntu" in got["lanes"]):
        failures.append(f"{name}: glibc-floor must be selected exactly when smoke-ubuntu is, "
                        f"got glibc-floor={'glibc-floor' in got['lanes']} "
                        f"smoke-ubuntu={'smoke-ubuntu' in got['lanes']}")

# 2. Determinism: shuffled, duplicated, CRLF-terminated input with blank lines
#    is byte-identical to the canonical run.
rng = random.Random(1)
for name, files, *_ in cases:
    if name not in single or not files:
        continue
    noisy = files * 2
    rng.shuffle(noisy)
    rc, out, _ = run([], "\n" + "".join(f + "\r\n" for f in noisy) + "\n")
    if rc != 0 or out != single[name]:
        failures.append(f"{name}: output depends on order/duplicates/CRLF")

# 3. File channel == stdin channel; --batch == one run per case.
probe = cases[0]
listing = work / "files.txt"
listing.write_text("".join(f + "\n" for f in probe[1]), encoding="utf-8")
rc, out, _ = run([str(listing)])
if rc != 0 or out != single.get(probe[0]):
    failures.append("file argument and stdin disagree")
batch = work / "batch.jsonl"
batch.write_text("".join(json.dumps({"id": n, "files": f}) + "\n"
                         for n, f, *_ in cases), encoding="utf-8")
rc, out, err = run(["--batch", str(batch)])
if rc != 0:
    failures.append(f"--batch exited {rc}: {err.strip()}")
else:
    for row in map(json.loads, out.splitlines()):
        ident = row.pop("id")
        if json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n" != single.get(ident):
            failures.append(f"--batch disagrees with a single run for {ident}")

# 4. github-output form carries the same decision as key=value lines.
rc, out, _ = run(["--format", "github-output"], "src/pipeline/a.c\n")
kv = dict(line.split("=", 1) for line in out.splitlines() if "=" in line)
want = json.loads(single["pipeline"])
if rc != 0 or kv.get("tier") != want["tier"] or kv.get("full") != "false" \
        or json.loads(kv.get("lanes", "null")) != want["lanes"]:
    failures.append(f"--format github-output disagrees with json: {out!r}")

# 5. The lane universe is exactly the PR pipeline's lanes (+ contracts).
rc, out, _ = run(["--list-lanes"])
if rc != 0 or out.split() != sorted(UNIVERSE):
    failures.append(f"--list-lanes is {out.split()}, expected {sorted(UNIVERSE)}")

# 6. Interface: --help answers, an unknown flag is a usage error (exit 2).
rc, out, _ = run(["--help"])
if rc != 0 or "Usage:" not in out:
    failures.append("--help must exit 0 and print a Usage: block")
rc, _, err = run(["--definitely-not-a-flag"])
if rc != 2 or "Please consult --help." not in err:
    failures.append("an unknown flag must exit 2 with 'Please consult --help.'")

# 7. A truncated file list is never trusted. The pulls/files API lists at most
#    3000 files, so fewer distinct paths than the PR's changed_files, a PR at
#    the cap, or a list that reaches the cap selects FULL (file_list_truncated);
#    the tier still classifies what was listed. A complete list decides as usual
#    (renames add their old path, so a complete list may exceed the count).
DOCS = ["CONTRIBUTING.md", "docs/a.md", "docs/b.md"]
CAP_LIST = [f"docs/page{i:04d}.md" for i in range(3000)]


def truncation(label, files, args, want_full):
    rc, out, err = run(args, "".join(f + "\n" for f in files))
    if rc != 0:
        failures.append(f"truncation: {label}: selector exited {rc}: {err.strip()}")
        return
    got = json.loads(out)
    flagged = any("file_list_truncated" in r for r in got["reasons"])
    if got["full"] is not want_full or flagged is not want_full:
        failures.append(f"truncation: {label}: full={got['full']}, file_list_truncated "
                        f"reason={flagged}, expected {want_full}")
    if want_full and set(got["lanes"]) != FULL:
        failures.append(f"truncation: {label}: a truncated list must select every lane")
    if got["tier"] != "T0a-docs":
        failures.append(f"truncation: {label}: tier {got['tier']}, expected T0a-docs")


truncation("fewer paths than changed_files", DOCS, ["--expect-files", "5"], True)
truncation("complete list, count matches", DOCS, ["--expect-files", "3"], False)
truncation("renames list their old path too", DOCS, ["--expect-files", "2"], False)
truncation("a PR at the 3000-file cap", DOCS, ["--expect-files", "3000"], True)
truncation("a list that reaches the cap", CAP_LIST, [], True)
truncation("a complete list just under the cap", CAP_LIST[:2999], ["--expect-files", "2999"], False)
rc, out, _ = run(["--format", "github-output", "--expect-files", "5"], "".join(f + "\n" for f in DOCS))
if rc != 0 or "full=true" not in out.splitlines():
    failures.append(f"truncation: github-output form must say full=true: {out!r}")
trunc_batch = work / "trunc.jsonl"
trunc_batch.write_text(json.dumps({"id": "t", "files": DOCS, "expect_files": 5}) + "\n", encoding="utf-8")
rc, out, _ = run(["--batch", str(trunc_batch)])
if rc != 0 or not json.loads(out.splitlines()[0])["full"]:
    failures.append("truncation: --batch rows must honour expect_files")
for bad in ("many", ""):   # "" = a workflow whose count went missing
    rc, _, err = run(["--expect-files", bad], "README.md\n")
    if rc != 2 or "Please consult --help." not in err:
        failures.append(f"--expect-files {bad!r} must be a usage error (exit 2), never "
                        f"a silently skipped truncation check")

# 8. The CodeQL PR scans (codeql-* lanes) fail closed:
#    (a) a C/C++ change -- first-party or vendored -- always selects the C scan;
#    (b) an undeterminable diff (an empty or truncated list here; a diff the
#        retrace helper cannot compute below) selects every language's full
#        first-party scan, and so does a change to the workflows, the build or
#        the CodeQL machinery;
#    (c) a vendored-only change scans the changed vendored files: the C lane
#        is selected and the retrace helper lists exactly those files, which
#        codeql.yml then compiles under tracing.
#    Tests, docs and vendored non-C select no CodeQL lane.
def lanes_for(files, args=()):
    rc, out, _ = run(list(args), "".join(f + "\n" for f in files))
    return set(json.loads(out)["lanes"]) if rc == 0 else None


for c_file in ("src/pipeline/pass_calls.c", "src/foundation/mem_core.c",
               "internal/cbm/extract_calls.c", "internal/cbm/lsp/go_lsp.c",
               "internal/cbm/cbm.h", "src/newdir/x.c",
               "internal/cbm/vendored/grammars/go/parser.c",
               "internal/cbm/vendored/lz4/lz4.c", "vendored/sqlite3/sqlite3.c",
               "vendored/mimalloc/src/options.c"):
    got = lanes_for([c_file])
    if got is None or "codeql-cpp" not in got:
        failures.append(f"codeql (a): a C/C++ change ({c_file}) must select codeql-cpp, "
                        f"got {sorted(got or [])}")
for label, files, args in (("empty file list", [], ()),
                           ("truncated list", ["docs/a.md"], ("--expect-files", "5")),
                           ("a workflow", [".github/workflows/stale.yml"], ()),
                           ("Makefile.cbm", ["Makefile.cbm"], ()),
                           ("scripts/build.sh", ["scripts/build.sh"], ()),
                           ("the selector", ["scripts/ci/select-lanes.sh"], ()),
                           ("the CodeQL config", [".github/codeql/codeql-config.yml"], ()),
                           ("the retrace helper", ["scripts/ci/codeql-retrace-vendored.sh"], ())):
    got = lanes_for(files, args)
    if got is None or not CODEQL <= got:
        failures.append(f"codeql (b): {label} must select every CodeQL language, "
                        f"got {sorted((got or set()) & CODEQL)}")
for quiet in ("tests/test_store.c", "tests/fixtures/x.py", "README.md", "docs/a.md",
              "graph-ui/vendor/lib.js", "scripts/repro.sh"):
    got = lanes_for([quiet])
    if got is None or got & CODEQL:
        failures.append(f"codeql: {quiet} must select no CodeQL lane, "
                        f"got {sorted((got or set()) & CODEQL)}")
for language, path in (("javascript-typescript", "graph-ui/src/App.tsx"),
                       ("javascript-typescript", "pkg/npm/install.js"),
                       ("python", "scripts/test-impact/x.py"),
                       ("actions", ".github/workflows/pr.yml")):
    rc, out, _ = run(["--codeql-scope", language], path + "\n")
    if rc != 0 or out.split() != [path]:
        failures.append(f"--codeql-scope {language} must keep {path}, printed {out!r}")
rc, _, err = run(["--codeql-scope", "go"], "src/main.c\n")
if rc != 2 or "Please consult --help." not in err:
    failures.append("--codeql-scope with an unknown language must be a usage error (exit 2)")

retrace = pathlib.Path(selector).parent / "codeql-retrace-vendored.sh"
env = {k: v for k, v in os.environ.items() if k != "GITHUB_EVENT_NAME"}
changed = work / "codeql-changed.txt"
changed.write_text("src/main.c\ninternal/cbm/vendored/grammars/go/parser.c\n"
                   "vendored/sqlite3/sqlite3.c\nvendored/no-such-file.c\n"
                   "internal/cbm/grammar_json.c\ninternal/cbm/ts_runtime.c\n"
                   "graph-ui/src/App.tsx\n", encoding="utf-8")
listed = work / "codeql-retrace.txt"
proc = subprocess.run([bash, str(retrace), "--changed", str(changed), str(listed)],
                      capture_output=True, text=True, env=env)
got = listed.read_text(encoding="utf-8").split() if listed.exists() else None
if proc.returncode != 0 or got != ["internal/cbm/grammar_go.c",
                                   "internal/cbm/grammar_json.c",
                                   "internal/cbm/ts_runtime.c",
                                   "vendored/sqlite3/sqlite3.c"]:
    failures.append(f"codeql (c): the retrace helper must list the translation units for "
                    f"changed vendored code and wrappers, got {got} (exit {proc.returncode})")
# Native Windows Python emits CRLF even when the change list uses LF. Pin
# that producer/consumer boundary on every platform, including direct wrapper
# paths that must survive verbatim rather than being mapped to a family name.
crlf_root = work / "crlf-selector"
crlf_scripts = crlf_root / "scripts" / "ci"
crlf_scripts.mkdir(parents=True)
(crlf_scripts / retrace.name).write_bytes(retrace.read_bytes())
expected_retrace = ["internal/cbm/grammar_go.c", "internal/cbm/grammar_json.c",
                    "internal/cbm/ts_runtime.c", "vendored/sqlite3/sqlite3.c"]
for path in expected_retrace:
    fixture = crlf_root / path
    fixture.parent.mkdir(parents=True, exist_ok=True)
    fixture.touch()
# The stub drains stdin first, like the real selector (`cat >"$STAGED"`): the
# helper pipes the change list into it under pipefail, so a stub that exits
# without reading races the helper's printf into SIGPIPE (exit 141) whenever
# it finishes before the write.
(crlf_scripts / "select-lanes.sh").write_bytes(
    b"#!/usr/bin/env bash\ncat >/dev/null\nprintf '%s\\r\\n' "
    b"internal/cbm/vendored/grammars/go/parser.c internal/cbm/grammar_json.c "
    b"internal/cbm/ts_runtime.c vendored/sqlite3/sqlite3.c\n")
proc = subprocess.run([bash, str(crlf_scripts / retrace.name),
                       "--changed", str(changed), str(listed)],
                      capture_output=True, text=True, env=env)
got = listed.read_bytes() if listed.exists() else None
if proc.returncode != 0 or got != ("\n".join(expected_retrace) + "\n").encode("utf-8"):
    failures.append(f"codeql CRLF: the retrace helper must preserve every changed "
                    f"wrapper and write LF entrypoints, got {got!r} (exit {proc.returncode})")

for label, args in (("an unreadable change list", ["--changed", str(work / "missing.txt")]),
                    ("no pull request", [])):
    listed.write_text("stale\n", encoding="utf-8")
    proc = subprocess.run([bash, str(retrace), *args, str(listed)],
                          capture_output=True, text=True, env=env)
    if proc.returncode != 0 or listed.read_text(encoding="utf-8") != "" \
            or "undetermined" not in proc.stdout:
        failures.append(f"codeql (b): with {label} the retrace helper must succeed with an "
                        f"empty list (the scan still covers all first-party C), "
                        f"exit {proc.returncode}: {proc.stdout.strip()!r}")

# 9. --base REV compares Makefile.cbm and tests/test_main.c at REV and HEAD. An
#    edit that only adds or removes source-list entries counts as a change to
#    the listed files, one that only adds suite registrations as a test
#    change. Everything else in the two files, and every comparison that
#    cannot be made, stays FULL.
reg_root = work / "registration"
reg_selector = reg_root / "scripts" / "ci" / "select-lanes.sh"
reg_selector.parent.mkdir(parents=True)
reg_selector.write_bytes(pathlib.Path(selector).read_bytes())
(reg_root / "tests").mkdir()
MAKEFILE = """CFLAGS = -O2 -Wall
PIPELINE_SRCS = \\
    src/pipeline/a.c \\
    src/pipeline/b.c
TEST_A_SRCS = \\
    tests/test_a.c \\
    tests/test_b.c
TEST_ONE_SRCS = tests/test_one.c tests/test_two.c
FILTERED_SRCS = $(filter-out src/foundation/f.c,$(PIPELINE_SRCS))
OVERRIDE_SRCS := src/foundation/x.c
ALL_TEST_SRCS = $(TEST_A_SRCS) $(TEST_ONE_SRCS)
test:
\t$(CC) $(CFLAGS) $(ALL_TEST_SRCS)
\t@if [ -f failed ]; \\
\t\tthen exit 1; fi
"""
MAIN_C = """#define RUN_SELECTED_SUITE(name) suite_##name()
extern void suite_a(void);
extern void suite_b(void);
int main(void) {
    isolate();
    RUN_SELECTED_SUITE(runner_isolation);

    /* Foundation */
    RUN_SELECTED_SUITE(a);
    RUN_SELECTED_SUITE(b);
    RUN_SELECTED_SUITE_PERF(slow);
#ifdef _WIN32
    RUN_SELECTED_SUITE(win);
#endif
    return 0;
}
"""


def git(*args):
    return subprocess.run(["git", "-C", str(reg_root), "-c", "user.name=t", "-c", "user.email=t@t",
                           "-c", "core.autocrlf=false", "-c", "commit.gpgsign=false", *args],
                          check=True, capture_output=True, text=True).stdout.strip()


def commit(makefile, main_c):
    (reg_root / "Makefile.cbm").write_bytes(makefile.encode("utf-8"))
    (reg_root / "tests" / "test_main.c").write_bytes(main_c.encode("utf-8"))
    git("add", "-A")
    git("commit", "-q", "--allow-empty", "-m", "x")
    return git("rev-parse", "HEAD")


def edited(text, edits):
    for old, new in edits:
        if text.count(old) != 1:
            failures.append(f"registration: the fixture edit {old!r} must match once")
        text = text.replace(old, new)
    return text


def with_base(files, base, fmt="json"):
    """The selector run on `files` with --base."""
    proc = subprocess.run([bash, str(reg_selector), "--format", fmt, "--expect-files",
                           str(len(files)), "--base", base],
                          input="".join(f + "\n" for f in files), capture_output=True, text=True)
    return proc.returncode, proc.stdout, proc.stderr


git("init", "-q")
reg_base = commit(MAKEFILE, MAIN_C)
ADD_LIST = [("    tests/test_b.c\n", "    tests/test_b.c \\\n    tests/test_new.c\n")]
ADD_SUITE = [("suite_b(void);\n", "suite_b(void);\nextern void suite_new(void);\n"),
             ("SUITE(b);\n", "SUITE(b);\n    RUN_SELECTED_SUITE(new);\n")]
MK, MC = "Makefile.cbm", "tests/test_main.c"
# label, Makefile.cbm edits, test_main.c edits, other changed files, and the
# file list that must select the same tier and lanes.
for label, mk, mc, others, same_as in (
        ("a new test file and suite", ADD_LIST, ADD_SUITE, ["tests/test_new.c"], ["tests/test_new.c"]),
        ("only the source list", ADD_LIST, [], [], ["tests/test_new.c"]),
        ("only the suite", [], ADD_SUITE, [], ["tests/test_new.c"]),
        ("a one-line source list", [("tests/test_two.c\n", "tests/test_two.c tests/repro/r.c\n")],
         [], [], ["tests/repro/r.c"]),
        ("a suite after a comment", [],
         [("    RUN_SELECTED_SUITE(a);\n", "    RUN_SELECTED_SUITE(z);\n    RUN_SELECTED_SUITE(a);\n")],
         [], ["tests/test_new.c"]),
        ("a production source", [("src/pipeline/b.c\n", "src/pipeline/b.c src/pipeline/c.c\n")],
         [], [], ["src/pipeline/c.c"]),
        ("a platform source", [("src/pipeline/b.c\n", "src/pipeline/b.c src/daemon/c.c\n")],
         [], [], ["src/daemon/c.c"]),
        ("a pipeline change besides", ADD_LIST, ADD_SUITE, ["src/pipeline/a.c"],
         ["src/pipeline/a.c", "tests/test_new.c"])):
    commit(edited(MAKEFILE, mk), edited(MAIN_C, mc))
    files = ([MK] if mk else []) + ([MC] if mc else []) + others
    rc, out, err = with_base(files, reg_base)
    want = json.loads(run([], "".join(f + "\n" for f in same_as))[1])
    # A newly listed file keeps license-gate on top of what its path selects.
    if mk:
        want["lanes"] = sorted(set(want["lanes"]) | {"license-gate"})
    got = json.loads(out) if rc == 0 else {}
    if [got.get(k) for k in ("tier", "full", "lanes")] != [want["tier"], False, want["lanes"]]:
        failures.append(f"registration: {label} must select what {same_as} selects, "
                        f"got {out.strip()} {err.strip()}")

for label, mk, mc in (
        ("a flag", [("-O2", "-O3")], []),
        ("a flag next to a registration", [("-O2", "-O3"), *ADD_LIST], []),
        ("a recipe", [("\t$(CC)", "\t@$(CC)")], []),
        # The shell drops a continuation in a recipe without leaving a space.
        ("a recipe continued where a space was, next to a registration",
         [("if [ -f", "if [\\\n-f"), *ADD_LIST], ADD_SUITE),
        ("a NUL byte in place of a continuation", [("; \\\n", "; \0"), *ADD_LIST], ADD_SUITE),
        ("a new list", [("TEST_ONE_SRCS =", "TEST_C_SRCS = tests/c.c\nTEST_ONE_SRCS =")], []),
        ("a renamed list", [("TEST_ONE_SRCS =", "TEST_1_SRCS =")], []),
        ("a := list", [("src/foundation/x.c", "src/foundation/x.c src/foundation/y.c")], []),
        ("a list of lists", [(" $(TEST_ONE_SRCS)\n", "\n")], []),
        ("a variable as an entry", [("tests/test_two.c", "tests/test_two.c $(X)")], []),
        ("a function call as an entry", [("tests/test_two.c", "$(shell x) tests/test_two.c")], []),
        ("a comment in a list", [("tests/test_two.c", "tests/test_two.c # tests/c.c")], []),
        ("an entry that is no C source", [("tests/test_two.c", "tests/test_two.c tests/x.S")], []),
        ("an entry that leaves the tree", [("tests/test_two.c", "tests/test_two.c tests/../x.c")], []),
        ("a duplicate entry", [("tests/test_two.c", "tests/test_two.c tests/test_two.c")], []),
        ("a new order", [("tests/test_one.c tests/test_two.c", "tests/test_two.c tests/test_one.c")], []),
        ("only layout", [("tests/test_one.c tests", "tests/test_one.c  tests")], []),
        ("a continuation that swallows a line", [("    tests/test_b.c\n", "    tests/test_b.c \\\n")], []),
        ("a vendored source", [("tests/test_two.c", "tests/test_two.c vendored/x/x.c")], []),
        ("a memory-core source", [("src/pipeline/b.c", "src/pipeline/b.c src/foundation/mem_x.c")], []),
        ("harness code", [], [("isolate();", "isolate_more();")]),
        ("harness code next to a suite", [], [("isolate();", "isolate_more();"), *ADD_SUITE]),
        ("a registration next to a flag", [("-O2", "-O3")], ADD_SUITE),
        ("a suite before the isolation", [], [("    isolate();\n", "    RUN_SELECTED_SUITE(z);\n    isolate();\n")]),
        ("a suite as the first one", [],
         [("    RUN_SELECTED_SUITE(runner", "    RUN_SELECTED_SUITE(z);\n    RUN_SELECTED_SUITE(runner")]),
        # The TSan and MSan lanes name suites by hand, so a name that goes away
        # has to reach them.
        ("a removed suite", [], [("extern void suite_b(void);\n", ""),
                                 ("    RUN_SELECTED_SUITE(b);\n", "")]),
        ("a removed test and suite", [("    tests/test_a.c \\\n", "")],
         [("extern void suite_b(void);\n", ""), ("    RUN_SELECTED_SUITE(b);\n", "")]),
        ("a renamed suite", [], [("extern void suite_b(void);", "extern void suite_c(void);"),
                                 ("RUN_SELECTED_SUITE(b);", "RUN_SELECTED_SUITE(c);")]),
        ("the isolation suite removed", [], [("    RUN_SELECTED_SUITE(runner_isolation);\n", "")]),
        ("a perf suite", [], [("    RUN_SELECTED_SUITE_PERF(slow);\n", "")]),
        ("a suite turned into a perf suite", [], [("RUN_SELECTED_SUITE(b)", "RUN_SELECTED_SUITE_PERF(b)")]),
        ("a suite in an #if block", [], [("#ifdef _WIN32\n", "#ifdef _WIN32\n    RUN_SELECTED_SUITE(z);\n")]),
        ("a suite in a new #if block", [],
         [("SUITE(b);\n", "SUITE(b);\n#if X\n    RUN_SELECTED_SUITE(z);\n#endif\n")]),
        ("a condition on a suite", [],
         [("    RUN_SELECTED_SUITE(b);\n", "    if (x) RUN_SELECTED_SUITE(b);\n")]),
        ("suites in a new order", [],
         [("    RUN_SELECTED_SUITE(a);\n    RUN_SELECTED_SUITE(b);\n",
           "    RUN_SELECTED_SUITE(b);\n    RUN_SELECTED_SUITE(a);\n")]),
        ("a suite registered twice", [],
         [("    RUN_SELECTED_SUITE(b);\n", "    RUN_SELECTED_SUITE(b);\n    RUN_SELECTED_SUITE(b);\n")]),
        ("a production source listed under docs/",
         [("src/pipeline/b.c\n", "src/pipeline/b.c docs/x.c\n")], []),
        ("a production source listed under tests/",
         [("src/pipeline/b.c\n", "src/pipeline/b.c tests/x.c\n")], []),
        ("a test list entry under src/", [("tests/test_two.c", "tests/test_two.c src/pipeline/c.c")], []),
        ("a suite moved into an #if block while one is added", [],
         [("    RUN_SELECTED_SUITE(b);\n", "    RUN_SELECTED_SUITE(z);\n"),
          ("#ifdef _WIN32\n", "#ifdef _WIN32\n    RUN_SELECTED_SUITE(b);\n")]),
        ("a suite moved behind the end of the list while one is added", [],
         [("SUITE(a);\n", "SUITE(a);\n    RUN_SELECTED_SUITE(z);\n"),
          ("    RUN_SELECTED_SUITE(win);\n", ""),
          ("    return 0;\n", "    return 0;\n    RUN_SELECTED_SUITE(win);\n")]),
        ("an entry added to a $(filter-out ...) list",
         [("$(filter-out src/foundation/f.c,", "$(filter-out src/pipeline/a.c src/foundation/f.c,")], []),
        ("no difference at all", [], [])):
    commit(edited(MAKEFILE, mk), edited(MAIN_C, mc))
    files = ([MK] if mk else []) + ([MC] if mc else []) or [MK, MC]
    rc, out, err = with_base(files, reg_base)
    got = json.loads(out) if rc == 0 else {}
    if got.get("full") is not True or set(got["lanes"]) != FULL:
        failures.append(f"registration: {label} must stay FULL, got {out.strip()} {err.strip()}")

commit(edited(MAKEFILE, ADD_LIST), edited(MAIN_C, ADD_SUITE))
for label, files, base in (("an unknown base", [MK, MC], "0" * 40),
                           ("tests/test_framework.h", [MK, MC, "tests/test_framework.h"], reg_base),
                           ("a workflow", [MK, ".github/workflows/pr.yml"], reg_base)):
    rc, out, err = with_base(files, base)
    if rc != 0 or not json.loads(out)["full"]:
        failures.append(f"registration: {label} must stay FULL, got {out.strip()} {err.strip()}")
if "full=false" not in with_base([MK, MC], reg_base, "github-output")[1].splitlines():
    failures.append("registration: the github-output form must say full=false")
rc, out, _ = run(["--base", reg_base, "--batch", str(batch)])
if rc != 2:
    failures.append("--base with --batch must be a usage error (exit 2)")
rc, _, err = with_base([MK], "")
if rc != 2 or "Please consult --help." not in err:
    failures.append("--base with an empty value must be a usage error (exit 2)")

if failures:
    print("LANE SELECTOR CONTRACT VIOLATED:")
    for failure in failures:
        print(f"  {failure}")
    sys.exit(1)
print(f"lane-selector contract OK ({len(cases)} cases, determinism, "
      f"channels, universe of {len(UNIVERSE)} lanes)")
PY
