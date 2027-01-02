#!/usr/bin/env bash
# test.sh — THE canonical test leg. Every venue (local ladder, PR CI, dry run,
# release) runs tests through this file; iteration happens through its flags,
# never through a second entry point.

set -euo pipefail

# The activation tests refuse group-writable files, so the caller's umask must
# not decide the modes of the build and the fixtures (#1483).
umask 022

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

usage() {
    cat <<'EOF'
Usage: scripts/test.sh [--suites LIST | --tsan | --contracts-only] [--arch ARCH] [VAR=VAL ...]

The canonical test entry: identical in local CI, PR CI, dry run and release.
DEFAULT (no --suites) is exactly what CI runs: static contract checks
(Step 0a-0t), a CLEAN sanitizer build, every suite via the parallel harness,
then the prod-binary regression guards (Steps 4-6).

Modes:
  (default)      The venue leg. Clean build (scripts/clean.sh) + all suites +
                 all contract steps. This is the shape every gate runs.
  --suites LIST  ITERATION mode: comma- or space-separated suite names, e.g.
                 --suites daemon,daemon_ipc. Rebuilds the test-runner
                 INCREMENTALLY (make dependency tracking, no clean) and runs
                 only those suites — seconds, not minutes. Skips the contract
                 steps and prod-binary guards; the full default run remains
                 the merge gate. Suite names: build/c/test-runner --list-suites.
  --tsan         ThreadSanitizer leg (data-race gate): builds and runs the
                 widened TSan runner via make test-tsan — the same leg CI's
                 tsan jobs and the compose test-tsan service run.
  --contracts-only
                 Only the static contract steps (Step 0*) of the default leg:
                 no compiler, no build, no suites. PR CI runs this for
                 docs-only and non-product changes (tiers T0a, T0b).

Options:
  --arch ARCH    Force target arch (arm64 | x86_64), e.g. under Rosetta.
  -h, --help     This text.

Make passthrough (VAR=VAL, forwarded verbatim):
  CC= CXX=       Compiler override, e.g. CC=gcc-14 CXX=g++-14.
  BUILD_DIR=     Build in an isolated directory (containers/sanitizer variants).
  SANITIZE=      Override sanitizer flags. Platform defaults when unset:
                 unix/CLANG64 use the Makefile's ASan+UBSan test flags;
                 CLANGARM64 (Windows on ARM, no ASan runtime) gets CI's
                 trap-UBSan set (-fsanitize=undefined -fsanitize-trap=undefined
                 -fstack-protector-strong -fno-omit-frame-pointer) applied HERE
                 so local and CI build identical test binaries. Pass SANITIZE=
                 (empty) for a plain build when debugging a trap.

Environment:
  CBM_TEST_SEQUENTIAL=1   Single-process runner instead of the parallel harness.
  CBM_RUN_HANG_TEST=1     Opt-in C++ index-hang regression (#410, needs prod).
  CBM_NO_CCACHE=1         Disable the content-verified compiler cache.
  CBM_TEST_SHARD/_LEG     Set by CI's sharded legs; leave unset locally.
  CBM_TEST_SELECTION_DIR  PR CI's test selection (smart CI): a directory with
                          test-only.txt (suite / suite:test lines) and
                          optional-suites.txt. Narrows the parallel suite step
                          only; contract steps and CBM_TEST_SEQUENTIAL=1 runs
                          keep running everything.

Examples:
  scripts/test.sh                          # the full venue leg (what CI runs)
  scripts/test.sh --suites daemon_ipc      # one suite, incremental, seconds
  scripts/test.sh --suites "arena hash_table" CC=clang CXX=clang++
  scripts/test.sh SANITIZE= --suites daemon_ipc # plain build for trap debugging
EOF
}

# Parse --help / --suites / --tsan / --arch before sourcing env.sh.
# STRICT: an unknown flag or a stray word is an immediate usage error, never
# silently swallowed — agents must know exactly what a run will do.
SUITES=""
TSAN=0
CONTRACTS_ONLY=0
prev_arg=""
for arg in "$@"; do
    case "$arg" in
        -h|--help) usage; exit 0 ;;
        --tsan) :;;
        --contracts-only) :;;
        --suites) :;; # next arg is the value, handled below
        --suites=*) SUITES="${arg#--suites=}" ;;
        --arch) :;; # next arg is the value, handled below
        --arch=*) :;; # handled below
        -*)
            echo "test.sh: unknown option '$arg'. Please consult --help." >&2
            exit 2
            ;;
        arm64|x86_64)
            if [[ "${prev_arg:-}" != "--arch" && "${prev_arg:-}" != "--suites" ]]; then
                echo "test.sh: unexpected argument '$arg' (did you mean --arch $arg?). Please consult --help." >&2
                exit 2
            fi
            ;;
        *=*) :;; # VAR=VAL make passthrough, validated below
        *)
            if [[ "${prev_arg:-}" != "--suites" ]]; then
                echo "test.sh: unexpected argument '$arg'. Please consult --help." >&2
                exit 2
            fi
            ;;
    esac
    prev_arg="$arg"
done
for arg in "$@"; do
    case "$arg" in
        --tsan) TSAN=1 ;;
        --contracts-only) CONTRACTS_ONLY=1 ;;
        arm64|x86_64)
            if [[ "${prev_arg2:-}" == "--arch" ]]; then
                export CBM_ARCH="$arg"
            fi
            ;;
        *)
            if [[ "${prev_arg2:-}" == "--suites" ]]; then
                SUITES="$arg"
            fi
            ;;
    esac
    prev_arg2="$arg"
done
# Normalize comma separation to the runner's space-separated argv form.
SUITES="${SUITES//,/ }"
case "${prev_arg:-}" in
    --suites|--arch)
        echo "test.sh: '$prev_arg' needs a value. Please consult --help." >&2
        exit 2
        ;;
esac
if [ "$TSAN" -eq 1 ] && [ -n "$SUITES" ]; then
    echo "test.sh: --tsan and --suites are separate modes (the TSan leg has its own suite set). Please consult --help." >&2
    exit 2
fi
if [ "$CONTRACTS_ONLY" -eq 1 ] && { [ "$TSAN" -eq 1 ] || [ -n "$SUITES" ]; }; then
    echo "test.sh: --contracts-only is its own mode (no build, no suites). Please consult --help." >&2
    exit 2
fi
prev_arg=""

# Also support --arch=value
for arg in "$@"; do
    case "$arg" in
        --arch=*) export CBM_ARCH="${arg#--arch=}" ;;
    esac
done

# shellcheck source=env.sh
source "$ROOT/scripts/env.sh"
# shellcheck source=path-safety.sh
source "$ROOT/scripts/path-safety.sh"

# Forward CC/CXX and collect make-passthrough args. BUILD_DIR is honored for
# the explicit target path below so containerized legs can build in their own
# directory instead of clobbering the host's native build/c artifacts.
# MAKE_ARGS is an ARRAY so a VAR=VAL whose value contains spaces (the
# windows-11-arm leg passes SANITIZE with four flags) survives as ONE make
# argument. The old string accumulation re-split it at every expansion and
# make swallowed the second flag's leading -f as its makefile option.
MAKE_ARGS=()
BUILD_DIR="build/c"
SANITIZE_GIVEN=0
SANITIZE_VALUE=""
prev_arg=""
for arg in "$@"; do
    case "$arg" in
        CC=*|CXX=*) export "${arg}" ;;
        --arch|--arch=*) ;; # already handled
        arm64|x86_64) ;; # already handled
        --tsan|--contracts-only) ;; # already handled
        --suites|--suites=*) ;; # already handled (value skipped via prev_arg below)
        BUILD_DIR=*) BUILD_DIR="${arg#BUILD_DIR=}"; MAKE_ARGS+=("$arg") ;;
        SANITIZE=*)
            SANITIZE_GIVEN=1
            SANITIZE_VALUE="${arg#SANITIZE=}"
            MAKE_ARGS+=("$arg")
            ;;
        *=*)
            if [[ "${prev_arg:-}" != "--suites" ]]; then
                MAKE_ARGS+=("$arg") # forward any VAR=VAL to make
            fi
            ;;
    esac
    prev_arg="$arg"
done

# Platform default absorbed FROM CI (previously inline in _test.yml, so the
# local arm64 leg silently built without it — that divergence is why the SQLite
# page-cache misalignment was fatal only on the windows-11-arm runner): native
# ARM64 Windows has no ASan runtime, so its sanitizer gate is UBSan in trap
# mode + stack protector. Applied here, once, for every venue; an explicit
# SANITIZE=... (or SANITIZE=) argument overrides.
if [ "$SANITIZE_GIVEN" -eq 0 ] && [ "${MSYSTEM:-}" = "CLANGARM64" ]; then
    MAKE_ARGS+=("SANITIZE=-fsanitize=undefined -fsanitize-trap=undefined -fstack-protector-strong -fno-omit-frame-pointer")
fi

# ASan stack-use-after-return runs in the test-diag lane only (_test.yml and
# `make -f Makefile.cbm diag` set detect_stack_use_after_return=1). gcc's
# libasan turns it ON by default, and on aarch64 gcc 13/14 never clear a freed
# fake frame's in-use flag: past 8,192 frames per size class every instrumented
# call scans that flag array and the check stops detecting anything (gcc arm64
# ran `extraction` in 688 s, amd64 in 16 s). Off here; an explicit setting wins.
case "${ASAN_OPTIONS:-}" in
    *detect_stack_use_after_return*) ;;
    *) ASAN_OPTIONS="${ASAN_OPTIONS:+$ASAN_OPTIONS:}detect_stack_use_after_return=0" ;;
esac
export ASAN_OPTIONS

EXPECTED_SANITIZED=1
if [ "$SANITIZE_GIVEN" -eq 1 ]; then
    case "$SANITIZE_VALUE" in
        *[![:space:]]*) EXPECTED_SANITIZED=1 ;;
        *) EXPECTED_SANITIZED=0 ;;
    esac
fi

# Refuse to run suites when the built runner disagrees with the lane that
# produced it. Exact output keeps missing, duplicate, or future unhandled
# fields fail-closed instead of silently weakening the gate.
assert_test_runner_build_config() {
    local runner="$1"
    local expected_sanitized="$2"
    local expected="sanitized=$expected_sanitized test_seams=1"
    local marker="__cbm_build_config_end__"
    local captured=""
    local actual=""
    local probe_ok=0

    if captured="$("$runner" --build-config && printf '%s' "$marker")"; then
        probe_ok=1
        actual="${captured%"$marker"}"
    else
        actual="$captured"
    fi
    if [ "$probe_ok" -ne 1 ] || [ "$actual" != "$expected"$'\n' ]; then
        local reported="${actual//$'\n'/\\n}"
        printf 'ERROR: build config mismatch for %s\n' "$runner" >&2
        printf '  expected: %s\n' "$expected" >&2
        printf '  reported: %s\n' "${reported:-<empty>}" >&2
        printf '%s\n' 'Refusing to run suites; check sanitizer flags and CBM_SANITIZED_BUILD wiring.' >&2
        return 1
    fi
}

print_env "test.sh" --cpu

# ── TSan mode (--tsan): the data-race gate ──
# One entry for every venue: CI's tsan jobs and the compose test-tsan service
# both run this instead of carrying their own make invocation.
if [ "$TSAN" -eq 1 ]; then
    echo "=== test.sh: TSan leg (make test-tsan) ==="
    make -j"$NPROC" -f Makefile.cbm "$BUILD_DIR/test-runner-tsan" ${MAKE_ARGS[@]+"${MAKE_ARGS[@]}"}
    # make leaves an up-to-date runner alone, with the mode of an earlier umask;
    # the pattern takes in the image probe beside it, which the tests install.
    # The folder too: the source check refuses a group-writable one.
    chmod go-w "$BUILD_DIR" "$BUILD_DIR"/test-runner-tsan*
    assert_test_runner_build_config "$BUILD_DIR/test-runner-tsan" 1
    make -f Makefile.cbm test-tsan ${MAKE_ARGS[@]+"${MAKE_ARGS[@]}"}
    exit "$?"
fi

# ── Iteration mode (--suites): incremental rebuild + subset run ──
# The documented fast path: no clean, no contract steps, no prod-binary
# guards — those all still gate every merge through the default full run.
if [ -n "$SUITES" ]; then
    echo "=== test.sh: ITERATION mode — suites: $SUITES (incremental build) ==="
    make -j"$NPROC" -f Makefile.cbm "$BUILD_DIR/test-runner" ${MAKE_ARGS[@]+"${MAKE_ARGS[@]}"}
    chmod go-w "$BUILD_DIR" "$BUILD_DIR"/test-runner*
    assert_test_runner_build_config "$BUILD_DIR/test-runner" "$EXPECTED_SANITIZED"
    # shellcheck disable=SC2086  # suite list is deliberately word-split
    "$BUILD_DIR/test-runner" $SUITES
    exit "$?"
fi

# Secondary shards (CBM_TEST_SHARD=i/N with i > 1) run on the identical OS,
# arch, compiler, and commit as shard 1/N. Shard 1/N runs and gates all
# leg-level static contracts (Step 0) and binary/security guards (Steps 2b, 2c,
# 3a, 5, 6); skipping those duplicate steps on shards 2..N saves 3-7.5 minutes
# per secondary shard with zero coverage loss (ci-ok + shard-completeness
# require shard 1/N to pass).
SECONDARY_SHARD=0
if [ "$CONTRACTS_ONLY" -eq 0 ] && [ "${CBM_TEST_SEQUENTIAL:-0}" != "1" ] &&
    [ -n "${CBM_TEST_SHARD:-}" ]; then
    case "$CBM_TEST_SHARD" in
        [0-9]*/[0-9]*)
            shard_i="${CBM_TEST_SHARD%%/*}"
            shard_n="${CBM_TEST_SHARD##*/}"
            if [ "$shard_n" -gt 1 ] && [ "$shard_i" -gt 1 ]; then
                SECONDARY_SHARD=1
            fi
            ;;
    esac
fi

# Step 0: fast build/security harness regressions run before the compiler-heavy
# suite. Each contract script is self-contained (reads the repo read-only and
# isolates any scratch files under mktemp), so running them in parallel across
# $NPROC workers cuts Step 0 wall time by ~4x (especially on Windows MSYS2)
# with identical coverage and deterministic Step 0a..0z8 output ordering.
# Set CBM_CONTRACTS_SEQUENTIAL=1 to run them serially.
if [ "$SECONDARY_SHARD" -eq 1 ]; then
    echo "=== Step 0: skipped on secondary shard $CBM_TEST_SHARD (gated by shard 1) ==="
else
CONTRACT_JOBS="$NPROC"
if [ "${CBM_CONTRACTS_SEQUENTIAL:-0}" = "1" ]; then
    CONTRACT_JOBS=1
fi
python3 - "$ROOT" "$BASH" "$CONTRACT_JOBS" <<'PY'
from __future__ import annotations

import concurrent.futures
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile

root = pathlib.Path(sys.argv[1])
bash_bin = sys.argv[2]
jobs = max(1, int(sys.argv[3]))

# (canonical banner, script path relative to repo root, weight for LPT order)
CONTRACTS = [
    ("Step 0a: build directory safety contract", "tests/test_build_dir_safety.sh", 10),
    ("Step 0b: Windows VM worktree sync contract", "tests/test_vm_worktree_manifest.sh", 2),
    ("Step 0c: UI development proxy security contract", "tests/test_ui_dev_proxy_security.sh", 1),
    ("Step 0d: daemon soak recovery contract", "tests/test_soak_daemon_recovery_contract.sh", 1),
    ("Step 0d2: soak harness runtime isolation contract (#1696)", "tests/test_soak_runtime_isolation_contract.sh", 8),
    ("Step 0e: Windows launcher bundle contract", "tests/test_windows_bundle_contract.sh", 1),
    ("Step 0e2: activation refusal diagnostic contract", "tests/test_activation_diagnostic_contract.sh", 1),
    ("Step 0e3: security gate fail-closed contract", "tests/test_security_gate_fail_closed.sh", 1),
    ("Step 0e4: memory-analyzer gate warning-suffix contract (#2442)", "tests/test_lint_mem_gate.sh", 1),
    ("Step 0f: tree-sitter runtime Makefile dependencies", "tests/test_makefile_ts_runtime_dependencies.sh", 136),
    ("Step 0g: security fuzz harness self-test", "tests/test_security_fuzz_harness.sh", 61),
    ("Step 0g2: memlab harness runtime isolation contract (#1696)", "tests/test_memlab_runtime_isolation_contract.sh", 3),
    ("Step 0h: smoke release-fixture contract", "tests/test_smoke_fixture_contract.sh", 2),
    ("Step 0i: parallel suite scheduler contract", "tests/test_parallel_harness_contract.sh", 10),
    ("Step 0i2: suite failure-report contract", "tests/test_failure_report_contract.sh", 4),
    ("Step 0i3: benchmark harness runtime isolation contract (#1696)", "tests/test_benchmark_runtime_isolation_contract.sh", 7),
    ("Step 0j: venue parity contract (one harness, every venue)", "tests/test_venue_parity_contract.sh", 6),
    ("Step 0k: spawn console-window contract (#1427)", "tests/test_spawn_no_window_contract.sh", 1),
    ("Step 0l: release archive extractor contract", "tests/test_release_archive_extractor_contract.sh", 2),
    ("Step 0m: VirusTotal release-notes + evidence contract", "tests/test_vt_release_notes_contract.sh", 2),
    ("Step 0n: VirusTotal gate policy contract", "tests/test_vt_gate_policy_contract.sh", 9),
    ("Step 0o: MCPB bundle contract (#1246)", "tests/test_mcpb_bundle_contract.sh", 10),
    ("Step 0p: MCPB registry entries contract (#1246)", "tests/test_mcpb_registry_entries_contract.sh", 1),
    ("Step 0q: release candidate derivation contract", "tests/test_release_candidate_derivation_contract.sh", 3),
    ("Step 0r: VirusTotal candidate-selection contract", "tests/test_vt_candidate_selection_contract.sh", 4),
    ("Step 0s: release gate-chain ordering contract", "tests/test_release_gate_chain_contract.sh", 1),
    ("Step 0s2: release plan (version, channel, environment) contract", "tests/test_release_plan_contract.sh", 4),
    ("Step 0s3: release-candidate reconcile contract", "tests/test_rc_reconcile_contract.sh", 1),
    ("Step 0s4: release retry policy contract", "tests/test_release_retry_policy_contract.sh", 3),
    ("Step 0s4b: release retry controller contract", "tests/test_release_retry_controller_contract.sh", 1),
    ("Step 0s5: release flow wiring contract", "tests/test_release_rc_flow_contract.sh", 1),
    ("Step 0t: test runtime isolation contract (#1691)", "tests/test_runtime_isolation_contract.sh", 2),
    ("Step 0t2: smoke harness runtime isolation contract (#1696)", "tests/test_smoke_runtime_isolation_contract.sh", 2),
    ("Step 0u: shell line-ending contract", "tests/test_shell_line_endings.sh", 1),
    ("Step 0v: nomic blob generator contract", "tests/test_nomic_blob_generator_contract.sh", 1),
    ("Step 0w: published language-count contract", "tests/test_language_count_contract.sh", 14),
    ("Step 0x: packaging version-metadata contract", "tests/test_version_metadata_contract.sh", 5),
    ("Step 0x2: installer Android/Termux guard contract (#1202)", "tests/test_install_android_guard.sh", 1),
    ("Step 0y: VM leg verdict contract", "tests/test_vm_verdict_contract.sh", 2),
    ("Step 0y2: isolated Windows venue contract", "tests/test_vm_isolation_contract.sh", 1),
    ("Step 0y3: setup scripts install through the installers' verified path", "tests/test_setup_scripts_contract.sh", 1),
    ("Step 0z: PR lane selector contract", "tests/test_select_lanes.sh", 26),
    ("Step 0z1: CodeQL retraces affected prebuilt objects", "tests/test_codeql_retrace.sh", 35),
    ("Step 0z2: lane selector history replay", "scripts/test-impact/replay-selector.sh", 1),
    ("Step 0z3: lane-aware aggregate gates (ci-ok, shard union)", "tests/test_lane_gate_contract.sh", 10),
    ("Step 0z4: lane wiring (PRs select, dry run and release run all)", "tests/test_lane_wiring_contract.sh", 1),
    ("Step 0z5: test-impact shadow prediction contract", "tests/test_test_impact_predict.sh", 2),
    ("Step 0z6: per-test coverage map builder contract", "tests/test_coverage_map.sh", 12),
    ("Step 0z7: incremental coverage map merge contract", "tests/test_coverage_merge.sh", 1),
    ("Step 0z8: test selection (answer -> runner filter) contract", "tests/test_test_impact_selection.sh", 4),
    ("Step 0z9: Windows crash dumps (x64 test job, PR and main)", "tests/test_windows_crash_dumps_contract.sh", 1),
]

# Redirect each child to a temp file rather than a PIPE so an orphaned
# grandchild (e.g. Windows pipe-holder helper) can never block subprocess.run
# waiting for pipe EOF after the contract script itself has exited.
# Use mkdtemp + ignore_errors cleanup so an inherited Windows handle cannot
# raise WinError 32 on teardown.
log_root = tempfile.mkdtemp(prefix="cbm-step0-")
try:
    log_dir = pathlib.Path(log_root)

    def run_one(item: tuple[int, str, str]) -> tuple[int, int, str]:
        idx, _label, rel = item
        popen_kw: dict[str, object] = {}
        if os.name == "nt":
            popen_kw["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
        else:
            popen_kw["start_new_session"] = True
        log_path = log_dir / f"step0-{idx}.log"
        with open(log_path, "wb") as lf:
            proc = subprocess.run(
                [bash_bin, str(root / rel)],
                stdout=lf,
                stderr=subprocess.STDOUT,
                **popen_kw,
            )
        out = log_path.read_text(encoding="utf-8", errors="replace")
        return idx, proc.returncode, out

    # Schedule heaviest contracts first (LPT) to avoid long tail stragglers.
    scheduled = sorted(
        [(idx, label, rel, weight) for idx, (label, rel, weight) in enumerate(CONTRACTS)],
        key=lambda x: (-x[3], x[0]),
    )

    results: dict[int, tuple[int, str]] = {}
    if jobs == 1:
        for idx, (label, rel, _weight) in enumerate(CONTRACTS):
            print(f"=== {label} ===", flush=True)
            _, rc, out = run_one((idx, label, rel))
            if out:
                sys.stdout.write(out)
                sys.stdout.flush()
            if rc != 0:
                sys.exit(rc)
    else:
        with concurrent.futures.ThreadPoolExecutor(max_workers=jobs) as pool:
            futs = [pool.submit(run_one, (idx, label, rel)) for idx, label, rel, _ in scheduled]
            for fut in concurrent.futures.as_completed(futs):
                idx, rc, out = fut.result()
                results[idx] = (rc, out)

        failed = []
        for idx, (label, rel, _weight) in enumerate(CONTRACTS):
            rc, out = results[idx]
            print(f"=== {label} ===", flush=True)
            if out:
                sys.stdout.write(out)
            if rc != 0:
                failed.append((label, rel, rc))
        if failed:
            for label, rel, rc in failed:
                print(f"FAIL: {label} ({rel}) exited {rc}", file=sys.stderr)
            sys.exit(1)
finally:
    shutil.rmtree(log_root, ignore_errors=True)
PY
fi

if [ "$CONTRACTS_ONLY" -eq 1 ]; then
    echo "=== test.sh: contracts-only — every contract step passed ==="
    exit 0
fi

# Verify compiler supports target arch
verify_compiler "$CC"

# Step 1: Clean (scoped to this leg's build directory)
BUILD_DIR="$BUILD_DIR" scripts/clean.sh

# Step 2 + 3: Build, then run every suite as parallel processes (identical
# gate quality — see the ZERO-LOSS CONTRACT in scripts/run-tests-parallel.sh:
# the suite set is enumerated from the runner itself and union-guarded, and
# pass/fail/skip totals aggregate to the same numbers as the sequential run).
# CBM_TEST_SEQUENTIAL=1 restores the single-process runner.
make -j"$NPROC" -f Makefile.cbm "$BUILD_DIR/test-runner" ${MAKE_ARGS[@]+"${MAKE_ARGS[@]}"}
chmod go-w "$BUILD_DIR"/test-runner*
assert_test_runner_build_config "$BUILD_DIR/test-runner" "$EXPECTED_SANITIZED"

# Step 2b: per-test selection process regression. CBM_TEST_ONLY must run exactly
# the tests it names and fail on a token that matches nothing; a suite cannot
# assert that about the runner executing it. Runs against the runner just built
# and BEFORE the suites: it takes seconds, and a selection that silently drops
# tests is a property of the harness every later result depends on.
if [ "$SECONDARY_SHARD" -eq 0 ]; then
    echo "=== Step 2b: per-test selection regression (CBM_TEST_ONLY) ==="
    CBM_TEST_RUNNER="$ROOT/$BUILD_DIR/test-runner" bash "$ROOT/tests/test_harness_test_only.sh"
    # Step 2c: PR CI's test selection (smart CI) through the parallel harness — the
    # selected suites only, unknown suites and tests fail, conditional ones drop.
    echo "=== Step 2c: parallel-harness test selection regression ==="
    CBM_TEST_RUNNER="$ROOT/$BUILD_DIR/test-runner" bash "$ROOT/tests/test_harness_selection.sh"
fi

# PR CI's test selection (smart CI, the select-tests job) narrows the parallel
# suite step and nothing else (scripts/run-tests-parallel.sh). A selection that
# was promised but is missing is a plumbing fault: fail, never run silently.
SELECTION_ENV=()
if [ -n "${CBM_TEST_SELECTION_DIR:-}" ]; then
    selection_dir="$CBM_TEST_SELECTION_DIR"
    if command -v cygpath > /dev/null 2>&1; then
        selection_dir="$(cygpath -u "$selection_dir")"
    fi
    if [ ! -s "$selection_dir/test-only.txt" ]; then
        echo "FAIL: CBM_TEST_SELECTION_DIR=$CBM_TEST_SELECTION_DIR holds no test-only.txt" >&2
        exit 1
    fi
    SELECTION_ENV=(CBM_TEST_SELECTION_FILE="$selection_dir/test-only.txt")
    if [ -f "$selection_dir/optional-suites.txt" ]; then
        SELECTION_ENV+=(CBM_TEST_SELECTION_OPTIONAL="$selection_dir/optional-suites.txt")
    fi
    if [ "${CBM_TEST_SEQUENTIAL:-0}" = "1" ]; then
        echo "test.sh: CBM_TEST_SEQUENTIAL=1 runs every test; the selection narrows the parallel harness only"
    fi
fi

if [ "${CBM_TEST_SEQUENTIAL:-0}" = "1" ]; then
    make -f Makefile.cbm test ${MAKE_ARGS[@]+"${MAKE_ARGS[@]}"}
else
    env ${SELECTION_ENV[@]+"${SELECTION_ENV[@]}"} \
        make -f Makefile.cbm test-par ${MAKE_ARGS[@]+"${MAKE_ARGS[@]}"}
fi

if [ "$SECONDARY_SHARD" -eq 1 ]; then
    echo "=== Steps 3a/5/6: skipped on secondary shard $CBM_TEST_SHARD (gated by shard 1) ==="
    echo "=== All tests passed ==="
    exit 0
fi

# Step 3a: the runner must ignore an inherited git repository environment
# (#2003: the pre-commit hook exports GIT_DIR, which overrides `git -C` and
# pointed fixture git commands at the committer's real repository).
echo "=== Step 3a: inherited git environment isolation (#2003) ==="
bash "$ROOT/tests/test_git_env_isolation_contract.sh" "$ROOT/$BUILD_DIR/test-runner"

# Step 4: C++ large-TU index-hang regression guard (#410). Runs the PROD binary
# in a subprocess with a wall-clock timeout — a hang must fail, not block the run.
# Opt-in via CBM_RUN_HANG_TEST=1 (it needs the prod binary, which the ASan unit
# run above does not build). Skipped by default so the fast unit run stays fast.
if [ "${CBM_RUN_HANG_TEST:-0}" = "1" ]; then
    echo "=== Step 4: C++ index-hang regression (#410) ==="
    bash "$ROOT/tests/test_cpp_index_hang.sh"
fi

# Step 5: Parent-death watchdog regression (#406/#407). Builds the prod stdio
# binary and verifies it self-exits when its launching parent is killed.
#
# TEST_SEAMS=1: the worker-mode leg below needs the crash-orphan probe, which is
# compiled out of ordinary builds (it forks a SIGTERM-ignoring child — see
# src/main.c). Requesting it HERE, in the leg that consumes it, is what keeps
# release artifacts free of it; scripts/ci/check-binary-composition.sh proves
# they stay that way.
echo "=== Step 5: parent-death watchdog regression (#406/#407) ==="
make -j"$NPROC" -f Makefile.cbm cbm TEST_SEAMS=1 ${MAKE_ARGS[@]+"${MAKE_ARGS[@]}"}
WATCHDOG_BINARY="$ROOT/$BUILD_DIR/codebase-memory-mcp"

# Steps 5, 5-alloc, 5a, 5b, 5c, 5c2, 5e, 5f, 5g, 6 are independent read-only-binary
# regression guards (each isolates its cache/runtime via cbm_test_runtime_init
# or mktemp). Running them concurrently across $NPROC workers (LPT-ordered,
# Step 5e first) cuts ~1m of serial tail on macOS/LSan/Intel while preserving
# identical coverage and canonical deterministic banner output order.
# Step 5d (#1388) remains a non-gating record in the table, not a CI test.
STEP5_JOBS="$NPROC"
if [ "${CBM_CONTRACTS_SEQUENTIAL:-0}" = "1" ]; then
    STEP5_JOBS=1
fi
python3 - "$ROOT" "$BASH" "$STEP5_JOBS" "$WATCHDOG_BINARY" "$ROOT/$BUILD_DIR" <<'PY'
from __future__ import annotations

import concurrent.futures
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile

root, bash_bin, jobs_s, binary, build_dir = sys.argv[1:6]
jobs = max(1, int(jobs_s))

# (banner or None if already printed, cmd list or None for a record, extra env, LPT weight)
GUARDS = [
    (None, [bash_bin, f"{root}/tests/test_parent_watchdog.sh"], {"CBM_TEST_BINARY": binary}, 18),
    ("Step 5-alloc: production allocator contract (mimalloc #1341 + local patches)",
     [bash_bin, f"{root}/tests/test_prod_allocator_contract.sh", build_dir], {}, 2),
    ("Step 5a: static-TLS budget against the smallest thread stack",
     [bash_bin, f"{root}/tests/test_thread_stack_tls_contract.sh", binary], {}, 1),
    ("Step 5b: worker-mode watchdog regression (#845)",
     [bash_bin, f"{root}/tests/test_worker_watchdog.sh"], {"CBM_TEST_BINARY": binary}, 12),
    ("Step 5c: worker error-response transport regression",
     [bash_bin, f"{root}/tests/test_worker_error_response.sh"], {"CBM_TEST_BINARY": binary}, 18),
    # The seam-bearing binary must prove the hook image without self-hashing,
    # fall back to hashing when necessary, and name the running daemon on refusal.
    ("Step 5c2: hook client image proof and fallback (#2683)",
     [bash_bin, f"{root}/tests/test_hook_no_self_hash.sh"], {"CBM_TEST_BINARY": binary}, 18),
    # Deliberately non-gating: local runs pass but the forced build mismatch
    # does not raise a cohort conflict in CI even with the seam and a distinct
    # daemon fingerprint. Preserve the manual test record without hiding it.
    ("Step 5d: hook conflict notice (#1388) — non-gating; run tests/test_hook_conflict_notice.sh manually",
     None, {}, 0),
    ("Step 5e: watcher_enabled kill-switch regression (#335)",
     [bash_bin, f"{root}/tests/test_watcher_disabled.sh"], {"CBM_TEST_BINARY": binary}, 60),
    ("Step 5f: worker request-scope regression",
     [bash_bin, f"{root}/tests/test_worker_session_scope.sh"], {"CBM_TEST_BINARY": binary}, 10),
    # CBM_IN_PROCESS (#2072) is a read-only, daemon-free stdio session. Next to
    # a live private daemon it must write no shared state: no rendezvous,
    # cohort or lifetime lock, and no byte of the daemon's index.
    ("Step 5g: CBM_IN_PROCESS writes no shared state (#2072)",
     [bash_bin, f"{root}/tests/test_in_process_mcp.sh"], {"CBM_TEST_BINARY": binary}, 20),
    ("Step 6: security-strings allow-list regression",
     [bash_bin, "-ec",
      'bash "$1/tests/test_security_strings_allowlist.sh" && bash "$1/tests/test_destructive_ordering_contract.sh"',
      "_", root], {}, 11),
]

# Redirect each guard to a temp file rather than a PIPE: on Windows,
# test_parent_watchdog.sh spawns an orphaned `sleep 3600` pipe-holder by design
# (to prevent EOF on stdin), which inherits stdout and would block a PIPE
# reader for 3600s after test_parent_watchdog.sh itself has exited cleanly.
# Use mkdtemp + ignore_errors cleanup so an inherited Windows handle cannot
# raise WinError 32 on teardown.
log_root = tempfile.mkdtemp(prefix="cbm-step5-")
try:
    log_dir = pathlib.Path(log_root)

    def run_one(item):
        idx, _banner, cmd, extra_env = item
        if cmd is None:
            return idx, 0, ""
        env = dict(os.environ)
        env.update(extra_env)
        popen_kw = {}
        if os.name == "nt":
            popen_kw["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
        else:
            popen_kw["start_new_session"] = True
        log_path = log_dir / f"step5-{idx}.log"
        with open(log_path, "wb") as lf:
            proc = subprocess.run(
                cmd,
                env=env,
                stdout=lf,
                stderr=subprocess.STDOUT,
                **popen_kw,
            )
        out = log_path.read_text(encoding="utf-8", errors="replace")
        return idx, proc.returncode, out

    scheduled = sorted(
        [(idx, b, c, e, w) for idx, (b, c, e, w) in enumerate(GUARDS)],
        key=lambda x: (-x[4], x[0]),
    )

    results = {}
    if jobs == 1:
        for idx, (banner, cmd, extra_env, _w) in enumerate(GUARDS):
            if banner:
                print(f"=== {banner} ===", flush=True)
            _, rc, out = run_one((idx, banner, cmd, extra_env))
            if out:
                sys.stdout.write(out)
                sys.stdout.flush()
            if rc != 0:
                sys.exit(rc)
    else:
        with concurrent.futures.ThreadPoolExecutor(max_workers=jobs) as pool:
            futs = [pool.submit(run_one, (idx, b, c, e)) for idx, b, c, e, _ in scheduled]
            for fut in concurrent.futures.as_completed(futs):
                idx, rc, out = fut.result()
                results[idx] = (rc, out)
        failed = []
        for idx, (banner, _cmd, _env, _w) in enumerate(GUARDS):
            rc, out = results[idx]
            if banner:
                print(f"=== {banner} ===", flush=True)
            if out:
                sys.stdout.write(out)
            if rc != 0:
                failed.append((banner or "Step 5: parent-death watchdog regression (#406/#407)", rc))
        if failed:
            for label, rc in failed:
                print(f"FAIL: {label} exited {rc}", file=sys.stderr)
            sys.exit(1)
finally:
    shutil.rmtree(log_root, ignore_errors=True)
PY

echo "=== All tests passed ==="
