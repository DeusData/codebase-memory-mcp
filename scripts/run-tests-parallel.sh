#!/usr/bin/env bash
# run-tests-parallel.sh — run every registered test suite as parallel
# processes of the already-built test-runner.
#
# ZERO-LOSS CONTRACT (gate quality must be identical to the sequential run):
#   1. The suite list comes from `test-runner --list-suites`, which is printed
#      by the SAME macro table that executes suites — the list cannot drift
#      from reality by construction.
#   2. UNION GUARD: after the run, the set of suites that actually produced a
#      result is compared against that list; any difference (a suite that
#      never ran, or ran twice) fails the gate loudly. A newly added suite is
#      picked up automatically on the next invocation.
#   3. Per-suite pass/fail/skip counts are summed and reported in the same
#      "N passed[, M failed][, K skipped]" shape as the sequential runner, so
#      before/after totals are directly comparable.
#   4. ANY suite failing, crashing (nonzero exit), or missing ⇒ exit 1.
#
# Usage: run-tests-parallel.sh <path-to-test-runner> [jobs]
#   jobs defaults to CBM_TEST_PAR_JOBS, then the CPU count.

set -uo pipefail

RUNNER="${1:?usage: run-tests-parallel.sh <path-to-test-runner> [jobs]}"
JOBS="${2:-${CBM_TEST_PAR_JOBS:-}}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCHEDULER="$SCRIPT_DIR/run-test-wave.py"
# The end-of-run failure summary and the failing-log selection live in one
# sourced file so tests/test_failure_report_contract.sh can drive the real
# functions with fabricated logs.
# shellcheck source=suite-failure-report.sh
source "$SCRIPT_DIR/suite-failure-report.sh"

if [ -z "$JOBS" ]; then
    if command -v nproc >/dev/null 2>&1; then
        JOBS=$(nproc)
    elif command -v sysctl >/dev/null 2>&1; then
        JOBS=$(sysctl -n hw.ncpu 2>/dev/null || echo 4)
    else
        JOBS=4
    fi
fi

# CBM_TEST_LOG_DIR: a private log directory (tests/test_harness_selection.sh
# drives this harness before the real run and must not touch its logs). Keep
# it relative: the native Windows runner reads the selection file below it.
LOGDIR="${CBM_TEST_LOG_DIR:-$(dirname "$RUNNER")/test-logs}"
rm -rf "$LOGDIR"
mkdir -p "$LOGDIR"

# Windows: shape the build directory like a real user checkout BEFORE the
# suites run. MSYS2's Cygwin layer writes POSIX-emulating DACLs — including
# CREATOR OWNER (S-1-3-0) mutation grants — onto directories its tools
# touch, and workspace drive roots additionally inherit Authenticated-Users
# Modify; the activation transaction's source-directory policy correctly
# refuses both, which would fail the install-flow tests on the environment,
# not the code. Stamping must happen AFTER the build (the builders are the
# ones re-writing the DACL), so it lives here rather than in workflow
# setup. Two idempotent steps: protect the DIRECTORY (inheritance flags are
# directory-only — a /T re-root leaves files with empty deny-all DACLs),
# then /reset the children to re-inherit the clean set.
WIN_STAMP_SID=""
stamp_windows_build_dir() {
    local when="$1"
    case "$(uname -s 2>/dev/null)" in
    MINGW* | MSYS*) ;;
    *) return 0 ;;
    esac
    local runner_dir_w me norm_out stamp_out reset_out
    runner_dir_w="$(cygpath -w "$(dirname "$RUNNER")")"
    # Identify the account by SID, never by name (see #1532). Cache the SID
    # across pre-wave and pre-tail calls and prefer native Windows whoami.exe
    # (~30 ms) over cold PowerShell (~3-4 s), falling back to PowerShell if
    # whoami.exe is unavailable.
    if [ -n "$WIN_STAMP_SID" ]; then
        me="$WIN_STAMP_SID"
    else
        local win_whoami=""
        if [ -n "${SYSTEMROOT:-}" ]; then
            win_whoami="$(cygpath -u "$SYSTEMROOT")/System32/whoami.exe"
        fi
        if [ -n "$win_whoami" ] && [ -x "$win_whoami" ]; then
            me="$("$win_whoami" /user /fo csv /nh 2>/dev/null | tr -d '\r\n' | sed -E 's/^"[^"]*","([^"]*)".*/\1/')"
        else
            me=""
        fi
        case "${me}" in
        S-1-*) ;;
        *)
            me="$(powershell.exe -NoProfile -NonInteractive -Command \
                '[System.Security.Principal.WindowsIdentity]::GetCurrent().User.Value' 2>/dev/null |
                tr -d '\r\n')"
            ;;
        esac
        case "${me}" in
        S-1-*) me="*${me}" ;;
        *)
            me="$(whoami | tr -d '\r')"
            if [ -n "${USERDOMAIN:-}" ]; then
                me="${USERDOMAIN}\\${me}"
            fi
            ;;
        esac
        WIN_STAMP_SID="$me"
    fi
    # Normalize FIRST: some runner images stamp EXPLICIT (non-inherited)
    # Authenticated-Users ACEs onto the workspace tree, which /inheritance:r
    # cannot strip and /grant:r does not touch (it replaces only the granted
    # SIDs' own entries). /reset drops every explicit ACE and restores pure
    # inheritance, so the protect-and-grant below starts from a known shape
    # regardless of image provisioning.
    norm_out=$(MSYS2_ARG_CONV_EXCL='*' icacls "$runner_dir_w" /reset /Q 2>&1) ||
        echo "WARN: build-dir DACL normalize ($when) failed: $norm_out"
    stamp_out=$(MSYS2_ARG_CONV_EXCL='*' icacls "$runner_dir_w" /inheritance:r \
        /grant:r "${me}:(OI)(CI)F" '*S-1-5-18:(OI)(CI)F' '*S-1-5-32-544:(OI)(CI)F' \
        /Q 2>&1) || echo "WARN: build-dir DACL stamp ($when) failed (user=$me dir=$runner_dir_w): $stamp_out"
    # Windows activation policy only checks the build directory itself and its
    # executable candidates (*.exe); avoid recursing (/T) across ~1,500 .o/.d
    # and log files in build/c/ subtrees on every shard.
    reset_out=$(MSYS2_ARG_CONV_EXCL='*' icacls "${runner_dir_w}\\*.exe" /reset /C /Q 2>&1) ||
        echo "WARN: build-dir exe DACL reset ($when) failed: $(printf '%s' "$reset_out" | tail -2)"
    # The stamp is load-bearing for the install-flow suites: verify it and say
    # so, in either direction — a silent stamp once cost a full CI round to
    # even see WHETHER it had run.
    if MSYS2_ARG_CONV_EXCL='*' icacls "$runner_dir_w" 2>/dev/null |
        grep -qE 'Authenticated Users|CREATOR OWNER'; then
        echo "FAIL: build-dir DACL still grants cross-account mutation after $when stamp:"
        MSYS2_ARG_CONV_EXCL='*' icacls "$runner_dir_w" 2>&1 | head -8
        exit 1
    else
        echo "build-dir DACL stamped clean ($when, $runner_dir_w, user=$me)"
    fi
}
stamp_windows_build_dir pre-wave

SUITES_FILE="$LOGDIR/suites.txt"
RESULTS_FILE="$LOGDIR/results.txt"
: > "$RESULTS_FILE"

# tr strips the CR that the Windows CRT appends to every stdout line — a
# suites file with CRLF endings made the runner reject every name
# ("arena\r" is an unknown suite) and fail all 104 suites on CI.
if ! "$RUNNER" --list-suites | tr -d '\r' > "$SUITES_FILE"; then
    echo "FAIL: test-runner --list-suites exited nonzero" >&2
    exit 1
fi
NSUITES=$(wc -l < "$SUITES_FILE" | tr -d ' ')
if [ "$NSUITES" -lt 1 ] || grep -qvE '^[a-z0-9_]+$' "$SUITES_FILE"; then
    echo "FAIL: suite list empty or malformed (runner too old for --list-suites?)" >&2
    exit 1
fi

# Test selection (smart CI; PR CI only, scripts/test-impact/selection.py).
# CBM_TEST_SELECTION_FILE lists `suite` / `suite:test` tokens. Only the suites
# it names are launched, and every launched runner judges its own tokens
# through CBM_TEST_ONLY_FILE, so a selected test the runner cannot find fails
# that suite. A selected suite this build does not register fails the run,
# unless CBM_TEST_SELECTION_OPTIONAL names it (registered only in some builds,
# e.g. the coverage runner): then it is dropped with a notice, exactly as a
# full run of this build never runs it. Everything below — sharding, the
# manifest, the union guard — then works on the selected list. Unset: the
# full list, unchanged.
SELECTION="none"
if [ -n "${CBM_TEST_SELECTION_FILE:-}" ]; then
    SEL_TOKENS="$LOGDIR/selection-tokens.txt"
    if ! tr -d '\r' < "$CBM_TEST_SELECTION_FILE" > "$SEL_TOKENS"; then
        echo "FAIL: cannot read the test selection $CBM_TEST_SELECTION_FILE" >&2
        exit 1
    fi
    if [ ! -s "$SEL_TOKENS" ] || grep -qvE '^[A-Za-z0-9_]+(:[A-Za-z0-9_]+)?$' "$SEL_TOKENS"; then
        echo "FAIL: test selection empty or malformed: $CBM_TEST_SELECTION_FILE" >&2
        exit 1
    fi
    cut -d: -f1 "$SEL_TOKENS" | sort -u > "$LOGDIR/selection-suites.txt"
    if [ -n "${CBM_TEST_SELECTION_OPTIONAL:-}" ]; then
        tr -d '\r' < "$CBM_TEST_SELECTION_OPTIONAL" | sort -u > "$LOGDIR/selection-optional.txt"
    else
        : > "$LOGDIR/selection-optional.txt"
    fi
    ABSENT=$(comm -23 "$LOGDIR/selection-suites.txt" <(sort -u "$SUITES_FILE"))
    REQUIRED_ABSENT=$(comm -23 <(printf '%s\n' $ABSENT | sed '/^$/d' | sort -u) "$LOGDIR/selection-optional.txt")
    if [ -n "$REQUIRED_ABSENT" ]; then
        echo "FAIL: the test selection names suites this build does not register:" $REQUIRED_ABSENT >&2
        exit 1
    fi
    [ -z "$ABSENT" ] || echo "selection: conditional suites not in this build, not run:" $ABSENT
    # The runner's filter keeps only this build's suites (an unknown suite's
    # token would fail every process); the suite list keeps list order.
    awk 'NR == FNR { listed[$0] = 1; next } { split($0, p, ":") } p[1] in listed' \
        "$SUITES_FILE" "$SEL_TOKENS" > "$LOGDIR/selection.txt"
    awk 'NR == FNR { selected[$0] = 1; next } $0 in selected' \
        "$LOGDIR/selection-suites.txt" "$SUITES_FILE" > "$SUITES_FILE.selected"
    mv "$SUITES_FILE.selected" "$SUITES_FILE"
    SELECTION="$(sort "$LOGDIR/selection.txt" | { sha256sum 2>/dev/null || shasum -a 256; } | awk '{print $1}')"
    echo "selection: $(wc -l < "$SUITES_FILE" | tr -d ' ') of $NSUITES suites, $(wc -l < "$LOGDIR/selection.txt" | tr -d ' ') tokens ($SELECTION)"
    NSUITES=$(wc -l < "$SUITES_FILE" | tr -d ' ')
    export CBM_TEST_ONLY_FILE="$LOGDIR/selection.txt"
    unset CBM_TEST_ONLY
fi

# CBM_TEST_SHARD="i/N" runs this invocation's deterministic slice of the
# suite list so CI can spread one platform's suites across N runner jobs.
# Unset (or "1/1") selects everything — the sharding path is inert unless a
# workflow opts in. The slice is a pure function of (--list-suites, i, N):
# every shard recomputes the same assignment, so N jobs with indices 1..N
# cover the full list by construction, and each job's union guard below
# proves it ran exactly its slice.
SHARD_INDEX=1
SHARD_TOTAL=1
if [ -n "${CBM_TEST_SHARD:-}" ]; then
    if ! printf '%s' "$CBM_TEST_SHARD" | grep -qE '^[0-9]+/[0-9]+$'; then
        echo "FAIL: CBM_TEST_SHARD must be i/N, got '$CBM_TEST_SHARD'" >&2
        exit 1
    fi
    SHARD_INDEX="${CBM_TEST_SHARD%%/*}"
    SHARD_TOTAL="${CBM_TEST_SHARD##*/}"
    if [ "$SHARD_TOTAL" -lt 1 ] || [ "$SHARD_INDEX" -lt 1 ] ||
        [ "$SHARD_INDEX" -gt "$SHARD_TOTAL" ]; then
        echo "FAIL: CBM_TEST_SHARD out of range: $CBM_TEST_SHARD" >&2
        exit 1
    fi
fi

# Assign suites to shards by deterministic Longest-Processing-Time-First (LPT)
# greedy bin-packing using empirical cross-platform suite weights, and emit
# each shard's slice in descending weight order so run-test-wave.py starts the
# heaviest suites at t=0 rather than straggling on idle cores at wave end.
# Because PAR, FLEX, and EXCL are sharded separately below, each phase uses a
# phase-aware Shard-1 bias and tie-break direction so heavy suites do not stack
# onto Shard 1 (which also runs Step 0 contracts and Step 5 prod guards).
shard_filter() {
    local phase="${1:-par}"
    awk -v idx="$SHARD_INDEX" -v total="$SHARD_TOTAL" -v phase="$phase" -v skip_perf="${CBM_SKIP_PERF:-0}" '
        BEGIN {
            # Empirical weights (calibrated from live cross-platform CI runs);
            # unlisted suites get default weight 5. Pure deterministic function
            # of (suite list, phase, idx, total, skip_perf) so every shard agrees identically.
            w["incremental"] = (skip_perf == "1") ? 1 : 1200
            w["php_member_walk"] = 325
            w["doc_mentions_e"] = 240
            w["c_lsp_b"] = 235
            w["doc_mentions_b"] = 225
            w["edge_types_probe"] = 220
            w["complexity_b"] = 215
            w["pipeline_b"] = 210
            w["grammar_probe_f"] = 200
            w["grammar_probe_f_b"] = 200
            w["test_impact_engine"] = 200
            w["pipeline_d"] = 195
            w["pipeline"] = 185
            w["java_type_scope_b"] = 185
            w["pipeline_c"] = 155
            w["pipeline_e"] = 155
            w["lang_contract"] = 170
            w["pipeline_semantic_manifest_repro"] = 155
            w["java_type_scope"] = 155
            w["pipeline_semantic_manifest_repro_b"] = 150
            w["stack_overflow_c"] = 145
            w["complexity"] = 120
            w["test_impact_tree"] = 120
            w["repro_reference_precision"] = 120
            w["include_path"] = 115
            w["doc_mentions"] = 115
            w["doc_mentions_d"] = 115
            w["edge_imports"] = 110
            w["type_scope"] = 110
            w["cli_b"] = 100
            w["c_lsp"] = 100
            w["lsp_resolution_probe"] = 95
            w["node_creation_probe"] = 90
            w["doc_mentions_jvm"] = 85
            w["matrix_new_constructs"] = 80
            w["mcp"] = 75
            w["doc_mentions_rs"] = 75
            w["grammar_probe_d"] = 75
            w["stack_overflow_b"] = 65
            w["daemon_frontend"] = 60
            w["grammar_probe_e"] = 60
            w["doc_mentions_go"] = 58
            w["grammar_probe_a"] = 58
            w["doc_mentions_cost"] = 56
            w["pipeline_frozen"] = 54
            w["edge_structural"] = 54
            w["test_impact_classify"] = 52
            w["cypher"] = 50
            w["py_lsp"] = 48
            w["convergence_probe"] = 48
            w["pipeline_conventions"] = 48
            w["doc_links_md"] = 48
            w["artifact"] = 48
            w["stack_overflow_a"] = 42
            w["conditional_variants"] = 42
            w["update_repair"] = 30
            w["site_bind"] = 42
            w["watcher"] = 40
            w["grammar_probe_g"] = 38
            w["grammar_probe_b"] = 38
            w["test_impact_tree_read"] = 34
            w["test_impact_inventory"] = 32
            w["extraction"] = 30
            w["httpd"] = 28
            w["test_impact_git"] = 25
            w["daemon_runtime"] = 20
            w["cli"] = 20
            w["test_impact_git_b"] = 20
            w["test_impact_git_c"] = 20
            w["subprocess"] = 18
            w["mcp_supervisor"] = 10
            w["index_supervisor"] = 10
            w["daemon_bootstrap"] = 5
            w["daemon_application"] = 5
            w["daemon_ipc"] = 2
            w["cs_lsp_bench"] = (skip_perf == "1") ? 1 : 25
            w["py_lsp_bench"] = (skip_perf == "1") ? 1 : 25
            w["py_lsp_scale"] = (skip_perf == "1") ? 1 : 25
        }
        {
            lines[NR] = $0
            wt[NR] = ($0 in w) ? w[$0] : 5
        }
        END {
            # Sort indices by descending weight, tie-breaking by original order
            # (insertion sort on ~200 suites is instantaneous and portable across
            # gawk/mawk/BSD awk without requiring gawk-specific asort).
            for (i = 1; i <= NR; i++) {
                ord[i] = i
                k = i
                while (k > 1 && wt[ord[k]] > wt[ord[k - 1]]) {
                    tmp = ord[k]
                    ord[k] = ord[k - 1]
                    ord[k - 1] = tmp
                    k--
                }
            }
            for (s = 1; s <= total; s++) load[s] = 0
            if (total > 1) {
                # Offset Shard 1 for Step 0 contracts + Step 5 prod guards + ccache save (~70s wall * 4 cores).
                if (phase == "par") load[1] = 240
                else if (phase == "flex") load[1] = 35
            }
            for (i = 1; i <= NR; i++) {
                if (phase == "flex") {
                    best = total
                    for (s = total - 1; s >= 1; s--) {
                        if (load[s] < load[best]) best = s
                    }
                } else if (phase == "excl" && total > 1) {
                    best = 2
                    for (s = 3; s <= total; s++) {
                        if (load[s] < load[best]) best = s
                    }
                    if (load[1] < load[best]) best = 1
                } else {
                    best = 1
                    for (s = 2; s <= total; s++) {
                        if (load[s] < load[best]) best = s
                    }
                }
                load[best] += wt[ord[i]]
                if (best == idx) print lines[ord[i]]
            }
        }
    '
}
# Timing-sensitive suites run SEQUENTIALLY after the parallel wave: they
# spawn subprocesses / watch the filesystem / bind ports with fixed
# deadlines, and a saturated 4-core CI runner starves those deadlines into
# flakes (3 cli-suite failures on the ubuntu legs of the first CI run).
# Same suites, same tests, same gates — only the schedule differs; the
# union guard below still checks the COMBINED result set.
# stack_overflow_a/b/c: their giant-recursion ASan allocations stall ~100x
# when co-STARTED with a large wave on Apple Silicon (2s staggered vs ~230s
# simultaneous — a local scheduler/zone quirk, not contention: job count
# does not change it). Staggered in the tail they cost seconds.
# The daemon-family suites spawn coordinated worker subprocesses (a re-exec
# of this ASan runner plus the full admission handshake) and bind local
# endpoints under fixed readiness deadlines (3 s marker waits in
# index_supervisor); the saturated 3-core macOS CI runners starve those
# deadlines into deterministic failures while an idle machine passes 6/6.
# They also all rendezvous through the shared per-account runtime namespace,
# which the quiet tail keeps free of cross-suite admission traffic.
# extraction carries the wide-flat SCALING-RATIO guard, which grows the input
# 20x and asserts the time grows ~20x (linear) rather than ~128x (quadratic),
# with a bound of 40x between them. Contention does not cancel out of that
# ratio: the 400k-node measurement loses far more to memory pressure and
# scheduling than the 20k one, so oversubscription inflates the ratio itself.
# Measured on the Windows arm64 VM: 18.5x alone (passes) vs 53.8x and 55x in
# the 18-job wave (fails) — reproducible, 3 of 3. The bound is deliberately NOT
# widened; see the calibration note in tests/test_extraction.c, which records
# that 40 sits >=2x from both the linear and quadratic signals, so inflating it
# would move the test toward the very thing it exists to catch. Quiet is the
# fix, and at ~22s the suite is cheap to run alone.
SERIAL_SUITES="cli cli_b subprocess watcher incremental httpd ui index_resilience mcp_supervisor \
    extraction \
    stack_overflow_a stack_overflow_b stack_overflow_c \
    index_supervisor daemon_application daemon_runtime daemon_frontend \
    daemon_bootstrap daemon_ipc"
is_serial() {
    case " $SERIAL_SUITES " in *" $1 "*) return 0 ;; *) return 1 ;; esac
}
# Tail scheduling in two phases. The FLEX suites are timing-shaped but tolerate
# a small fixed overlap (CBM_TAIL_JOBS, default 2). The EXCL group (daemon
# family, cli/cli_b, mcp_supervisor, plus extraction's scaling-ratio guard)
# runs strictly sequentially (jobs=1) so fixed 3 s readiness deadlines and
# extraction's scaling measurement run on an idle machine.
TAIL_EXCL="cli cli_b mcp_supervisor index_supervisor daemon_application daemon_runtime \
    daemon_frontend daemon_bootstrap daemon_ipc extraction"
is_tail_excl() {
    case " $TAIL_EXCL " in *" $1 "*) return 0 ;; *) return 1 ;; esac
}
PAR_FILE="$LOGDIR/suites-parallel.txt"
FLEX_FILE="$LOGDIR/suites-tail-flex.txt"
EXCL_FILE="$LOGDIR/suites-tail-excl.txt"
: > "$PAR_FILE"
: > "$FLEX_FILE"
: > "$EXCL_FILE"
while IFS= read -r sname; do
    if is_serial "$sname"; then
        if is_tail_excl "$sname"; then
            echo "$sname" >> "$EXCL_FILE"
        else
            echo "$sname" >> "$FLEX_FILE"
        fi
    else
        echo "$sname" >> "$PAR_FILE"
    fi
done < "$SUITES_FILE"

# Shard the parallel wave, flex tail, and exclusive tail separately via LPT
# bin-packing so every shard gets balanced work in all three phases and keeps
# its own quiet tail for deadline-sensitive suites.
shard_filter par < "$PAR_FILE" > "$PAR_FILE.shard" && mv "$PAR_FILE.shard" "$PAR_FILE"
shard_filter flex < "$FLEX_FILE" > "$FLEX_FILE.shard" && mv "$FLEX_FILE.shard" "$FLEX_FILE"
shard_filter excl < "$EXCL_FILE" > "$EXCL_FILE.shard" && mv "$EXCL_FILE.shard" "$EXCL_FILE"
SHARD_EXPECT="$LOGDIR/suites-shard.txt"
cat "$PAR_FILE" "$FLEX_FILE" "$EXCL_FILE" > "$SHARD_EXPECT"
NSHARD=$(wc -l < "$SHARD_EXPECT" | tr -d ' ')
NTAIL=$(( $(wc -l < "$FLEX_FILE" | tr -d ' ') + $(wc -l < "$EXCL_FILE" | tr -d ' ') ))

# Machine-checkable manifest for CI's cross-shard completeness job: it
# proves at runtime that the shards of one leg agree on N and on the full
# suite list, and that the union of their slices IS that list — the guard
# against a mis-plumbed CBM_TEST_SHARD (two jobs running the same slice
# passes every per-shard check but silently drops a slice; only a
# cross-shard view catches it). Written BEFORE any suite runs: the slice is
# fully determined here, and a red run's manifest is exactly as load-bearing
# as a green one's — CI uploads it if: always().
{
    echo "leg=${CBM_TEST_LEG:-local}"
    echo "shard=${SHARD_INDEX}/${SHARD_TOTAL}"
    echo "list_sha256=$(sort "$SUITES_FILE" | { sha256sum 2>/dev/null || shasum -a 256; } | awk '{print $1}')"
    echo "selection_sha256=$SELECTION"
    echo "--- slice ---"
    cat "$SHARD_EXPECT"
} > "$LOGDIR/shard-manifest.txt"
echo "=== parallel test run: $NSHARD of $NSUITES suites (shard ${SHARD_INDEX}/${SHARD_TOTAL}, $NTAIL serial-tail), $JOBS jobs ==="

# Leave the logs of every non-green suite in $LOGDIR/failed for CI to upload
# when the job fails. An EXIT trap rather than a call next to the summary
# below, because the run has three ways out — the scheduler giving up, the
# union guard, and the normal end — and the first two are exactly the runs
# whose logs are otherwise unrecoverable. The trap only copies files: it never
# calls exit, so the status this script ends with is untouched.
trap 'collect_failed_suite_logs "$LOGDIR" "$RESULTS_FILE" "$SHARD_EXPECT"' EXIT

# Per-suite wall-clock ceilings make a wedged child fail loudly. The
# `incremental` suite legitimately re-indexes large fixtures (minutes), while
# `daemon_runtime` measures ~610s solo on arm64 under ASan; those and
# `store_arch` receive the wider ceiling. Process ownership and result
# accounting live in one Python parent — no exported MSYS bash worker remains
# between a completed native child and its durable result line.
run_wave() {
    local suite_file="$1"
    local jobs="$2"
    local worker_cap="${3:-0}"
    if ! python3 "$SCHEDULER" \
        --suite-file "$suite_file" \
        --log-dir "$LOGDIR" \
        --results-file "$RESULTS_FILE" \
        --jobs "$jobs" \
        --timeout "${CBM_SUITE_TIMEOUT:-900}" \
        --slow-timeout "${CBM_SUITE_TIMEOUT_SLOW:-3600}" \
        --kill-grace 15 \
        --worker-cap "$worker_cap" \
        "$RUNNER"; then
        echo "FAIL: parallel suite scheduler infrastructure failed" >&2
        exit 1
    fi
}

# Cap per-suite internal worker threads during the full-width PAR wave so
# N parallel suite processes do not oversubscribe cores (4*4=16 threads on
# 4-core runners) while staying >= PL_PARALLEL_MIN_WORKERS (2) so parallel
# pipeline paths stay 100% exercised. Suites asserting default core count are
# exempted inside run-test-wave.py.
PAR_WORKER_CAP="${CBM_PAR_WORKER_CAP:-2}"
if [ "$JOBS" -le 1 ]; then
    PAR_WORKER_CAP=0
fi
run_wave "$PAR_FILE" "$JOBS" "$PAR_WORKER_CAP"

# Wave suites spawn Cygwin-family tooling that can rewrite the build
# directory's DACL behind the first stamp (observed: an arm shard whose
# tail held the install-flow suites failed the source-directory policy
# minutes after a clean pre-wave stamp, while its sibling shard passed).
# Re-stamp at the tail boundary so the deadline-sensitive tail — which
# hosts those suites — always starts from the verified-clean shape.
stamp_windows_build_dir pre-tail
run_wave "$FLEX_FILE" "${CBM_TAIL_JOBS:-2}" 0
run_wave "$EXCL_FILE" 1 0

# ── Union guard: every suite in this shard's slice produced exactly one
# result. The slice is deterministic, so N green shard jobs = full coverage;
# a shard that ran anything more, less, or twice fails here. ──
MISSING=$(comm -23 <(sort "$SHARD_EXPECT") <(awk '{print $1}' "$RESULTS_FILE" | sort -u))
EXTRA=$(comm -13 <(sort "$SHARD_EXPECT") <(awk '{print $1}' "$RESULTS_FILE" | sort -u))
DUPES=$(awk '{print $1}' "$RESULTS_FILE" | sort | uniq -d)
if [ -n "$MISSING" ] || [ -n "$EXTRA" ] || [ -n "$DUPES" ]; then
    echo "FAIL: shard union does not match its --list-suites slice (GATE-QUALITY LOSS)" >&2
    [ -n "$MISSING" ] && echo "  never ran: $MISSING" >&2
    [ -n "$EXTRA" ] && echo "  outside slice: $EXTRA" >&2
    [ -n "$DUPES" ] && echo "  ran twice: $DUPES" >&2
    exit 1
fi

TOTAL_PASS=$(awk -F'pass=' '{split($2,a," "); s+=a[1]} END{print s+0}' "$RESULTS_FILE")
TOTAL_FAIL=$(awk -F'fail=' '{split($2,a," "); s+=a[1]} END{print s+0}' "$RESULTS_FILE")
TOTAL_SKIP=$(awk -F'skip=' '{split($2,a," "); s+=a[1]} END{print s+0}' "$RESULTS_FILE")
BAD_RC=$(grep -cv ' rc=0 ' "$RESULTS_FILE" || true)

echo "── 8 slowest suites ──"
# Field 6 of "name rc=N pass=N fail=N skip=N secs=N" split on '=' is secs.
# The separator is its own argument: uutils sort (Rust coreutils, on newer
# runner images) reads the attached form -t= as an inline "=value" with an
# empty value and rejects it, which left this table empty.
sort -t '=' -k6,6 -rn "$RESULTS_FILE" | head -8
grep -v ' rc=0 ' "$RESULTS_FILE" || true
for f in $(grep -v ' rc=0 ' "$RESULTS_FILE" | awk '{print $1}'); do
    suite_failure_summary "$f" "$LOGDIR/$f.log"
done

echo "────────────────────────────────────────────"
if [ "$SELECTION" = none ]; then
    echo "  $TOTAL_PASS passed, $TOTAL_FAIL failed, $TOTAL_SKIP skipped  ($NSUITES suites, $JOBS jobs)"
else
    echo "  $TOTAL_PASS passed, $TOTAL_FAIL failed, $TOTAL_SKIP skipped  ($NSUITES selected suites, $JOBS jobs; selection $SELECTION)"
fi
echo "────────────────────────────────────────────"

if [ "$TOTAL_FAIL" -gt 0 ] || [ "$BAD_RC" -gt 0 ]; then
    exit 1
fi
exit 0
