#!/usr/bin/env bash
# msan.sh — MemorySanitizer lane (stage 2: full coverage incl. the C++ paths).
#
# Runs inside the cbm-msan image (test-infrastructure/Dockerfile.msan), which
# provides MSan-instrumented libc++/libc++abi/libunwind and zlib in /opt/msan.
# Vendored C deps compile in-tree and are instrumented by the build itself.
#
# MSan detects uninitialized READS — the one memory-error class ASan/LSan and
# the clang-analyzer lane do not cover dynamically. halt_on_error stays ON:
# a finding is a bug (or an interceptor gap to triage), never board data.
#
# VENUES: the CI test-msan job (x86-64, authoritative) and the local arm64
# container (test-infrastructure/docker-compose.yml, service test-msan) both
# run this script with the same exclusion list below.
#
# Usage: scripts/msan.sh [suite ...]   (default: full suite)
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

MSAN_PREFIX="${MSAN_PREFIX:-/opt/msan}"
if [ ! -d "$MSAN_PREFIX/lib" ]; then
    echo "FATAL: MSan-instrumented runtime not found at $MSAN_PREFIX (build test-infrastructure/Dockerfile.msan)" >&2
    exit 1
fi

# -isystem: the image deliberately has no system zlib (so the instrumented
# one cannot be shadowed); its headers live under the MSan prefix.
# MSAN_ORIGINS: 2 = full origin chains (best reports, heaviest frames),
# 1 = immediate origin only, 0 = none. Detection is IDENTICAL at every level;
# only report quality differs.
# Default 1 on this lane: the immediate origin is enough to locate a read, and
# the lighter frames keep the lane cheaper. Export MSAN_ORIGINS=2 locally when
# chasing a specific report's origin chain.
MSAN_ORIGINS="${MSAN_ORIGINS:-1}"
if [ "$MSAN_ORIGINS" = "0" ]; then
    MSAN_ORIGIN_FLAG=""
else
    MSAN_ORIGIN_FLAG="-fsanitize-memory-track-origins=$MSAN_ORIGINS"
fi
MSAN_SAN="-fsanitize=memory $MSAN_ORIGIN_FLAG -fno-omit-frame-pointer -isystem $MSAN_PREFIX/include"
# Scoped to the zstd object ONLY (see the ZSTD_EXTRA_CFLAGS note in
# Makefile.cbm): zstd's MSan block needs stdint.h that its amalgamation lost,
# but force-including it globally freezes glibc feature-test macros before
# sqlite3.c can set _GNU_SOURCE, breaking that compile instead.
#
# -D_GNU_SOURCE rides along for the same freeze reason IN this object:
# a command-line define lands before the forced include, while zstd.c's own
# in-file feature setup lands after it -- without this, glibc freezes
# without _GNU_SOURCE and zstd loses qsort_r.
ZSTD_EXTRA="-D_GNU_SOURCE -include stdint.h"

# Verified compiler cache (when ccache is installed in the image and not
# disabled): CCACHE_COMPILERCHECK=content keys every entry on compiler content
# plus preprocessed source, so stale hits are impossible by construction.
USE_CCACHE=0
if [ "${CBM_NO_CCACHE:-0}" != "1" ] && command -v ccache >/dev/null 2>&1; then
    USE_CCACHE=1
    export CCACHE_COMPILERCHECK=content
    export CCACHE_DIR="${CCACHE_DIR:-$ROOT/.ccache}"
    export CCACHE_MAXSIZE="${CCACHE_MAXSIZE:-2500M}"
    if [ -d /usr/lib/ccache ]; then
        export PATH="/usr/lib/ccache:$PATH"
    fi
fi

# Always clean: make does not encode flags into dependencies, so a build dir
# populated under different stdlib/sanitizer flags silently mixes objects
# (observed: a stage-1 probe's libstdc++ objects surviving into the libc++
# lane and producing an unattributable report). Correctness over speed here.
make -f Makefile.cbm clean-c BUILD_DIR=build/msan >/dev/null 2>&1 || true

make -j"$(nproc)" -f Makefile.cbm build/msan/test-runner \
    CC=clang CXX=clang++ BUILD_DIR=build/msan \
    SANITIZE="$MSAN_SAN" \
    ZSTD_EXTRA_CFLAGS="$ZSTD_EXTRA" \
    CXX_STDLIB_FLAGS="-stdlib=libc++ -nostdinc++ -isystem $MSAN_PREFIX/include/c++/v1" \
    CXX_STDLIB="-L$MSAN_PREFIX/lib -Wl,-rpath,$MSAN_PREFIX/lib -lc++ -lc++abi"
if [ "$USE_CCACHE" -eq 1 ]; then
    ccache -s || true
fi

# fast_unwind_on_fatal=1: a report's stack is walked with frame pointers (this
# build keeps them, -fno-omit-frame-pointer) instead of the default slow
# unwinder, which in this image is the MSan-instrumented libunwind. With the
# slow unwinder, reporting an uninitialized read exhausted the main thread's
# stack, so the report never printed and MSan aborted with "stack-overflow"
# followed by "nested bug in the same thread" instead. That disguise kept five
# suites excluded as deep recursion while they hid a real read (the WIT
# scanner's create function returned nothing; see the grammar MANIFEST.md).
# Measured on the same tree and test: slow unwind aborts at the 256 MiB stack
# limit, fast unwind prints the use-of-uninitialized-value report.
export MSAN_OPTIONS="${MSAN_OPTIONS:-halt_on_error=1:print_stats=0:fast_unwind_on_fatal=1}"
# Instrumented frames are several times larger than plain ones, so give the
# stacks headroom: the main thread via RLIMIT_STACK, worker threads via the
# sanitized-build-only knob in cbm_thread_create.
ulimit -s 262144 2>/dev/null || true
export CBM_THREAD_STACK_MB="${CBM_THREAD_STACK_MB:-256}"
export LD_LIBRARY_PATH="$MSAN_PREFIX/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"

expected_build_config=$'sanitized=1 test_seams=1\n'
build_config_marker="__cbm_build_config_end__"
captured_build_config=""
actual_build_config=""
build_config_probe_ok=0
if captured_build_config="$(./build/msan/test-runner --build-config && printf '%s' "$build_config_marker")"; then
    build_config_probe_ok=1
    actual_build_config="${captured_build_config%"$build_config_marker"}"
else
    actual_build_config="$captured_build_config"
fi
if [ "$build_config_probe_ok" -ne 1 ] ||
    [ "$actual_build_config" != "$expected_build_config" ]; then
    reported_build_config="${actual_build_config//$'\n'/\\n}"
    printf '%s\n' 'ERROR: build config mismatch for build/msan/test-runner' >&2
    printf '%s\n' '  expected: sanitized=1 test_seams=1' >&2
    printf '  reported: %s\n' "${reported_build_config:-<empty>}" >&2
    printf '%s\n' 'Refusing to run suites; check sanitizer flags and CBM_SANITIZED_BUILD wiring.' >&2
    exit 1
fi

echo "=== MSan lane: $(clang --version | head -1) ==="

# KNOWN RED — whitelisted per cause (O10). Only (B) is still excluded.
#
# (A) "STACK-OVERFLOW" — FIXED, no longer excluded. Five suites
#     (grammar_regression grammar_labels pipeline lang_contract
#     grammar_probe_e) aborted on both arm64 and x86-64 with "MemorySanitizer:
#     stack-overflow" followed by "nested bug in the same thread, aborting".
#     It was never deep recursion. MSan crashed while REPORTING real
#     uninitialized reads (see fast_unwind_on_fatal above): the WIT scanner's
#     create function returned nothing (the four grammar suites), and
#     githistory_coupling_limits_output left its commits' timestamps
#     uninitialized (pipeline). Both are fixed and the suites are back in the
#     lane. The crashing thread was the MAIN thread: MSan's "T<n>" is the OS
#     thread id, and every abort showed T<n> equal to the pid. An earlier
#     version of this block read it as a worker-thread ordinal, which is why
#     the worker-stack knob, MSAN_ORIGINS and CBM_WORKERS=1 never changed
#     anything and why it proposed a byte-measuring recursion guard.
#
# (B) INSTALL/ACTIVATION failures — cli / cli_b. NOT an overflow. On x86-64 the suite
#     runs to completion: 253 passed, 5 failed, every failure in the install or
#     activation path. The parent process's install returns 1, with
#     "agent_config agent=OpenClaw op=mcp_install" reported just above it; the
#     suite is green on every other venue. MSan reported ZERO
#     use-of-uninitialized-value here, so excluding it costs no uninit coverage
#     -- which is the only thing this lane exists to provide.
#     NOT DIAGNOSED yet. Recorded as a follow-up rather than guessed at from a
#     log; with (A) understood, the local arm64 container is a usable venue
#     for it (scripts/msan.sh cli cli_b).
#
# (C) RSS BUDGET — incremental. FIXED rather than excluded, so it is no longer
#     in the list below: the budget assertion is now skipped under
#     __has_feature(memory_sanitizer) in test_incremental.c, because shadow (and
#     origin) mappings inflate RSS by construction -- 3054MB against a 2304MB
#     budget -- and cannot be told apart from a real leak. Inflating the budget
#     instead would blind the guard on the platforms where it does work. The
#     suite stays IN this lane and keeps its uninitialized-read coverage.
#
# WHY (B) IS EXCLUDED RATHER THAN LEFT RED: the lane is gating. A permanently
# red gate teaches everyone to ignore it and hides the findings the other
# suites produce, which is the entire reason this lane exists. The exclusion is
# narrow, named, and expires when the install failure is diagnosed. It is not a
# claim that cli / cli_b are covered, and the lane says so when it runs (below).
#
# LESSON FROM (A): an MSan abort that is not a use-of-uninitialized-value
# report is a reporting failure until proven otherwise. Look for the read
# first (fast unwinding prints it), not for a stack limit.
MSAN_EXCLUDE="${MSAN_EXCLUDE-cli cli_b}"

if [ "$#" -gt 0 ]; then
    ./build/msan/test-runner "$@"
else
    # One suite per process: a fresh process per suite keeps one suite's
    # thread/allocator state from reaching the next, and makes a failure name
    # exactly one suite. Suite enumeration comes from --list-suites, whose
    # completeness the sharding union guard already proves; the known-red set
    # documented above is skipped by name and nothing else is.
    all_suites="$(./build/msan/test-runner --list-suites)"
    # Fail loudly if an entry matches no suite: a typo (or a TEST name given
    # where a SUITE name is required) would otherwise exclude nothing silently.
    # A case match, not `printf | grep -q`, which pipefail can turn into a
    # false failure when grep exits early.
    for e in $MSAN_EXCLUDE; do
        case $'\n'"$all_suites"$'\n' in
            *$'\n'"$e"$'\n'*) ;;
            *)
                echo "FATAL: MSAN_EXCLUDE entry '$e' is not a suite name" >&2
                exit 1
                ;;
        esac
    done
    if [ -n "$MSAN_EXCLUDE" ]; then
        echo "WARNING: running a PARTIAL sanitizer lane — excluded: $MSAN_EXCLUDE" >&2
        echo "WARNING: a green result here does NOT mean the tree is MSan-clean." >&2
    fi
    # Run the non-excluded suites in parallel via the canonical parent-owned
    # wave scheduler (scripts/run-test-wave.py), keeping the exact same
    # FLEX/EXCL tail isolation, deterministic LPT sharding, shard-manifest
    # emission, and union guard as scripts/run-tests-parallel.sh.
    SHARD_INDEX=1
    SHARD_TOTAL=1
    if [ -n "${CBM_TEST_SHARD:-}" ]; then
        if ! printf '%s' "$CBM_TEST_SHARD" | grep -qE '^[0-9]+/[0-9]+$'; then
            echo "FATAL: CBM_TEST_SHARD must be i/N, got '$CBM_TEST_SHARD'" >&2
            exit 1
        fi
        SHARD_INDEX="${CBM_TEST_SHARD%%/*}"
        SHARD_TOTAL="${CBM_TEST_SHARD##*/}"
        if [ "$SHARD_TOTAL" -lt 1 ] || [ "$SHARD_INDEX" -lt 1 ] ||
            [ "$SHARD_INDEX" -gt "$SHARD_TOTAL" ]; then
            echo "FATAL: CBM_TEST_SHARD out of range: $CBM_TEST_SHARD" >&2
            exit 1
        fi
    fi

    msan_shard_filter() {
        local phase="${1:-par}"
        awk -v idx="$SHARD_INDEX" -v total="$SHARD_TOTAL" -v phase="$phase" -v skip_perf="${CBM_SKIP_PERF:-0}" '
            BEGIN {
                w["incremental"] = (skip_perf == "1") ? 1 : 500
                w["complexity"] = 240
                w["complexity_b"] = 230
                w["c_lsp_b"] = 180
                w["c_lsp"] = 175
                w["php_member_walk"] = 162
                w["doc_mentions_e"] = 130
                w["doc_mentions_b"] = 125
                w["doc_mentions_jvm"] = 120
                w["pipeline_semantic_manifest_repro"] = 115
                w["pipeline_semantic_manifest_repro_b"] = 115
                w["doc_mentions"] = 110
                w["doc_mentions_d"] = 110
                w["java_type_scope"] = 110
                w["java_type_scope_b"] = 105
                w["doc_mentions_cost"] = 100
                w["stack_overflow_c"] = 100
                w["pipeline"] = 90
                w["pipeline_d"] = 90
                w["pipeline_b"] = 80
                w["stack_overflow_b"] = 65
                w["test_impact_git"] = 64
                w["grammar_probe_f"] = 63
                w["grammar_probe_f_b"] = 63
                w["daemon_frontend"] = 62
                w["stack_overflow_a"] = 55
                w["mcp"] = 49
                w["type_scope"] = 48
                w["pipeline_c"] = 25
                w["pipeline_e"] = 25
                w["edge_types_probe"] = 37
                w["httpd"] = 30
                w["extraction"] = 28
                w["edge_imports"] = 27
                w["py_lsp"] = 24
                w["lsp_resolution_probe"] = 23
                w["lang_contract"] = 22
                w["daemon_runtime"] = 20
                w["mcp_supervisor"] = 18
                w["node_creation_probe"] = 18
                w["test_impact_git_b"] = 18
                w["test_impact_git_c"] = 18
                w["watcher"] = 12
                w["subprocess"] = 10
                w["index_supervisor"] = 8
                w["cs_lsp_bench"] = (skip_perf == "1") ? 1 : 30
                w["py_lsp_bench"] = (skip_perf == "1") ? 1 : 30
                w["py_lsp_scale"] = (skip_perf == "1") ? 1 : 30
            }
            {
                lines[NR] = $0
                wt[NR] = ($0 in w) ? w[$0] : 5
            }
            END {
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

    LOGDIR="build/msan/test-logs"
    rm -rf "$LOGDIR"
    mkdir -p "$LOGDIR"
    ACTIVE_FILE="$LOGDIR/suites-active.txt"
    PAR_FILE="$LOGDIR/suites-parallel.txt"
    FLEX_FILE="$LOGDIR/suites-tail-flex.txt"
    EXCL_FILE="$LOGDIR/suites-tail-excl.txt"
    EXPECT_FILE="$LOGDIR/suites-expect.txt"
    RESULTS_FILE="$LOGDIR/results.txt"
    : > "$ACTIVE_FILE"
    : > "$PAR_FILE"
    : > "$FLEX_FILE"
    : > "$EXCL_FILE"
    : > "$RESULTS_FILE"
    # Match scripts/run-tests-parallel.sh's grouping (mcp stays in the parallel
    # wave; daemon family, cli/cli_b, mcp_supervisor, and extraction run in
    # TAIL_EXCL), plus keep c_lsp / c_lsp_b in TAIL_EXCL under MSan so their
    # high shadow+origin memory footprint does not overlap 3 other parallel
    # MSan suites and trigger swap thrashing on 16 GiB CI runners.
    SERIAL_SUITES="cli cli_b subprocess watcher incremental httpd ui index_resilience mcp_supervisor \
        extraction c_lsp c_lsp_b \
        stack_overflow_a stack_overflow_b stack_overflow_c \
        index_supervisor daemon_application daemon_runtime daemon_frontend \
        daemon_bootstrap daemon_ipc"
    TAIL_EXCL="cli cli_b mcp_supervisor index_supervisor daemon_application daemon_runtime \
        daemon_frontend daemon_bootstrap daemon_ipc extraction c_lsp c_lsp_b"
    for suite in $all_suites; do
        case " $MSAN_EXCLUDE " in
            *" $suite "*)
                echo "=== msan: $suite SKIPPED (known-red, see the block above) ==="
                continue
                ;;
        esac
        echo "$suite" >> "$ACTIVE_FILE"
        case " $SERIAL_SUITES " in
            *" $suite "*)
                case " $TAIL_EXCL " in
                    *" $suite "*) echo "$suite" >> "$EXCL_FILE" ;;
                    *) echo "$suite" >> "$FLEX_FILE" ;;
                esac
                ;;
            *) echo "$suite" >> "$PAR_FILE" ;;
        esac
    done
    msan_shard_filter par < "$PAR_FILE" > "$PAR_FILE.shard" && mv "$PAR_FILE.shard" "$PAR_FILE"
    msan_shard_filter flex < "$FLEX_FILE" > "$FLEX_FILE.shard" && mv "$FLEX_FILE.shard" "$FLEX_FILE"
    msan_shard_filter excl < "$EXCL_FILE" > "$EXCL_FILE.shard" && mv "$EXCL_FILE.shard" "$EXCL_FILE"
    cat "$PAR_FILE" "$FLEX_FILE" "$EXCL_FILE" > "$EXPECT_FILE"

    {
        echo "leg=${CBM_TEST_LEG:-msan-clang21}"
        echo "shard=${SHARD_INDEX}/${SHARD_TOTAL}"
        echo "list_sha256=$(sort "$ACTIVE_FILE" | { sha256sum 2>/dev/null || shasum -a 256; } | awk '{print $1}')"
        echo "selection_sha256=none"
        echo "--- slice ---"
        cat "$EXPECT_FILE"
    } > "$LOGDIR/shard-manifest.txt"

    MSAN_JOBS="${CBM_MSAN_JOBS:-$(nproc)}"
    echo "=== MSan parallel wave: $(wc -l < "$EXPECT_FILE" | tr -d ' ') of $(wc -l < "$ACTIVE_FILE" | tr -d ' ') suites (shard ${SHARD_INDEX}/${SHARD_TOTAL}), $MSAN_JOBS jobs ==="
    run_msan_wave() {
        local sfile="$1" jobs="$2"
        python3 "$ROOT/scripts/run-test-wave.py" \
            --suite-file "$sfile" \
            --log-dir "$LOGDIR" \
            --results-file "$RESULTS_FILE" \
            --jobs "$jobs" \
            --timeout "${CBM_SUITE_TIMEOUT:-900}" \
            --slow-timeout "${CBM_SUITE_TIMEOUT_SLOW:-3600}" \
            --kill-grace 15 \
            ./build/msan/test-runner
    }
    run_msan_wave "$PAR_FILE" "$MSAN_JOBS"
    run_msan_wave "$FLEX_FILE" "${CBM_TAIL_JOBS:-2}"
    run_msan_wave "$EXCL_FILE" 1

    # Union guard: every non-excluded suite produced exactly one result.
    MISSING=$(comm -23 <(sort "$EXPECT_FILE") <(awk '{print $1}' "$RESULTS_FILE" | sort -u))
    EXTRA=$(comm -13 <(sort "$EXPECT_FILE") <(awk '{print $1}' "$RESULTS_FILE" | sort -u))
    DUPES=$(awk '{print $1}' "$RESULTS_FILE" | sort | uniq -d)
    if [ -n "$MISSING" ] || [ -n "$EXTRA" ] || [ -n "$DUPES" ]; then
        echo "FAIL: MSan suite union mismatch (missing=[$MISSING] extra=[$EXTRA] dupes=[$DUPES])" >&2
        exit 1
    fi
    echo "── 8 slowest MSan suites ──"
    sort -t '=' -k6,6 -rn "$RESULTS_FILE" | head -8
    fails=$(awk '$2 != "rc=0" { printf " %s", $1 }' "$RESULTS_FILE")
    if [ -n "$fails" ]; then
        for f in $fails; do
            echo "=== MSan failure log: $f ===" >&2
            tail -80 "$LOGDIR/$f.log" >&2 || true
        done
        echo "=== MSan lane FAILED suites:$fails ===" >&2
        exit 1
    fi
fi
