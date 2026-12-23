#!/usr/bin/env bash
set -euo pipefail

# Regression guard for the ts_runtime unity build.  ts_runtime.c includes
# vendored/ts_runtime/src/lib.c, which in turn includes the rest of the runtime.
# A change below that wrapper must invalidate every build variant.

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
WORKDIR="$(mktemp -d)"
trap 'rm -rf "$WORKDIR"' EXIT

DEPENDENCIES=(
    internal/cbm/vendored/ts_runtime/src/stack.c
    internal/cbm/vendored/ts_runtime/src/stack.h
    internal/cbm/vendored/ts_runtime/src/unicode/utf8.h
    internal/cbm/vendored/ts_runtime/include/tree_sitter/api.h
)

cd "$ROOT"

for dependency in "${DEPENDENCIES[@]}"; do
    if [[ ! -f "$dependency" ]]; then
        echo "FAIL: expected tree-sitter runtime dependency is missing: $dependency"
        exit 1
    fi
done

# Probe all 4 dependencies concurrently (each into its own temp build dir) so
# make startup overhead overlaps across cores, especially on Windows MSYS2.
pids=()
dep_idx=0
for dependency in "${DEPENDENCIES[@]}"; do
    dep_idx=$((dep_idx + 1))
    (
        dep_dir="$WORKDIR/build-$dep_idx"
        mkdir -p "$dep_dir"
        for target_name in ts_runtime.o tsan_ts_runtime.o prod_ts_runtime.o; do
            target="$dep_dir/$target_name"
            # Make the object newer than its currently-declared prerequisites.
            # -W then asks make whether changing the unity-included file would
            # rebuild it, without compiling or modifying the source tree.
            touch "$target"

            status=0
            make -f Makefile.cbm -q -W "$dependency" \
                BUILD_DIR="$dep_dir" "$target" || status=$?

            if [[ $status -eq 0 ]]; then
                echo "FAIL: $target would stay stale after changing $dependency"
                exit 1
            fi
            if [[ $status -ne 1 ]]; then
                echo "FAIL: make dependency probe failed for $target and $dependency (exit $status)"
                exit 1
            fi
        done
    ) &
    pids+=("$!")
done

failed=0
for pid in "${pids[@]}"; do
    if ! wait "$pid"; then
        failed=1
    fi
done
if [[ $failed -ne 0 ]]; then
    exit 1
fi

echo "PASS: all tree-sitter runtime unity objects track included sources and headers"
