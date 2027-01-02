#!/usr/bin/env bash
# Contract: release candidates are immutable derivations of one linker output,
# exactly the host platform's form set. This uses the host's real
# compiler/strip/signing tools.
set -euo pipefail
# The input below is a stub compiled with the compiler's defaults, not a
# release link: it exercises derivation (strip/codesign/hash binding), not the
# link flags. Declare it a fixture so the composition gate reports A1d-bind-now
# (eager binding, a -z now property of Makefile.cbm) as n/a instead of failing
# on the fixture's own link; every other assertion still runs on it.
export CBM_COMPOSITION_FIXTURE=1

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FIX="$(mktemp -d "${TMPDIR:-/tmp}/cbm-candidate-derive.XXXXXX")"
trap 'rm -rf "$FIX"' EXIT

PREPARE="$ROOT/scripts/ci/prepare-release-candidates.sh"

[[ -x "$PREPARE" ]] || {
    echo "FAIL: missing executable release-candidate producer: $PREPARE" >&2
    exit 1
}
command -v python3 >/dev/null 2>&1 || { echo "FAIL: python3 is required" >&2; exit 1; }
command -v "${CC:-cc}" >/dev/null 2>&1 || {
    echo "SKIP: no native C compiler is available for derivation contract"
    exit 0
}

case "$(uname -s)" in
Darwin) GOOS=darwin ;;
Linux) GOOS=linux ;;
MINGW* | MSYS* | CYGWIN*) GOOS=windows ;;
*) echo "SKIP: unsupported native kernel $(uname -s)"; exit 0 ;;
esac
case "$(uname -m)" in
x86_64 | amd64 | AMD64) GOARCH=amd64 ;;
arm64 | aarch64 | ARM64) GOARCH=arm64 ;;
*) echo "SKIP: unsupported native architecture $(uname -m)"; exit 0 ;;
esac

TARGET="$GOOS-$GOARCH"
BINARY_NAME=codebase-memory-mcp
[[ "$GOOS" == windows ]] && BINARY_NAME+=.exe
INPUT="$FIX/$BINARY_NAME"

python3 - "$FIX/stub.c" <<'PY'
import pathlib
import sys

pathlib.Path(sys.argv[1]).write_text(
    r'''#include <stdio.h>
#include <stdlib.h>
#include <string.h>
static const char release_canary[] =
    "codebase-memory-mcp OMIT_LOAD_EXTENSION candidate-derivation-contract";
static _Thread_local unsigned long release_tls_counter;
static int visible_symbol_for_real_strip(int value) { return value + 17; }
int main(int argc, char **argv) {
    const char *sentinel = getenv("CBM_CANDIDATE_EXEC_SENTINEL");
    if (sentinel) {
        FILE *handle = fopen(sentinel, "wb");
        if (handle) fclose(handle);
    }
    release_tls_counter += (unsigned long)argc;
    if (argc == 2 && strcmp(argv[1], "--version") == 0) {
        puts("codebase-memory-mcp 0.0.0-candidate-contract");
        return 0;
    }
    puts(release_canary);
    return visible_symbol_for_real_strip(argc) == -1 || release_tls_counter == 0;
}
''',
    encoding="utf-8",
)
PY
"${CC:-cc}" -g -O0 -o "$INPUT" "$FIX/stub.c"
INPUT_SHA="$(python3 - "$INPUT" <<'PY'
import hashlib, pathlib, sys
print(hashlib.sha256(pathlib.Path(sys.argv[1]).read_bytes()).hexdigest())
PY
)"

OUT="$FIX/published"
env CBM_CANDIDATE_EXEC_SENTINEL="$FIX/executed-before-selection" \
    STRIP="${STRIP:-$(command -v strip)}" CODESIGN="${CODESIGN:-$(command -v codesign 2>/dev/null || true)}" \
    "$PREPARE" "$GOOS" "$GOARCH" --binary "$INPUT" --out-dir "$OUT"
[[ ! -e "$FIX/executed-before-selection" ]] || {
    echo "FAIL: candidate producer executed a binary before VirusTotal selection" >&2
    exit 1
}

# Candidate forms per platform (policy cbm-vt-candidate-selection-v2), in the
# canonical order: macOS adds `strip -x`, Windows publishes no unstripped form.
case "$GOOS" in
darwin) FORMS="unstripped debug-stripped locals-stripped stripped" ;;
windows) FORMS="debug-stripped stripped" ;;
*) FORMS="unstripped debug-stripped stripped" ;;
esac
PROVENANCE="$OUT/$TARGET/candidate-provenance.tsv"
for path in "$PROVENANCE" $(for form in $FORMS; do printf '%s\n' "$OUT/$TARGET/$form/$BINARY_NAME"; done); do
    [[ -f "$path" && ! -L "$path" ]] || { echo "FAIL: missing regular output $path" >&2; exit 1; }
done
for form in unstripped debug-stripped locals-stripped stripped; do
    case " $FORMS " in *" $form "*) continue ;; esac
    [[ ! -e "$OUT/$TARGET/$form" ]] || { echo "FAIL: $GOOS published a $form form it must not have" >&2; exit 1; }
done

# `strip -x` removes local symbols and keeps global ones: the fixture's static
# function (a local symbol at -O0) is gone, `main` is still there.
if [[ "$GOOS" == darwin ]] && command -v nm >/dev/null 2>&1; then
    nm "$OUT/$TARGET/unstripped/$BINARY_NAME" | grep -q 'visible_symbol_for_real_strip' || {
        echo "FAIL: fixture lost its local symbol before derivation; the strip -x check would be vacuous" >&2
        exit 1
    }
    LOCALS_SYMBOLS="$(nm "$OUT/$TARGET/locals-stripped/$BINARY_NAME")"
    grep -q 'visible_symbol_for_real_strip' <<<"$LOCALS_SYMBOLS" && {
        echo "FAIL: locals-stripped kept a local symbol" >&2
        exit 1
    }
    grep -Eq ' T _main$' <<<"$LOCALS_SYMBOLS" || {
        echo "FAIL: locals-stripped dropped the global symbols strip -x keeps" >&2
        exit 1
    }
fi

# The source is never the place stripping/signing occurs.
[[ "$(python3 - "$INPUT" <<'PY'
import hashlib, pathlib, sys
print(hashlib.sha256(pathlib.Path(sys.argv[1]).read_bytes()).hexdigest())
PY
)" == "$INPUT_SHA" ]] || { echo "FAIL: linker output was mutated in place" >&2; exit 1; }

python3 - "$PROVENANCE" "$OUT/$TARGET" "$INPUT_SHA" "$TARGET" "$BINARY_NAME" $FORMS <<'PY'
from __future__ import annotations

import csv
import hashlib
import pathlib
import stat
import sys

manifest = pathlib.Path(sys.argv[1])
target_root = pathlib.Path(sys.argv[2])
source_hash = sys.argv[3]
target = sys.argv[4]
binary_name = sys.argv[5]
forms = sys.argv[6:]
transforms = {"unstripped": "copy", "debug-stripped": "strip-debug",
              "locals-stripped": "strip-locals", "stripped": "strip"}
lines = manifest.read_text(encoding="utf-8").splitlines()
if not lines or lines[0] != "# cbm-release-candidate-provenance-v1":
    raise SystemExit("FAIL: candidate provenance marker is missing")
rows = list(csv.DictReader(lines[1:], delimiter="\t"))
expected_fields = (
    "target", "variant", "relative_path", "source_sha256", "pre_sign_sha256",
    "sha256", "size", "format", "architecture", "linkage", "transform",
    "signature", "strip_tool", "strip_version", "pair_verification",
)
actual_fields = tuple(rows[0].keys()) if rows else ()
if actual_fields != expected_fields:
    raise SystemExit("FAIL: candidate provenance header changed")
if [row["variant"] for row in rows] != forms:
    raise SystemExit("FAIL: provenance rows are not this platform's forms in canonical order")
if any(row["target"] != target for row in rows):
    raise SystemExit("FAIL: provenance target is not exact")
if any(row["source_sha256"] != source_hash for row in rows):
    raise SystemExit("FAIL: every candidate must bind the unchanged linker-output hash")
digests = [row["sha256"] for row in rows]
if len(set(digests)) != len(digests):
    # Identical candidates would be one VirusTotal draw wearing several hats,
    # and the selector would believe it has alternatives that do not exist.
    raise SystemExit("FAIL: strip did not produce byte-distinct candidates")
if [row["transform"] for row in rows] != [transforms[form] for form in forms]:
    raise SystemExit("FAIL: transforms are not explicit copy/strip-debug/strip-locals/strip")
unstripped = [row for row in rows if row["variant"] == "unstripped"]
if unstripped and unstripped[0]["pre_sign_sha256"] != source_hash:
    raise SystemExit("FAIL: the unstripped form is not the unchanged linker output before signing")
if any(row["pair_verification"] != "same-linker-output-v1" for row in rows):
    raise SystemExit("FAIL: common linker-output provenance is not recorded")
if target.startswith("darwin-") and any(row["signature"] != "adhoc-verified" for row in rows):
    raise SystemExit("FAIL: every final Darwin candidate must be ad-hoc-signature verified")
for row in rows:
    expected_rel = f'{row["variant"]}/{binary_name}'
    if row["relative_path"] != expected_rel:
        raise SystemExit(f"FAIL: unsafe/noncanonical candidate path {row['relative_path']!r}")
    path = target_root / pathlib.PurePosixPath(row["relative_path"])
    data = path.read_bytes()
    if hashlib.sha256(data).hexdigest() != row["sha256"] or len(data) != int(row["size"]):
        raise SystemExit(f"FAIL: provenance is not content-bound: {path}")
    if stat.S_IMODE(path.stat().st_mode) & 0o222:
        raise SystemExit(f"FAIL: published candidate is writable: {path}")
    if not stat.S_IMODE(path.stat().st_mode) & 0o111:
        raise SystemExit(f"FAIL: published candidate lost executable mode: {path}")
PY

# An explicit unusable strip tool is a hard failure, and atomic publication
# means it leaves no target directory or half-manifest behind.
FAILED_OUT="$FIX/failed-publication"
if STRIP="$FIX/does-not-exist" "$PREPARE" "$GOOS" "$GOARCH" \
    --binary "$INPUT" --out-dir "$FAILED_OUT" >"$FIX/failure.out" 2>&1; then
    echo "FAIL: producer silently fell back after an explicit STRIP failed" >&2
    exit 1
fi
[[ ! -e "$FAILED_OUT/$TARGET" ]] || {
    echo "FAIL: failed derivation left a partial published target" >&2
    exit 1
}

# A6 glibc floor (check-binary-composition.sh), on the STRIPPED candidate: the
# loader's version-needs table must survive the strongest strip. A malformed
# floor is a usage error everywhere. On glibc Linux the stub requires some
# GLIBC_2.x, so no glibc predates floor 1.0 (must FAIL) and none reaches 999.0
# (must PASS; the C stub needs no GLIBCXX_*). Mach-O / PE report n/a. A
# non-glibc Linux (musl) cannot prove a glibc floor and must fail closed.
GATE="$ROOT/scripts/ci/check-binary-composition.sh"
STRIPPED="$OUT/$TARGET/stripped/$BINARY_NAME"
FLOOR_OUT="$FIX/floor.out"
if CBM_GLIBC_FLOOR=2.x bash "$GATE" "$STRIPPED" >"$FLOOR_OUT" 2>&1; then
    echo "FAIL: a malformed CBM_GLIBC_FLOOR was accepted" >&2
    exit 1
elif [[ $? -ne 2 ]]; then
    echo "FAIL: a malformed CBM_GLIBC_FLOOR must be a usage error (exit 2)" >&2
    exit 1
fi
floor_status=0
CBM_GLIBC_FLOOR=1.0 bash "$GATE" "$STRIPPED" >"$FLOOR_OUT" 2>&1 || floor_status=$?
if [[ "$GOOS" != linux ]]; then
    [[ $floor_status -eq 0 ]] && grep -q '^n/a  A6-glibc-floor' "$FLOOR_OUT" || {
        echo "FAIL: A6-glibc-floor must be reported n/a for a $GOOS binary" >&2
        cat "$FLOOR_OUT" >&2
        exit 1
    }
elif getconf GNU_LIBC_VERSION >/dev/null 2>&1; then
    [[ $floor_status -eq 1 ]] && grep -q '^FAIL A6-glibc-floor .*newer than floor 1.0' "$FLOOR_OUT" || {
        echo "FAIL: floor 1.0 must fail a glibc-linked binary (A6-glibc-floor)" >&2
        cat "$FLOOR_OUT" >&2
        exit 1
    }
    CBM_GLIBC_FLOOR=999.0 CBM_GLIBCXX_FLOOR=999.0 bash "$GATE" "$STRIPPED" >"$FLOOR_OUT" 2>&1 &&
        grep -q '^PASS A6-glibc-floor .*GLIBC_.* <= floor 999.0' "$FLOOR_OUT" &&
        grep -q '^PASS A6-glibc-floor .*no GLIBCXX_\* version required' "$FLOOR_OUT" || {
        echo "FAIL: floor 999.0 must pass a glibc-linked C binary (A6-glibc-floor)" >&2
        cat "$FLOOR_OUT" >&2
        exit 1
    }
else
    [[ $floor_status -eq 1 ]] && grep -q '^FAIL A6-glibc-floor .*requires no GLIBC_' "$FLOOR_OUT" || {
        echo "FAIL: a non-glibc Linux binary must fail a declared glibc floor closed" >&2
        cat "$FLOOR_OUT" >&2
        exit 1
    }
fi

echo "PASS: native $GOOS candidates ($FORMS) derive from one linker output and publish atomically; the glibc floor binds on the stripped candidate"
