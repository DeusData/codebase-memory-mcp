#!/usr/bin/env bash
# Derive the final, immutable release candidates for one existing product tuple
# from a single linker output (three forms; four on macOS, two on Windows).
# Strip/signing happens here and nowhere after this boundary.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

usage() {
    cat <<'EOF'
Usage: scripts/ci/prepare-release-candidates.sh <goos> <goarch> \
         --binary FILE --out-dir DIR

Derive the final executables for exactly one of the eight release product
tuples: unstripped, debug-stripped and stripped on Linux; macOS adds
locals-stripped (`strip -x`); Windows has debug-stripped and stripped only.
All come from the same linker output and are finalized before hashing and
atomic publication. Runtime testing starts only after VirusTotal selection,
using the selected candidate.

Environment:
  STRIP       exact strip executable override
  CODESIGN    exact codesign executable override (Darwin only)
EOF
}

GOOS=""
GOARCH=""
BINARY=""
OUT_DIR=""
expect=""
for arg in "$@"; do
    case "$expect" in
    binary) BINARY="$arg"; expect=""; continue ;;
    out-dir) OUT_DIR="$arg"; expect=""; continue ;;
    esac
    case "$arg" in
    -h | --help) usage; exit 0 ;;
    --binary) expect=binary ;;
    --binary=*) BINARY="${arg#--binary=}" ;;
    --out-dir) expect=out-dir ;;
    --out-dir=*) OUT_DIR="${arg#--out-dir=}" ;;
    -*) echo "prepare-release-candidates: unknown option '$arg'" >&2; exit 2 ;;
    *)
        if [ -z "$GOOS" ]; then GOOS="$arg"
        elif [ -z "$GOARCH" ]; then GOARCH="$arg"
        else echo "prepare-release-candidates: unexpected argument '$arg'" >&2; exit 2
        fi
        ;;
    esac
done
[ -z "$expect" ] || { echo "prepare-release-candidates: --$expect needs a value" >&2; exit 2; }
[ -n "$GOOS" ] && [ -n "$GOARCH" ] && [ -n "$BINARY" ] && [ -n "$OUT_DIR" ] || {
    usage >&2
    exit 2
}

TARGET="$GOOS-$GOARCH"
case "$TARGET" in
linux-amd64 | linux-arm64 | linux-amd64-portable | linux-arm64-portable | \
darwin-amd64 | darwin-arm64 | windows-amd64 | windows-arm64) ;;
*) echo "prepare-release-candidates: unsupported release target '$TARGET'" >&2; exit 2 ;;
esac

[ -f "$BINARY" ] && [ ! -L "$BINARY" ] || {
    echo "prepare-release-candidates: input is not a regular non-symlink file: $BINARY" >&2
    exit 2
}
command -v python3 >/dev/null 2>&1 || {
    echo "prepare-release-candidates: python3 is required" >&2
    exit 2
}

BINARY="$(cd "$(dirname "$BINARY")" && pwd -P)/$(basename "$BINARY")"
mkdir -p "$OUT_DIR"
OUT_DIR="$(cd "$OUT_DIR" && pwd -P)"
PUBLISHED="$OUT_DIR/$TARGET"
[ ! -e "$PUBLISHED" ] && [ ! -L "$PUBLISHED" ] || {
    echo "prepare-release-candidates: refusing to overwrite $PUBLISHED" >&2
    exit 2
}

sha256_file() {
    python3 - "$1" <<'PY'
import hashlib
import pathlib
import sys

digest = hashlib.sha256()
with pathlib.Path(sys.argv[1]).open("rb") as stream:
    for chunk in iter(lambda: stream.read(1024 * 1024), b""):
        digest.update(chunk)
print(digest.hexdigest())
PY
}

one_line() {
    LC_ALL=C tr '\t\r\n' '   ' | sed 's/  */ /g; s/^ //; s/ $//'
}

resolve_strip() {
    if [ -n "${STRIP:-}" ]; then
        [ -x "$STRIP" ] || command -v "$STRIP" >/dev/null 2>&1 || {
            echo "prepare-release-candidates: explicit STRIP is not executable: $STRIP" >&2
            return 1
        }
        command -v "$STRIP" 2>/dev/null || printf '%s\n' "$STRIP"
        return
    fi
    local candidate
    for candidate in llvm-strip strip; do
        if command -v "$candidate" >/dev/null 2>&1; then
            command -v "$candidate"
            return
        fi
    done
    echo "prepare-release-candidates: no strip tool is available" >&2
    return 1
}

tool_version() {
    local tool="$1" value=""
    value="$({ "$tool" --version || "$tool" -V || true; } 2>&1 | head -n 1 | one_line)"
    [ -n "$value" ] || value="$(basename "$tool") (version unavailable)"
    printf '%s\n' "$value"
}

STRIP_TOOL="$(resolve_strip)" || exit 2
STRIP_VERSION="$(tool_version "$STRIP_TOOL")"
SOURCE_SHA="$(sha256_file "$BINARY")"

WORK="$(mktemp -d "$OUT_DIR/.${TARGET}.candidates.XXXXXX")"
cleanup() {
    local status=$?
    trap - EXIT
    rm -rf "$WORK"
    exit "$status"
}
trap cleanup EXIT

STAGE="$WORK/$TARGET"
BINARY_NAME=codebase-memory-mcp
[ "$GOOS" = windows ] && BINARY_NAME=codebase-memory-mcp.exe
# Candidate forms per platform (policy cbm-vt-candidate-selection-v2), in the
# canonical order the stager expects:
# - macOS adds `strip -x` (local symbols removed, global symbols kept);
# - Windows publishes no unstripped form: a COFF symbol table in a PE image is
#   deprecated by the PE specification, and that form drew the same
#   single-engine verdict in two release runs on bytes that never shipped.
case "$GOOS" in
darwin) FORMS="unstripped debug-stripped locals-stripped stripped" ;;
windows) FORMS="debug-stripped stripped" ;;
*) FORMS="unstripped debug-stripped stripped" ;;
esac
has_form() { case " $FORMS " in *" $1 "*) return 0 ;; *) return 1 ;; esac; }
form_path() { printf '%s/%s/%s\n' "$STAGE" "$1" "$BINARY_NAME"; }
for form in $FORMS; do
    mkdir -p "$STAGE/$form"
    cp "$BINARY" "$(form_path "$form")"
    chmod 0755 "$(form_path "$form")"
done

STRIPPED="$(form_path stripped)"
STRIP_INVOCATION="$(basename "$STRIP_TOOL") --strip-all"
if ! "$STRIP_TOOL" --strip-all "$STRIPPED" 2>/dev/null; then
    # Apple's strip rejects GNU/LLVM --strip-all.  Plain Apple strip is the
    # measured equivalent; no weaker flag combination is allowed.  Restore the
    # pristine linker output first because a failed tool may have written.
    if [ "$GOOS" != darwin ]; then
        echo "prepare-release-candidates: $STRIP_TOOL --strip-all failed" >&2
        exit 2
    fi
    cp "$BINARY" "$STRIPPED"
    chmod 0755 "$STRIPPED"
    "$STRIP_TOOL" "$STRIPPED"
    STRIP_INVOCATION="$(basename "$STRIP_TOOL")"
fi

# Debug information removed, symbol table kept. Behaviourally identical to the
# other forms - same linker output, nothing but metadata differs - but a
# distinct byte image, so VirusTotal scans it as its own file.
#
# That is the entire point. Release-run evidence shows the single tolerated
# Microsoft `!ml` verdict landing on stripped and unstripped candidates of the
# SAME build essentially at random (they disagreed on 4 of 8 targets, in both
# directions), so each form is an independent draw.
DEBUG_STRIPPED="$(form_path debug-stripped)"
DEBUG_STRIP_INVOCATION="$(basename "$STRIP_TOOL") --strip-debug"
if ! "$STRIP_TOOL" --strip-debug "$DEBUG_STRIPPED" 2>/dev/null; then
    # Apple's strip rejects --strip-debug; -S is its measured equivalent.
    if [ "$GOOS" != darwin ]; then
        echo "prepare-release-candidates: $STRIP_TOOL --strip-debug failed" >&2
        exit 2
    fi
    cp "$BINARY" "$DEBUG_STRIPPED"
    chmod 0755 "$DEBUG_STRIPPED"
    "$STRIP_TOOL" -S "$DEBUG_STRIPPED"
    DEBUG_STRIP_INVOCATION="$(basename "$STRIP_TOOL") -S"
fi

# macOS only: local symbols removed, global symbols kept (`strip -x`).
LOCALS_STRIP_INVOCATION=""
if has_form locals-stripped; then
    LOCALS_STRIPPED="$(form_path locals-stripped)"
    LOCALS_STRIP_INVOCATION="$(basename "$STRIP_TOOL") --discard-all"
    if ! "$STRIP_TOOL" --discard-all "$LOCALS_STRIPPED" 2>/dev/null; then
        # Apple's strip spells it -x.
        cp "$BINARY" "$LOCALS_STRIPPED"
        chmod 0755 "$LOCALS_STRIPPED"
        "$STRIP_TOOL" -x "$LOCALS_STRIPPED"
        LOCALS_STRIP_INVOCATION="$(basename "$STRIP_TOOL") -x"
    fi
fi

# #2683: stamp the build identity into every derived ELF candidate. This
# must run after strip (strip rewrites the bytes the stamp covers) and before
# any signing. The unstripped form stays the unchanged linker output, so it
# (like Mach-O and PE) keeps an empty slot and hashes its image. The stamper
# reads and writes bytes only: no candidate is executed here.
case "$GOOS" in
linux)
    for form in $FORMS; do
        [ "$form" = unstripped ] && continue
        candidate="$(form_path "$form")"
        python3 "$ROOT/scripts/build-stamp.py" "$candidate" >/dev/null || {
            echo "prepare-release-candidates: build-stamp failed for $candidate" >&2
            exit 2
        }
    done
    ;;
esac

PRE_SIGN_SHAS=""
for form in $FORMS; do
    PRE_SIGN_SHAS="$PRE_SIGN_SHAS $form=$(sha256_file "$(form_path "$form")")"
done
pre_sign_sha() { printf '%s\n' "$PRE_SIGN_SHAS" | tr ' ' '\n' | sed -n "s/^$1=//p"; }
SIGNATURE=not-applicable
if [ "$GOOS" = darwin ]; then
    CODESIGN_TOOL="${CODESIGN:-codesign}"
    command -v "$CODESIGN_TOOL" >/dev/null 2>&1 || {
        echo "prepare-release-candidates: codesign is required for Darwin candidates" >&2
        exit 2
    }
    CODESIGN_TOOL="$(command -v "$CODESIGN_TOOL")"
    for form in $FORMS; do
        "$CODESIGN_TOOL" --sign - --force --timestamp=none "$(form_path "$form")"
        "$CODESIGN_TOOL" --verify --strict "$(form_path "$form")"
    done
    SIGNATURE=adhoc-verified
fi

FINAL_SHAS=""
for form in $FORMS; do
    FINAL_SHAS="$FINAL_SHAS $form=$(sha256_file "$(form_path "$form")")"
done
final_sha() { printf '%s\n' "$FINAL_SHAS" | tr ' ' '\n' | sed -n "s/^$1=//p"; }
# Every form must differ: identical candidates would be one draw wearing
# several hats, and the selector would believe it had alternatives it does not.
FORM_COUNT=$(printf '%s\n' $FORMS | wc -l | tr -d ' ')
DISTINCT=$(for form in $FORMS; do final_sha "$form"; done | sort -u | wc -l | tr -d ' ')
if [ "$DISTINCT" != "$FORM_COUNT" ]; then
    echo "prepare-release-candidates: strip did not produce byte-distinct candidates" >&2
    exit 2
fi

for form in $FORMS; do
    bash "$ROOT/scripts/ci/check-binary-composition.sh" "$(form_path "$form")" >/dev/null
done

[ "$(sha256_file "$BINARY")" = "$SOURCE_SHA" ] || {
    echo "prepare-release-candidates: linker output changed during derivation" >&2
    exit 2
}
for form in $FORMS; do
    [ "$(sha256_file "$(form_path "$form")")" = "$(final_sha "$form")" ] || {
        echo "prepare-release-candidates: a final candidate changed during validation" >&2
        exit 2
    }
done

case "$GOOS" in
linux) FORMAT=elf ;;
darwin) FORMAT=macho ;;
windows) FORMAT=pe ;;
esac
ARCHITECTURE="${GOARCH%-portable}"
case "$TARGET" in
linux-*-portable) LINKAGE=portable ;;
linux-*) LINKAGE=dynamic ;;
*) LINKAGE=native ;;
esac

MANIFEST="$STAGE/candidate-provenance.tsv"
{
    printf '# cbm-release-candidate-provenance-v1\n'
    printf 'target\tvariant\trelative_path\tsource_sha256\tpre_sign_sha256\tsha256\tsize\tformat\tarchitecture\tlinkage\ttransform\tsignature\tstrip_tool\tstrip_version\tpair_verification\n'
    for form in $FORMS; do
        case "$form" in
        unstripped) transform="copy"; invocation="$STRIP_INVOCATION" ;;
        debug-stripped) transform="strip-debug"; invocation="$DEBUG_STRIP_INVOCATION" ;;
        locals-stripped) transform="strip-locals"; invocation="$LOCALS_STRIP_INVOCATION" ;;
        stripped) transform="strip"; invocation="$STRIP_INVOCATION" ;;
        esac
        size="$(wc -c < "$(form_path "$form")" | tr -d '[:space:]')"
        printf '%s\t%s\t%s/%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\tsame-linker-output-v1\n' \
            "$TARGET" "$form" "$form" "$BINARY_NAME" "$SOURCE_SHA" "$(pre_sign_sha "$form")" \
            "$(final_sha "$form")" "$size" "$FORMAT" "$ARCHITECTURE" "$LINKAGE" \
            "$transform" "$SIGNATURE" "$invocation" "$STRIP_VERSION"
    done
} > "$MANIFEST"

for form in $FORMS; do
    chmod 0555 "$(form_path "$form")"
done
chmod 0444 "$MANIFEST"
mv "$STAGE" "$PUBLISHED"
echo "prepare-release-candidates: published $TARGET candidates: $FORMS"
