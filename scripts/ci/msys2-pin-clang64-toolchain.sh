#!/usr/bin/env bash
# Pin every installed MSYS2 CLANG64 (Windows x86_64) package to the package set
# of the crash-free 2026-12-02 runs (scripts/ci/msys2-clang64-lock.txt).
#
# Why: between 2026-12-02 and 2026-12-04 MSYS2 moved CLANG64 from LLVM 22.1.8
# to 23.1.5 and the mingw-w64 runtime from r426 to r598. Since then, Windows
# x86_64 test legs intermittently crash with an access violation (0xC0000005)
# at the first test of a suite (extraction_imports, rust_lsp, c_lsp_b,
# java_lsp), which never happened on the earlier set. The release binary is
# built with the same toolchain, so it is pinned here too until the cause is
# understood.
#
# The whole installed set is pinned, not only the compiler: other CLANG64 tools
# (ccache, Python) are linked against the shared C++ runtime, so downgrading the
# runtime alone leaves them unable to start. Packages come from the official
# repository via `pacman -U`, which verifies each signature against the MSYS2
# keyring. The script fails closed on any installed CLANG64 package the lock
# does not list, on an inconsistent package database, and on any compiler
# other than clang 22.1.8. Other MSYSTEMs (CLANGARM64) are left alone.
set -euo pipefail

if [ "${MSYSTEM:-}" != "CLANG64" ]; then
  echo "msys2-pin-clang64-toolchain: MSYSTEM=${MSYSTEM:-unset}, nothing to pin"
  exit 0
fi

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
lock="${here}/msys2-clang64-lock.txt"
repo="https://repo.msys2.org/mingw/clang64"
prefix="mingw-w64-clang-x86_64-"

declare -A want=()
while read -r name version; do
  # A Windows checkout may give the lock CRLF line endings: drop the CR, or
  # every version compares unequal and every URL carries it ("Bad path").
  name="${name%$'\r'}"
  version="${version%$'\r'}"
  case "${name}" in ""|\#*) continue ;; esac
  want["${name}"]="${version}"
done < "${lock}"

# Packages renamed since 2026-12-02: <current name> -> <name in the lock>.
declare -A renamed=(
  ["${prefix}sqlite"]="${prefix}sqlite3"
)

url_of() { local n="$1" v="$2"; printf '%s/%s-%s-any.pkg.tar.zst' "${repo}" "${n//+/%2B}" "${v}"; }

urls=()
remove=()
unlocked=()
while read -r name version; do
  name="${name%$'\r'}"
  version="${version%$'\r'}"
  [ -n "${name}" ] || continue
  if [ -n "${renamed[${name}]:-}" ]; then
    target="${renamed[${name}]}"
    remove+=("${name}")
    urls+=("$(url_of "${target}" "${want[${target}]}")")
    continue
  fi
  if [ -z "${want[${name}]:-}" ]; then
    unlocked+=("${name} ${version}")
    continue
  fi
  if [ "${version}" != "${want[${name}]}" ]; then
    urls+=("$(url_of "${name}" "${want[${name}]}")")
  fi
done < <(pacman -Q | awk -v p="${prefix}" 'index($1, p) == 1 { print $1, $2 }')

if [ "${#unlocked[@]}" -gt 0 ]; then
  echo "msys2-pin-clang64-toolchain: installed packages missing from ${lock}:" >&2
  printf '  %s\n' "${unlocked[@]}" >&2
  exit 1
fi

if [ "${#remove[@]}" -gt 0 ]; then
  pacman -Rdd --noconfirm "${remove[@]}"
fi
if [ "${#urls[@]}" -gt 0 ]; then
  pacman -U --noconfirm "${urls[@]}"
fi

# Fail closed: a consistent database and the pinned compiler, nothing else.
pacman -Dk
got="$(clang --version | head -n 1)"
echo "msys2-pin-clang64-toolchain: ${got}"
case "${got}" in
  *" 22.1.8"*) ;;
  *) echo "msys2-pin-clang64-toolchain: expected clang 22.1.8" >&2; exit 1 ;;
esac
