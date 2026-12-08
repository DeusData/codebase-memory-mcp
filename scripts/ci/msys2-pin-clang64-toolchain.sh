#!/usr/bin/env bash
# Pin the MSYS2 CLANG64 (Windows x86_64) toolchain to the exact package set
# that every Windows x86_64 job used through 2026-12-02.
#
# Why: between 2026-12-02 and 2026-12-04 MSYS2 moved CLANG64 from LLVM 22.1.8
# to 23.1.5 and the mingw-w64 runtime from r426 to r598. Since then, Windows
# x86_64 test legs intermittently crash with an access violation (0xC0000005)
# at the first test of a suite (extraction_imports, rust_lsp, c_lsp_b,
# java_lsp), which never happened on the earlier set. The release binary is
# built with the same toolchain, so it is pinned here too until the cause is
# understood. Installed with `pacman -U` from the official repository, which
# verifies each package's signature against the MSYS2 keyring.
#
# Other MSYSTEMs (CLANGARM64) are left alone: they show no such crash.
set -euo pipefail

if [ "${MSYSTEM:-}" != "CLANG64" ]; then
  echo "msys2-pin-clang64-toolchain: MSYSTEM=${MSYSTEM:-unset}, nothing to pin"
  exit 0
fi

repo="https://repo.msys2.org/mingw/clang64"
pkgs=(
  mingw-w64-clang-x86_64-clang-22.1.8-3
  mingw-w64-clang-x86_64-clang-libs-22.1.8-3
  mingw-w64-clang-x86_64-compiler-rt-22.1.8-3
  mingw-w64-clang-x86_64-lld-22.1.8-3
  mingw-w64-clang-x86_64-llvm-libs-22.1.8-3
  mingw-w64-clang-x86_64-llvm-tools-22.1.8-3
  mingw-w64-clang-x86_64-libc++-22.1.8-1
  mingw-w64-clang-x86_64-libunwind-22.1.8-1
  mingw-w64-clang-x86_64-crt-14.0.0.r426.g4564ee4b5-1
  mingw-w64-clang-x86_64-headers-14.0.0.r426.g4564ee4b5-1
  mingw-w64-clang-x86_64-libwinpthread-14.0.0.r426.g4564ee4b5-1
  mingw-w64-clang-x86_64-winpthreads-14.0.0.r426.g4564ee4b5-1
)

urls=()
for p in "${pkgs[@]}"; do
  urls+=("${repo}/${p//+/%2B}-any.pkg.tar.zst")
done

pacman -U --noconfirm "${urls[@]}"

# Fail closed: the build must not silently fall back to another compiler.
got="$(clang --version | head -n 1)"
echo "msys2-pin-clang64-toolchain: ${got}"
case "${got}" in
  *" 22.1.8"*) ;;
  *) echo "msys2-pin-clang64-toolchain: expected clang 22.1.8" >&2; exit 1 ;;
esac
