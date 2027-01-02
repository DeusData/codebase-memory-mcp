#!/usr/bin/env bash
# #2834: a one-shot `cli <tool>` client must not hash its own executable when
# a matching daemon is already running. Like #2683 for hook clients, it adopts
# the active cohort's build and lets the daemon prove its image (HELLO_UNPROVEN).
# Asserted on the work count the CLI reports (bytes of executable image it
# hashed), never on wall time. The daemon-side seam then drives the other
# answers: an image the daemon cannot examine must trigger the self-hash
# fallback and succeed, a rejected image must fail closed without bypassing
# mismatch, and a cold start with no daemon must self-hash and spawn normally.
# Requires a TEST_SEAMS=1 binary (scripts/test.sh step 5 builds one):
# CBM_TEST_CLI_IMAGE_WORK_FILE receives the count and
# CBM_TEST_DAEMON_UNPROVEN_PEER_IMAGE selects the daemon's answer.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BINARY="${CBM_TEST_BINARY:-${ROOT}/build/c/codebase-memory-mcp}"
if [[ ! -x "${BINARY}" && -x "${BINARY}.exe" ]]; then
  BINARY="${BINARY}.exe"
fi
if [[ ! -x "${BINARY}" ]]; then
  echo "missing binary: ${BINARY}" >&2
  exit 2
fi
# PRECONDITION, not a skip: without the seam no count is ever written.
if ! LC_ALL=C grep -a -q -F 'CBM_TEST_CLI_IMAGE_WORK_FILE' "${BINARY}" ||
  ! LC_ALL=C grep -a -q -F 'CBM_TEST_DAEMON_UNPROVEN_PEER_IMAGE' "${BINARY}"; then
  echo "binary lacks the CLI image-work seam: ${BINARY}" >&2
  echo "  rebuild it with:  make -f Makefile.cbm cbm TEST_SEAMS=1" >&2
  exit 2
fi

# shellcheck source=../scripts/test-runtime.sh
source "${ROOT}/scripts/test-runtime.sh"
cbm_test_runtime_init
tmpdir="${CBM_TEST_RUNTIME_ROOT}"
case_cache=""
start_daemon() {
  if [[ -n "${case_cache}" ]]; then
    CBM_CACHE_DIR="${case_cache}" "${BINARY}" daemon stop >/dev/null 2>&1 || true
  fi
  case_cache="${tmpdir}/cache-${1:-none}"
  if ! CBM_CACHE_DIR="${case_cache}" CBM_TEST_DAEMON_UNPROVEN_PEER_IMAGE="$1" \
    "${BINARY}" daemon start >"${tmpdir}/daemon-start.log" 2>&1; then
    echo "daemon start failed on this host (seam: ${1:-none})" >&2
    cat "${tmpdir}/daemon-start.log" >&2
    exit 2
  fi
}

work="${tmpdir}/cli-image-work"
report=""
last_rc=0
run_cli_probe() {
  local cache="$1"
  rm -f "${work}"
  set +e
  CBM_CACHE_DIR="${cache}" CBM_TEST_CLI_IMAGE_WORK_FILE="${work}" \
    "${BINARY}" cli --json list_projects \
    >"${tmpdir}/cli.out" 2>"${tmpdir}/cli.err"
  last_rc=$?
  set -e
  report="$(cat "${work}" 2>/dev/null || true)"
}

cleanup() {
  if [[ -n "${case_cache}" ]]; then
    CBM_CACHE_DIR="${case_cache}" "${BINARY}" daemon stop >/dev/null 2>&1 || true
  fi
  cbm_test_runtime_cleanup "${BINARY}"
}
trap cleanup EXIT

# 1. Warm daemon proves the CLI image: admitted, and the CLI hashed nothing.
start_daemon ""
run_cli_probe "${case_cache}"
if [[ ${last_rc} -ne 0 || "${report}" != "bytes=0 admitted=1" ]]; then
  echo "an admitted CLI must succeed and hash no executable image (#2834); rc=${last_rc} report=${report:-<none>}" >&2
  cat "${tmpdir}/cli.err" >&2
  exit 1
fi

# 2. Daemon cannot examine the image: PROOF_REQUIRED, so the CLI self-hashes
#    and is admitted on a plain HELLO.
start_daemon unverifiable
run_cli_probe "${case_cache}"
if [[ ${last_rc} -ne 0 || "${report}" == "bytes=0 admitted=1" || "${report}" != *" admitted=1" ]]; then
  echo "the PROOF_REQUIRED fallback must self-hash and succeed; rc=${last_rc} report=${report:-<none>}" >&2
  cat "${tmpdir}/cli.err" >&2
  exit 1
fi

# 3. Daemon proves the image differs: fail closed without bypassing mismatch.
start_daemon mismatch
run_cli_probe "${case_cache}"
if [[ ${last_rc} -eq 0 || "${report}" != "bytes=0 admitted=0" ]]; then
  echo "a mismatched CLI must fail closed without self-hashing or bypassing; rc=${last_rc} report=${report:-<none>}" >&2
  cat "${tmpdir}/cli.out" "${tmpdir}/cli.err" >&2
  exit 1
fi

# 4. Cold start with no running daemon: cohort join returns ABSENT, so the CLI
#    self-hashes, claims the cohort, and spawns a temporary daemon cleanly.
CBM_CACHE_DIR="${case_cache}" "${BINARY}" daemon stop >/dev/null 2>&1 || true
case_cache=""
cold_cache="${tmpdir}/cache-cold"
run_cli_probe "${cold_cache}"
if [[ ${last_rc} -ne 0 || "${report}" == "bytes=0 admitted=1" || "${report}" != *" admitted=1" ]]; then
  echo "a cold-start CLI must fall back to self-hashing and succeed; rc=${last_rc} report=${report:-<none>}" >&2
  cat "${tmpdir}/cli.err" >&2
  exit 1
fi

echo "ok: a proven CLI hashes nothing, an unprovable or cold one falls back, a mismatched one fails closed"
