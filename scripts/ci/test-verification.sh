#!/usr/bin/env bash
# Run the verification producer and replay-only checker with the watchdog build settings.
set -euo pipefail

case "${1:-}" in
    --help|-h)
        echo "Usage: scripts/ci/test-verification.sh"
        echo "Builds both native binaries and runs the offline verification fixtures."
        echo "Then compares verdicts with the C, Go, Rust, Node and Python toolchains."
        exit 0 ;;
esac
if (( $# )); then
    echo "Unexpected arguments. Please consult --help." >&2
    exit 2
fi
cd "$(dirname "$0")/../.."
source scripts/env.sh
exec "$MAKE" -j"$NPROC" -f Makefile.cbm TEST_SEAMS=1 test-verify-replay test-verify-fuzz
