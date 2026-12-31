#!/usr/bin/env bash
# Check the linked executable because static libraries can raise the CPU requirement.
set -euo pipefail

binary="${1:?usage: check-amd64-baseline.sh <path-to-linux-amd64-binary>}"
notes=$(LC_ALL=C readelf -n "$binary")
if grep -Eq 'ISA needed:.*x86-64-v[234]' <<< "$notes"; then
    echo "::error::Portable amd64 binary requires more than x86-64-baseline"
    exit 1
fi

qemu-x86_64 -cpu IvyBridge "$binary" --version
