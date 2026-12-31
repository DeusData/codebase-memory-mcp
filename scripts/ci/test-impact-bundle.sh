#!/usr/bin/env bash
# test-impact-bundle.sh — fetch the team artifact bundle of one main commit.
#
# The bundle (codebase-memory-mcp test-impact publish; src/mcp/test_impact_artifact.h)
# is published by .github/workflows/test-impact-artifact.yml as the Actions
# artifact `test-impact-<sha>`. A selection may pass --artifact-verified ONLY
# for a bundle this script fetched: it accepts nothing but a SUCCESSFUL run of
# that workflow, in THIS repository, on the main branch, whose head is exactly
# the requested commit — the provenance the receipt itself can never assert.
#
# Usage: scripts/ci/test-impact-bundle.sh --fetch SHA DIR
#          Download the bundle of SHA into DIR (created). Needs GH_TOKEN with
#          actions:read; $GH overrides the gh command, $GITHUB_REPOSITORY the
#          repository (OWNER/NAME).
#        scripts/ci/test-impact-bundle.sh --fetch-engine SHA DIR
#          Download the main-built selection engine binary for SHA into DIR and
#          verify its commit and SHA-256 against the producer's engine.json.
# Exit: 0 = fetched and verified · 3 = no admissible artifact for SHA ·
#       1 = the tooling broke · 2 = usage error.
set -euo pipefail

GH="${GH:-gh}"
REPO="${GITHUB_REPOSITORY:-DeusData/codebase-memory-mcp}"
WORKFLOW="test-impact-artifact.yml"

usage() { sed -n '2,23p' "$0" | sed 's/^# \{0,1\}//'; }

if [ "${1:-}" = "-h" ] || [ "${1:-}" = "--help" ]; then
    usage
    exit 0
fi

[ $# -eq 3 ] || { usage >&2; exit 2; }
MODE="$1"
case "$MODE" in
    --fetch | --fetch-engine) ;;
    *) usage >&2; exit 2 ;;
esac
SHA="$2"
DIR="$3"
case "$SHA" in
    *[!0-9a-f]* | "") echo "test-impact-bundle: not a lowercase commit id: $SHA" >&2; exit 2 ;;
esac
[ ${#SHA} -eq 40 ] || [ ${#SHA} -eq 64 ] || { echo "test-impact-bundle: bad id length" >&2; exit 2; }

# The newest successful main-branch run of the producer for exactly this head.
run=$("$GH" api -X GET "repos/$REPO/actions/workflows/$WORKFLOW/runs" \
        -f branch=main -f status=success -f head_sha="$SHA" -f per_page=20 \
        --jq '[.workflow_runs[]
               | select(.head_sha == "'"$SHA"'" and .head_branch == "main"
                        and .repository.full_name == "'"$REPO"'"
                        and .head_repository.full_name == "'"$REPO"'"
                        and (.event == "push" or .event == "schedule"
                             or .event == "workflow_dispatch"))]
              | sort_by(.run_started_at) | last | .id // empty') || exit 1
if [ -z "$run" ]; then
    echo "test-impact-bundle: no successful producer run for $SHA" >&2
    exit 3
fi
mkdir -p "$DIR"
if [ "$MODE" = "--fetch-engine" ]; then
    if ! "$GH" run download "$run" --repo "$REPO" --name "test-impact-engine-$SHA" --dir "$DIR"; then
        echo "test-impact-bundle: run $run has no artifact test-impact-engine-$SHA" >&2
        exit 3
    fi
    if ! python3 -I - "$DIR/engine.json" "$DIR/codebase-memory-mcp" "$SHA" <<'PY'
import hashlib, json, os, sys
meta_path, bin_path, want_sha = sys.argv[1], sys.argv[2], sys.argv[3]
if not os.path.isfile(meta_path) or not os.path.isfile(bin_path):
    sys.exit(1)
meta = json.load(open(meta_path, encoding="utf-8"))
if meta.get("commit") != want_sha:
    sys.exit(1)
want_digest = meta.get("sha256", "")
if not isinstance(want_digest, str) or len(want_digest) != 64:
    sys.exit(1)
h = hashlib.sha256()
with open(bin_path, "rb") as f:
    for chunk in iter(lambda: f.read(1 << 20), b""):
        h.update(chunk)
sys.exit(0 if h.hexdigest() == want_digest else 1)
PY
    then
        rm -f "$DIR/codebase-memory-mcp"
        echo "test-impact-bundle: engine metadata or SHA-256 verification failed for $SHA" >&2
        exit 3
    fi
    chmod +x "$DIR/codebase-memory-mcp"
    echo "test-impact-bundle: run $run, verified engine of $SHA in $DIR"
    exit 0
fi
if ! "$GH" run download "$run" --repo "$REPO" --name "test-impact-$SHA" --dir "$DIR"; then
    echo "test-impact-bundle: run $run has no artifact test-impact-$SHA" >&2
    exit 3
fi
# The receipt must name the commit the run was for; the engine checks the rest.
if ! python3 -I - "$DIR/receipt.json" "$SHA" <<'PY'
import json, sys
receipt = json.load(open(sys.argv[1]))
sys.exit(0 if receipt.get("commit") == sys.argv[2] else 1)
PY
then
    echo "test-impact-bundle: the receipt does not name $SHA" >&2
    exit 3
fi
echo "test-impact-bundle: run $run, bundle of $SHA in $DIR"
