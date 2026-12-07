#!/usr/bin/env bash
# Collect everything scripts/ci/release-plan.py decides from, into one folder.
#
#   scripts/ci/release-plan-inputs.sh OUT_DIR
#
# Writes:
#   tags.txt              every v* git tag (the checkout must have fetch-depth 0)
#   npm-versions.json     JSON list of versions npm holds for the package
#   pypi-versions.json    JSON list of versions PyPI holds (PEP 440 spelling)
#   releases.json         JSON list of {"tag", "draft"} for every GitHub release
#   other-active-runs     number of OTHER Release runs not yet completed
#   changed-files-arg     schedule only: path of the changed-files list, or an
#                         empty line when no diff base is reachable (= build)
#
# Environment: GH_TOKEN, GITHUB_REPOSITORY, EVENT, RUN_ID.
#
# Any source that cannot be read fails the job. A release-candidate number is
# derived from these lists, and guessing past a missing one could hand out a
# number a registry already holds (registry versions are immutable).
set -euo pipefail

OUT="${1:?usage: release-plan-inputs.sh OUT_DIR}"
: "${GITHUB_REPOSITORY:?}" "${EVENT:?}" "${RUN_ID:?}"
PACKAGE=codebase-memory-mcp
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
mkdir -p "$OUT"

git -C "$ROOT" tag -l 'v*' > "$OUT/tags.txt"
echo "tags: $(wc -l < "$OUT/tags.txt")"

# `npm view ... versions --json` prints a bare string when exactly one version
# exists; normalize to a list so the plan never has to guess the shape.
npm view "$PACKAGE" versions --json > "$OUT/npm-raw.json"
python3 - "$OUT/npm-raw.json" "$OUT/npm-versions.json" <<'PY'
import json, sys
value = json.load(open(sys.argv[1]))
value = [value] if isinstance(value, str) else value
if not isinstance(value, list):
    sys.exit(f"unexpected npm versions answer: {value!r}")
json.dump(value, open(sys.argv[2], "w"))
print(f"npm versions: {len(value)}")
PY

curl -fsSL "https://pypi.org/pypi/$PACKAGE/json" -o "$OUT/pypi-raw.json"
python3 - "$OUT/pypi-raw.json" "$OUT/pypi-versions.json" <<'PY'
import json, sys
releases = json.load(open(sys.argv[1]))["releases"]
json.dump(sorted(releases), open(sys.argv[2], "w"))
print(f"PyPI versions: {len(releases)}")
PY

gh api "repos/$GITHUB_REPOSITORY/releases" --paginate \
    --jq '.[] | {tag: .tag_name, draft: .draft}' > "$OUT/releases.jsonl"
python3 - "$OUT/releases.jsonl" "$OUT/releases.json" <<'PY'
import json, sys
rows = [json.loads(line) for line in open(sys.argv[1]) if line.strip()]
json.dump(rows, open(sys.argv[2], "w"))
print(f"GitHub releases: {len(rows)}")
PY

# Release runs never overlap: they push tags and share the VirusTotal quota.
gh api "repos/$GITHUB_REPOSITORY/actions/workflows/release.yml/runs?per_page=100" \
    --jq "[.workflow_runs[] | select(.status != \"completed\" and .id != $RUN_ID)] | length" \
    > "$OUT/other-active-runs"
echo "other active Release runs: $(cat "$OUT/other-active-runs")"

if [ "$EVENT" = schedule ]; then
    base="$(python3 "$ROOT/scripts/ci/release-plan.py" diff-base --published-releases-file "$OUT/releases.json")"
    # --no-renames: a shipped file moved into docs/ must count as a change on
    # both ends, not only as its (unshipped) destination.
    if [ -n "$base" ] && git -C "$ROOT" diff --no-renames --name-only "$base" HEAD > "$OUT/changed.txt"; then
        echo "changed since $base: $(wc -l < "$OUT/changed.txt") file(s)"
        echo "$OUT/changed.txt" > "$OUT/changed-files-arg"
    else
        echo "no reachable diff base (${base:-none}); the plan treats the diff as unknown and builds"
        echo "" > "$OUT/changed-files-arg"
    fi
fi
