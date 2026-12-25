#!/usr/bin/env bash
# Release-notes paragraph for a run that went green only on a later attempt.
#
#   scripts/ci/retry-note.sh RUN_ID ATTEMPT     (prints GITHUB_OUTPUT lines)
#
# A pass on retry is a measurement, not a fix: the release ships, and its notes
# name every job and step that failed on an earlier attempt, so the flake is
# attributed instead of disappearing behind a green run. Environment: GH_TOKEN,
# GITHUB_REPOSITORY. Prints `note<<DELIM ... DELIM` for $GITHUB_OUTPUT.
set -euo pipefail

RUN_ID="${1:?usage: retry-note.sh RUN_ID ATTEMPT}"
ATTEMPT="${2:?usage: retry-note.sh RUN_ID ATTEMPT}"
: "${GITHUB_REPOSITORY:?}"
if ! [[ "$RUN_ID" =~ ^[0-9]+$ && "$ATTEMPT" =~ ^[0-9]+$ ]]; then
    echo "retry-note: bad arguments" >&2
    exit 2
fi

# Plain assignments and if-statements only: `set -e` does not reach into a
# command substitution's caller context or an && list, and a failed API read
# must stop this step instead of printing a note that names nothing.
failed_lines=""
for ((attempt = 1; attempt < ATTEMPT; attempt++)); do
    # Ten jobs per page: the release run has ~80 jobs with steps, and larger
    # pages of that endpoint have answered HTTP 502.
    for ((page = 1; page <= 30; page++)); do
        page_json="$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$RUN_ID/attempts/$attempt/jobs?per_page=10&page=$page")"
        chunk="$(jq -r --arg attempt "$attempt" '
            def failed: .conclusion == "failure" or .conclusion == "timed_out" or .conclusion == "cancelled";
            .jobs[] | select(failed)
            | "- attempt \($attempt): `\(.name)` in `\([(.steps // [])[] | select(failed) | .name]
                | if length == 0 then "(no failing step)" else join(", ") end)`"' <<< "$page_json")"
        if [ -n "$chunk" ]; then
            failed_lines+="$chunk"$'\n'
        fi
        count="$(jq '.jobs | length' <<< "$page_json")"
        if [ "$count" -lt 10 ]; then
            break
        fi
    done
done

delim="NOTE_${RUN_ID}_${ATTEMPT}_END"
echo "note<<$delim"
echo "> **Passed on retry.** This build went green on attempt $ATTEMPT. Earlier attempts failed in:"
echo ">"
printf '%s' "$failed_lines" | sed 's/^/> /'
echo ">"
echo "> A pass on retry measures a flaky test; it does not fix it. The jobs above stay open until the cause is found."
echo ""
echo "$delim"
