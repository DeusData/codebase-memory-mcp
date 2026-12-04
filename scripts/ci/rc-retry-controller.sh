#!/usr/bin/env bash
# One pass of the release-candidate retry controller (.github/workflows/rc-retry.yml).
#
#   scripts/ci/rc-retry-controller.sh WORK_DIR
#
# For every SCHEDULED Release run of the last seven days whose latest attempt
# failed, scripts/ci/rc-retry-decide.py decides:
#   rerun  -> `gh run rerun --failed`, recorded on the tracking issue;
#   stop   -> recorded once; when no Release run is active, the reconcile step
#             (scripts/ci/rc-reconcile-apply.sh) settles what the run left.
# Each record carries a hidden marker <!-- rc-run:ID:ATTEMPT -->, so repeated
# passes never act or post twice for the same attempt.
#
# Why a scheduled pass and not a workflow_run trigger: a rerun started with the
# workflow token most likely fires no workflow_run event when it completes
# (events caused by that token do not start workflows), so attempts two and
# three would never be judged; and workflow_run matches workflows by NAME.
#
# Environment: GH_TOKEN, GITHUB_REPOSITORY.
set -euo pipefail

WORK="${1:?usage: rc-retry-controller.sh WORK_DIR}"
: "${GITHUB_REPOSITORY:?}"
REPO="$GITHUB_REPOSITORY"
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
TITLE="Release candidate runs"
mkdir -p "$WORK"

tracking_issue() {
    local number
    # The REST list, not search: a just-created issue can be missing from the
    # search index, and a miss here would open a duplicate on every pass.
    number="$(gh api "repos/$REPO/issues?state=open&creator=github-actions%5Bbot%5D&per_page=100" --paginate \
        --jq "[.[] | select(.title == \"$TITLE\" and (.pull_request | not))][0].number // empty" | head -n 1)"
    if [ -z "$number" ]; then
        number="$(gh issue create --repo "$REPO" --title "$TITLE" --body \
"Automated log of the scheduled release-candidate runs: retries, passes on retry, and what was settled after a red run. Written by \`.github/workflows/rc-retry.yml\`; see \`scripts/ci/rc-retry-decide.py\` for the retry policy." \
            | sed -n 's#.*/issues/\([0-9][0-9]*\)$#\1#p')"
    fi
    [[ "$number" =~ ^[0-9]+$ ]] || { echo "rc-retry-controller: no tracking issue" >&2; exit 1; }
    echo "$number"
}

already_recorded() {
    local issue="$1" marker="$2" bodies
    bodies="$(gh api "repos/$REPO/issues/$issue/comments" --paginate --jq '.[].body')"
    [[ "$bodies" == *"$marker"* ]]
}

other_active_runs() {
    gh api "repos/$REPO/actions/workflows/release.yml/runs?per_page=100" \
        --jq '[.workflow_runs[] | select(.status != "completed")] | length'
}

since="$(date -u -d '7 days ago' +%Y-%m-%d)"
gh api "repos/$REPO/actions/workflows/release.yml/runs?event=schedule&status=failure&created=%3E%3D$since&per_page=20" \
    --jq '.workflow_runs[] | .id' > "$WORK/run-ids"
echo "failed scheduled Release runs since $since: $(wc -l < "$WORK/run-ids")"

issue=""
while read -r id; do
    [[ "$id" =~ ^[0-9]+$ ]] || continue
    gh api "repos/$REPO/actions/runs/$id" \
        --jq '{event, head_branch, path, repository: .repository.full_name, run_attempt, conclusion, status}' \
        > "$WORK/$id.run.json"
    attempt="$(jq -r .run_attempt "$WORK/$id.run.json")"
    [ "$(jq -r .status "$WORK/$id.run.json")" = completed ] || continue

    # Jobs of the latest attempt, ten per page (larger pages have answered 502).
    : > "$WORK/$id.jobs.jsonl"
    for ((page = 1; page <= 20; page++)); do
        gh api "repos/$REPO/actions/runs/$id/attempts/$attempt/jobs?per_page=10&page=$page" \
            --jq '.jobs[] | {name, conclusion, steps: [.steps[] | {name, conclusion}]}' > "$WORK/page.jsonl"
        cat "$WORK/page.jsonl" >> "$WORK/$id.jobs.jsonl"
        [ "$(wc -l < "$WORK/page.jsonl")" -lt 10 ] && break
    done
    jq -s . "$WORK/$id.jobs.jsonl" > "$WORK/$id.jobs.json"

    python3 "$ROOT/scripts/ci/rc-retry-decide.py" \
        --run-file "$WORK/$id.run.json" --jobs-file "$WORK/$id.jobs.json" > "$WORK/$id.decision.json"
    decision="$(jq -r .decision "$WORK/$id.decision.json")"
    reason="$(jq -r .reason "$WORK/$id.decision.json")"
    failed="$(jq -r '(.measurement + .infra)[] | "- `\(.job)` in `\(.step)`"' "$WORK/$id.decision.json")"
    marker="<!-- rc-run:$id:$attempt -->"
    url="https://github.com/$REPO/actions/runs/$id"

    [ -n "$issue" ] || issue="$(tracking_issue)"
    if already_recorded "$issue" "$marker"; then
        echo "run $id attempt $attempt: already handled"
        continue
    fi

    if [ "$decision" = rerun ]; then
        gh run rerun "$id" --failed --repo "$REPO"
        gh issue comment "$issue" --repo "$REPO" --body "$marker
**Retrying** [run $id]($url): attempt $attempt failed, starting attempt $((attempt + 1)) ($reason).
$failed

If a later attempt goes green, its release notes say *passed on retry* and name these jobs."
        echo "run $id: rerun requested"
    else
        settled="(not settled now: another Release run is active; the next RC run's reconcile job settles it)"
        if [ "$(other_active_runs)" = 0 ]; then
            bash "$ROOT/scripts/ci/rc-reconcile-apply.sh" --apply "$WORK/reconcile-$id" > "$WORK/reconcile-$id.log"
            settled="$(cat "$WORK/reconcile-$id/summary.md")"
            [ -n "$settled" ] || settled="Nothing left to settle."
        fi
        gh issue comment "$issue" --repo "$REPO" --body "$marker
**Not retried** [run $id]($url), attempt $attempt: $reason.

$settled"
        echo "run $id: stop ($reason)"
    fi
done < "$WORK/run-ids"
