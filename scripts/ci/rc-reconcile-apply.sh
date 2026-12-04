#!/usr/bin/env bash
# Carry out scripts/ci/rc-reconcile.py's decisions for release candidates.
#
#   scripts/ci/rc-reconcile-apply.sh --apply   OUT_DIR
#   scripts/ci/rc-reconcile-apply.sh --dry-run OUT_DIR [--inputs-from DIR]
#
# Collects the GitHub releases, the RC tags on origin, and the npm and PyPI
# version lists into OUT_DIR, asks rc-reconcile.py what to do, and does it:
#
#   finish       un-draft the release, then push pkg/go/<tag> at the same commit
#                (Go resolves the nested wrapper module from pkg/go/v* tags, and
#                such a tag must only ever point at a public release)
#   discard      delete the draft release and its tag
#   discard-tag  delete a tag that has neither a release nor a registry version
#   attention    nothing to do here; reported for a human
#
# Every destructive action re-reads the release first and refuses unless it is
# STILL a draft (or, for a bare tag, still absent): the decision was made from
# a snapshot, and a published release must never be deleted.
#
# --dry-run prints each command instead of running it; with --inputs-from it
# reads pre-collected inputs and needs neither network nor gh, which is how
# tests/test_rc_reconcile_contract.sh pins the decision-to-command mapping.
# OUT_DIR/summary.md receives one line per action, for the tracking issue.
set -euo pipefail

mode="${1:?usage: rc-reconcile-apply.sh --apply|--dry-run OUT_DIR [--inputs-from DIR]}"
OUT="${2:?usage: rc-reconcile-apply.sh --apply|--dry-run OUT_DIR [--inputs-from DIR]}"
INPUTS_FROM=""
if [ "${3:-}" = --inputs-from ]; then
    INPUTS_FROM="${4:?--inputs-from needs a directory}"
fi
case "$mode" in
--apply | --dry-run) ;;
*) echo "rc-reconcile-apply: unknown mode '$mode'" >&2; exit 2 ;;
esac
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
PACKAGE=codebase-memory-mcp
mkdir -p "$OUT"

if [ -n "$INPUTS_FROM" ]; then
    for f in releases.json tags.txt npm-versions.json pypi-versions.json; do
        cp "$INPUTS_FROM/$f" "$OUT/$f"
    done
else
    : "${GITHUB_REPOSITORY:?}"
    gh api "repos/$GITHUB_REPOSITORY/releases" --paginate \
        --jq '.[] | {tag: .tag_name, draft: .draft}' > "$OUT/releases.jsonl"
    python3 -c 'import json,sys; json.dump([json.loads(l) for l in open(sys.argv[1]) if l.strip()], open(sys.argv[2],"w"))' \
        "$OUT/releases.jsonl" "$OUT/releases.json"
    git -C "$ROOT" ls-remote --tags origin 'refs/tags/v*' \
        | awk '$2 !~ /\^\{\}$/ { sub("refs/tags/", "", $2); print $2 }' > "$OUT/tags.txt"
    npm view "$PACKAGE" versions --json \
        | python3 -c 'import json,sys; v=json.load(sys.stdin); json.dump([v] if isinstance(v,str) else v, sys.stdout)' \
        > "$OUT/npm-versions.json"
    curl -fsSL "https://pypi.org/pypi/$PACKAGE/json" \
        | python3 -c 'import json,sys; json.dump(sorted(json.load(sys.stdin)["releases"]), sys.stdout)' \
        > "$OUT/pypi-versions.json"
fi

python3 "$ROOT/scripts/ci/rc-reconcile.py" \
    --releases-file "$OUT/releases.json" --tags-file "$OUT/tags.txt" \
    --npm-versions-file "$OUT/npm-versions.json" --pypi-versions-file "$OUT/pypi-versions.json" \
    > "$OUT/decisions.jsonl"

run() {
    if [ "$mode" = --dry-run ]; then
        echo "DRY-RUN: $*"
    else
        "$@"
    fi
}

still_draft() {
    if [ "$mode" = --dry-run ]; then
        echo "DRY-RUN: check $1 is still a draft"
        return 0
    fi
    [ "$(gh release view "$1" --json isDraft --jq .isDraft 2>/dev/null)" = true ]
}

: > "$OUT/summary.md"
# One decision per line: version, action, reason (tab-separated by the helper).
python3 -c 'import json,sys; [print(d["version"], d["action"], d["reason"], sep="\t") for d in map(json.loads, open(sys.argv[1]))]' \
    "$OUT/decisions.jsonl" > "$OUT/decisions.tsv"
while IFS=$'\t' read -r version action reason; do
    # rc-reconcile.py only ever names vX.Y.Z-rc.N; refuse anything else here too.
    if ! [[ "$version" =~ ^v[0-9]+\.[0-9]+\.[0-9]+-rc\.[1-9][0-9]*$ ]]; then
        echo "rc-reconcile-apply: refusing non-RC version '$version'" >&2
        exit 1
    fi
    case "$action" in
    finish)
        if still_draft "$version"; then
            run gh release edit "$version" --draft=false
            if [ "$mode" = --dry-run ]; then
                run git push origin "<commit of $version>:refs/tags/pkg/go/$version"
            else
                commit="$(git -C "$ROOT" ls-remote origin "refs/tags/$version" | cut -f1)"
                [[ "$commit" =~ ^[0-9a-f]{40}$ ]] || { echo "rc-reconcile-apply: no commit for $version" >&2; exit 1; }
                run git -C "$ROOT" push origin "$commit:refs/tags/pkg/go/$version"
            fi
            echo "- \`$version\`: made public ($reason)" >> "$OUT/summary.md"
        else
            echo "- \`$version\`: no longer a draft; left alone" >> "$OUT/summary.md"
        fi
        ;;
    discard)
        if still_draft "$version"; then
            run gh release delete "$version" --yes --cleanup-tag
            echo "- \`$version\`: draft and tag deleted ($reason)" >> "$OUT/summary.md"
        else
            echo "- \`$version\`: no longer a draft; left alone" >> "$OUT/summary.md"
        fi
        ;;
    discard-tag)
        if [ "$mode" = --dry-run ] || ! gh release view "$version" > /dev/null 2>&1; then
            run git -C "$ROOT" push origin --delete "refs/tags/$version"
            echo "- \`$version\`: orphan tag deleted ($reason)" >> "$OUT/summary.md"
        else
            echo "- \`$version\`: a release appeared; tag left alone" >> "$OUT/summary.md"
        fi
        ;;
    attention)
        echo "- \`$version\`: NEEDS A HUMAN: $reason" >> "$OUT/summary.md"
        ;;
    *)
        echo "rc-reconcile-apply: unknown action '$action' for $version" >&2
        exit 1
        ;;
    esac
done < "$OUT/decisions.tsv"

if [ -s "$OUT/summary.md" ]; then
    cat "$OUT/summary.md"
else
    echo "rc-reconcile-apply: nothing to settle"
fi
