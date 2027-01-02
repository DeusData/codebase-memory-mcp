#!/usr/bin/env bash
# Contract: the VT gate is an exact-set, content-bound, minimum-engine gate.
# Empty, partial, duplicate, unexpected or malformed action output fails before
# a release can be described as scanned.
#
# Detection policy: EXACTLY ONE Microsoft machine-learning (`!ml`) verdict is
# tolerated and disclosed. Two or more engines, any non-`!ml` label, any
# non-Microsoft engine, any suspicious verdict and every infrastructure error
# still block.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
GATE="$ROOT/scripts/ci/check-virustotal.sh"
FIX="$(mktemp -d "${TMPDIR:-/tmp}/vt-gate-contract.XXXXXX")"
trap 'rm -rf "$FIX"' EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }
hash_file() {
  sha256sum "$1" 2>/dev/null | awk '{print $1}' || shasum -a 256 "$1" | awk '{print $1}'
}

# Public policy surfaces must not promise a stricter/different gate than the
# one actually enforced here. Native ClamAV/Defender jobs remain separate and
# may still use an any-detection-fails rule.
for surface in "$ROOT/README.md" "$ROOT/SECURITY.md" "$ROOT/docs/index.html"; do
  if grep -Eqi '(zero malicious( and| or) zero suspicious (required|verdicts required)|zero malicious or suspicious verdicts (are )?required|no exception path in this release gate)' "$surface"; then
    fail "stale zero-tolerance VirusTotal promise contradicts the Microsoft !ml policy: $surface"
  fi
done
grep -Fq 'Microsoft `!ml` tolerance' "$ROOT/README.md" || \
  fail "README must link the exact documented Microsoft !ml tolerance"
grep -Fq 'Policy identifier: `cbm-vt-candidate-selection-v2`' "$ROOT/SECURITY.md" || \
  fail "SECURITY.md must name the versioned candidate-selection policy"
grep -Fq 'built in two conventional forms' "$ROOT/SECURITY.md" && \
  fail "SECURITY.md still describes the two-candidate policy"
grep -Fq 'built in three conventional forms' "$ROOT/SECURITY.md" && \
  fail "SECURITY.md still describes one three-form set for every platform"
grep -Fq 'There is no unstripped Windows' "$ROOT/SECURITY.md" || \
  fail "SECURITY.md must state the per-platform form sets the release scripts enforce"
grep -Fq '**isolated**' "$ROOT/SECURITY.md" || \
  fail "SECURITY.md must define the isolated class the gate enforces"

# Every marker publish-vt-evidence.sh validates must be one the gate actually
# writes. These drifted silently: the results format went to v2 while the
# publisher still demanded v1, and nothing caught it because the publisher had
# no caller for a while. Restoring the caller failed a real release at the very
# last step, after the full test matrix, both builds, smoke and soak had passed.
python3 - "$ROOT" <<'MARKERS' || fail "evidence markers disagree between writer and publisher"
import pathlib, re, sys
root = pathlib.Path(sys.argv[1])
publisher = (root / "scripts/ci/publish-vt-evidence.sh").read_text(encoding="utf-8")
writers = "\n".join(
    (root / name).read_text(encoding="utf-8")
    for name in ("scripts/ci/check-virustotal.sh", "scripts/ci/append-vt-notes.sh")
)
expected = re.findall(r"^publish_copy\s+\S+\s+(\S+)", publisher, re.M)
if not expected:
    print("no publish_copy markers found - has the publisher been restructured?", file=sys.stderr)
    raise SystemExit(1)
missing = [m for m in expected if m not in writers]
if missing:
    for m in missing:
        print(f"publisher expects marker never written by the gate: {m}", file=sys.stderr)
    raise SystemExit(1)
print(f"OK: all {len(expected)} published evidence markers match what the gate writes")
MARKERS

# Tripwire for the REVERTED endpoint-verification mechanism specifically. The
# current `!ml` tolerance is a policy branch inside this gate, not a callout to
# an external verification service, and must never become one.
for needle in defender-endpoint-verification av-endpoint-verify; do
  if grep -q "$needle" "$GATE"; then
    fail "gate references reverted endpoint-verification machinery '$needle'"
  fi
done

# Source-contract patterns intentionally retain shell variables literally.
# shellcheck disable=SC2016
grep -Fq 'python3 - "$BASH"' "$GATE" ||
  fail "gate must pass its current Bash explicitly to native Windows Python"
# shellcheck disable=SC2016
grep -Fq 'exec curl "$@"' "$GATE" ||
  fail "gate must resolve curl through its current Bash without interpolating argv"

mkdir -p "$FIX/bin" "$FIX/work/binaries/objects" "$FIX/responses"
printf 'release-bytes\n' > "$FIX/work/binaries/objects/probe"
printf 'second-object\n' > "$FIX/work/binaries/objects/probe2"
PROBE_SHA="$(hash_file "$FIX/work/binaries/objects/probe")"
PROBE2_SHA="$(hash_file "$FIX/work/binaries/objects/probe2")"
ARCHIVE_SHA='aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
ARCHIVE2_SHA='bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb'
PROBE_SIZE="$(wc -c < "$FIX/work/binaries/objects/probe" | tr -d ' ')"
PROBE2_SIZE="$(wc -c < "$FIX/work/binaries/objects/probe2" | tr -d ' ')"

write_manifest() { # one|two
  local count=1 associations=2 archives=1
  if [ "$1" = "two" ]; then count=2; associations=3; archives=2; fi
  {
    echo '# cbm-release-scan-set-v2'
    echo "# scan_objects=$count"
    echo "# associations=$associations"
    printf 'scan_path\tsha256\tsize\tassociation_count\tassociation_kinds\n'
    printf 'objects/probe\t%s\t%s\t2\tbinary,runtime\n' "$PROBE_SHA" "$PROBE_SIZE"
    if [ "$1" = "two" ]; then
      printf 'objects/probe2\t%s\t%s\t1\truntime\n' "$PROBE2_SHA" "$PROBE2_SIZE"
    fi
  } > "$FIX/work/binaries/scan-set.tsv"
  {
    echo '# cbm-release-scan-associations-v3'
    echo "# archives=$archives"
    echo "# associations=$associations"
    echo "# scan_objects=$count"
    printf 'association_type\tarchive\tarchive_sha256\tvariant\tkind\tmember\tasset_path\tmime\tscan_path\tobject_sha256\tsize\n'
    printf 'member\tprobe.tar.gz\t%s\tstandard\tbinary\tcodebase-memory-mcp\t\t\tobjects/probe\t%s\t%s\n' "$ARCHIVE_SHA" "$PROBE_SHA" "$PROBE_SIZE"
    printf 'member\tprobe.tar.gz\t%s\tstandard\truntime\tLICENSE\t\t\tobjects/probe\t%s\t%s\n' "$ARCHIVE_SHA" "$PROBE_SHA" "$PROBE_SIZE"
    if [ "$1" = "two" ]; then
      printf 'member\tprobe2.zip\t%s\tstandard\truntime\tREADME.md\t\t\tobjects/probe2\t%s\t%s\n' "$ARCHIVE2_SHA" "$PROBE2_SHA" "$PROBE2_SIZE"
    fi
  } > "$FIX/work/binaries/associations.tsv"
}
write_manifest one

# curl stub: serve canned analysis JSON selected by the ID in the API URL.
cat > "$FIX/bin/curl" <<'EOF'
#!/usr/bin/env bash
url="${@: -1}"
id="${url##*/analyses/}"
response="$STUB_RESPONSES/$id.json"
[ -f "$response" ] || exit 22
cat "$response"
EOF
chmod +x "$FIX/bin/curl"

write_response() { # id malicious suspicious undetected sha size
  cat > "$FIX/responses/$1.json" <<EOF
{"meta":{"file_info":{"sha256":"$5","size":$6}},
 "data":{"id":"$1","type":"analysis","attributes":{"status":"completed",
 "stats":{"malicious":$2,"suspicious":$3,"undetected":$4,"harmless":0,
          "timeout":0,"confirmed-timeout":0,"failure":0,"type-unsupported":0},
 "results":{"Microsoft":{"category":"undetected","result":null,
               "engine_version":"1.26070","engine_update":"20260808"}}}}}
EOF
}
write_response clean-analysis 0 0 60 "$PROBE_SHA" "$PROBE_SIZE"
write_response clean-analysis-2 0 0 60 "$PROBE2_SHA" "$PROBE2_SIZE"
write_response one-malicious 1 0 59 "$PROBE_SHA" "$PROBE_SIZE"
write_response one-suspicious 0 1 59 "$PROBE_SHA" "$PROBE_SIZE"
write_response low-engines 0 0 49 "$PROBE_SHA" "$PROBE_SIZE"
write_response wrong-hash 0 0 60 "$PROBE2_SHA" "$PROBE_SIZE"
write_response wrong-size 0 0 60 "$PROBE_SHA" "$((PROBE_SIZE + 1))"

cat > "$FIX/responses/upload-alias.json" <<EOF
{"meta":{"file_info":{"sha256":"$PROBE_SHA","size":$PROBE_SIZE}},
 "data":{"id":"upload-alias","type":"analysis","attributes":{"status":"completed",
 "stats":{"malicious":0,"suspicious":0,"undetected":60,"harmless":0,
          "timeout":0,"confirmed-timeout":0,"failure":0,"type-unsupported":0},
 "results":{"Microsoft":{"category":"undetected","result":null,
               "engine_version":"1.26070","engine_update":"20260808"}}}}}
EOF

cat > "$FIX/responses/mismatched-response-id.json" <<EOF
{"meta":{"file_info":{"sha256":"$PROBE_SHA","size":$PROBE_SIZE}},
 "data":{"id":"different-analysis","type":"analysis","attributes":{"status":"completed",
 "stats":{"malicious":0,"suspicious":0,"undetected":60,"harmless":0,
          "timeout":0,"confirmed-timeout":0,"failure":0,"type-unsupported":0},
 "results":{"Microsoft":{"category":"undetected","result":null,
               "engine_version":"1.26070","engine_update":"20260808"}}}}}
EOF

cat > "$FIX/responses/named-engine.json" <<EOF
{"meta":{"file_info":{"sha256":"$PROBE_SHA","size":$PROBE_SIZE}},
 "data":{"id":"named-engine","type":"analysis","attributes":{"status":"completed",
 "stats":{"malicious":1,"suspicious":0,"undetected":59,"harmless":0,
          "timeout":0,"confirmed-timeout":0,"failure":0,"type-unsupported":0},
 "results":{
   "Microsoft":{"category":"malicious","result":"Trojan:Script/Wacatac.B!ml",
                "engine_version":"1.26070","engine_update":"20260808"},
   "Kaspersky":{"category":"undetected","result":null,
                "engine_version":"22","engine_update":"20260808"}
 }}}}
EOF

cat > "$FIX/responses/ms-signature.json" <<EOF
{"meta":{"file_info":{"sha256":"$PROBE_SHA","size":$PROBE_SIZE}},
 "data":{"id":"ms-signature","type":"analysis","attributes":{"status":"completed",
 "stats":{"malicious":1,"suspicious":0,"undetected":59,"harmless":0,
          "timeout":0,"confirmed-timeout":0,"failure":0,"type-unsupported":0},
 "results":{
   "Microsoft":{"category":"malicious","result":"Trojan:Win32/Emotet",
                "engine_version":"1.26070","engine_update":"20260808"}
 }}}}
EOF

cat > "$FIX/responses/other-engine.json" <<EOF
{"meta":{"file_info":{"sha256":"$PROBE_SHA","size":$PROBE_SIZE}},
 "data":{"id":"other-engine","type":"analysis","attributes":{"status":"completed",
 "stats":{"malicious":1,"suspicious":0,"undetected":59,"harmless":0,
          "timeout":0,"confirmed-timeout":0,"failure":0,"type-unsupported":0},
 "results":{
   "Microsoft":{"category":"undetected","result":null,
                "engine_version":"1.26070","engine_update":"20260808"},
   "Kaspersky":{"category":"malicious","result":"Trojan.Generic!ml",
                "engine_version":"22","engine_update":"20260808"}
 }}}}
EOF

cat > "$FIX/responses/two-engines.json" <<EOF
{"meta":{"file_info":{"sha256":"$PROBE_SHA","size":$PROBE_SIZE}},
 "data":{"id":"two-engines","type":"analysis","attributes":{"status":"completed",
 "stats":{"malicious":2,"suspicious":0,"undetected":58,"harmless":0,
          "timeout":0,"confirmed-timeout":0,"failure":0,"type-unsupported":0},
 "results":{
   "Microsoft":{"category":"malicious","result":"Trojan:Script/Wacatac.B!ml",
                "engine_version":"1.26070","engine_update":"20260808"},
   "Kaspersky":{"category":"malicious","result":"Trojan.Generic!ml",
                "engine_version":"22","engine_update":"20260808"}
 }}}}
EOF

cat > "$FIX/responses/malformed-stats.json" <<EOF
{"meta":{"file_info":{"sha256":"$PROBE_SHA","size":$PROBE_SIZE}},
 "data":{"id":"malformed-stats","attributes":{"status":"completed",
 "stats":{"malicious":"0","suspicious":0,"undetected":60,"harmless":0}}}}
EOF

cat > "$FIX/responses/missing-analysis-id.json" <<EOF
{"meta":{"file_info":{"sha256":"$PROBE_SHA","size":$PROBE_SIZE}},
 "data":{"type":"analysis","attributes":{"status":"completed",
 "stats":{"malicious":0,"suspicious":0,"undetected":60,"harmless":0,
          "timeout":0,"confirmed-timeout":0,"failure":0,"type-unsupported":0},
 "results":{"Microsoft":{"category":"undetected","result":null,
               "engine_version":"1.26070","engine_update":"20260808"}}}}}
EOF

cat > "$FIX/responses/missing-microsoft.json" <<EOF
{"meta":{"file_info":{"sha256":"$PROBE_SHA","size":$PROBE_SIZE}},
 "data":{"id":"missing-microsoft","type":"analysis","attributes":{"status":"completed",
 "stats":{"malicious":0,"suspicious":0,"undetected":60,"harmless":0,
          "timeout":0,"confirmed-timeout":0,"failure":0,"type-unsupported":0},
 "results":{"Kaspersky":{"category":"undetected","result":null,
               "engine_version":"22","engine_update":"20260808"}}}}}
EOF

cat > "$FIX/responses/microsoft-timeout.json" <<EOF
{"meta":{"file_info":{"sha256":"$PROBE_SHA","size":$PROBE_SIZE}},
 "data":{"id":"microsoft-timeout","type":"analysis","attributes":{"status":"completed",
 "stats":{"malicious":0,"suspicious":0,"undetected":59,"harmless":0,"timeout":1,
          "confirmed-timeout":0,"failure":0,"type-unsupported":0},
 "results":{"Microsoft":{"category":"timeout","result":null,
               "engine_version":"1.26070","engine_update":"20260808"}}}}}
EOF

cat > "$FIX/responses/wrong-response-type.json" <<EOF
{"meta":{"file_info":{"sha256":"$PROBE_SHA","size":$PROBE_SIZE}},
 "data":{"id":"wrong-response-type","type":"file","attributes":{"status":"completed",
 "stats":{"malicious":0,"suspicious":0,"undetected":60,"harmless":0,
          "timeout":0,"confirmed-timeout":0,"failure":0,"type-unsupported":0},
 "results":{"Microsoft":{"category":"undetected","result":null,
               "engine_version":"1.26070","engine_update":"20260808"}}}}}
EOF

cat > "$FIX/responses/missing-malicious-stat.json" <<EOF
{"meta":{"file_info":{"sha256":"$PROBE_SHA","size":$PROBE_SIZE}},
 "data":{"id":"missing-malicious-stat","type":"analysis","attributes":{"status":"completed",
 "stats":{"suspicious":0,"undetected":60,"harmless":0,"timeout":0,
          "confirmed-timeout":0,"failure":0,"type-unsupported":0},
 "results":{"Microsoft":{"category":"undetected","result":null,
               "engine_version":"1.26070","engine_update":"20260808"}}}}}
EOF

cat > "$FIX/responses/detail-aggregate-mismatch.json" <<EOF
{"meta":{"file_info":{"sha256":"$PROBE_SHA","size":$PROBE_SIZE}},
 "data":{"id":"detail-aggregate-mismatch","type":"analysis","attributes":{"status":"completed",
 "stats":{"malicious":0,"suspicious":0,"undetected":60,"harmless":0,
          "timeout":0,"confirmed-timeout":0,"failure":0,"type-unsupported":0},
 "results":{"Microsoft":{"category":"undetected","result":null,
               "engine_version":"1.26070","engine_update":"20260808"},
            "ContradictoryEngine":{"category":"malicious","result":"Example.Test",
               "engine_version":"1","engine_update":"20260808"}}}}}
EOF

cat > "$FIX/responses/malformed-microsoft-evidence.json" <<EOF
{"meta":{"file_info":{"sha256":"$PROBE_SHA","size":$PROBE_SIZE}},
 "data":{"id":"malformed-microsoft-evidence","type":"analysis","attributes":{"status":"completed",
 "stats":{"malicious":0,"suspicious":0,"undetected":60,"harmless":0,"timeout":0,
          "confirmed-timeout":0,"failure":0,"type-unsupported":0},
 "results":{"Microsoft":{"category":"undetected","result":null,
               "engine_version":{},"engine_update":"20260808"}}}}}
EOF

url_for() { printf 'https://www.virustotal.com/gui/file-analysis/%s/detection' "$1"; }

# A safety net, never a verdict: every stubbed analysis is already complete, so
# no case waits on it. At 2 s a slow Windows ARM runner ran out of time between
# starting python and curl, and the gate reported a timeout instead of BLOCKED.
POLL_NET=120

run_gate() { # action-output -> prints rc
  rm -f "$FIX/work/binaries/vt-results.tsv" "$FIX/last.log"
  local rc=0
  (cd "$FIX/work" &&
    PATH="$FIX/bin:$PATH" \
      STUB_RESPONSES="$FIX/responses" \
      VT_API_KEY=stub \
      VT_ANALYSIS="$1" \
      VT_EXPECTED_SCAN_SET=binaries/scan-set.tsv \
      VT_ASSOCIATIONS=binaries/associations.tsv \
      VT_RESULTS_PATH=binaries/vt-results.tsv \
      VT_REQUEST_INTERVAL_SECONDS=0 \
      VT_POLL_TIMEOUT_SECONDS="$POLL_NET" \
      VT_CURL_TIMEOUT_SECONDS=1 \
      MIN_ENGINES=50 \
      bash "$GATE" > "$FIX/last.log" 2>&1) || rc=$?
  echo "$rc"
}

clean_output="binaries/objects/probe=$(url_for clean-analysis)"
[ "$(run_gate "$clean_output")" = "0" ] || fail "clean exact scan must pass: $(cat "$FIX/last.log")"
alias_output="binaries/objects/probe=$(url_for upload-alias)"
[ "$(run_gate "$alias_output")" = "0" ] || \
  fail "a content-bound action-output path alias must pass: $(cat "$FIX/last.log")"
RESULTS="$FIX/work/binaries/vt-results.tsv"
[ -f "$RESULTS" ] || fail "clean gate did not atomically publish its results manifest"
grep -q '^# cbm-virustotal-results-v3$' "$RESULTS" || fail "results marker missing"
grep -q "objects/probe.*$PROBE_SHA.*$PROBE_SIZE.*60" "$RESULTS" || \
  fail "results do not bind path/hash/size/actual engine count"
grep -Fq 'upload-alias' "$RESULTS" || \
  fail "results must retain the action's submitted analysis ID"
grep -q $'undetected\t\tclean\t' "$RESULTS" || \
  fail "clean result must carry an explicit clean policy classification"
# A differing analysis ID is NOT a failure: VirusTotal is content-addressed and
# may answer for already-known bytes with its own canonical analysis. The
# verdict is bound to the object by hash and size (wrong-hash / wrong-size
# below), which is what actually keeps a tuple's stripped and unstripped
# candidates apart — they differ in hash by construction.
[ "$(run_gate "binaries/objects/probe=$(url_for mismatched-response-id)")" = "0" ] || \
  fail "a content-bound response must pass even when VirusTotal returns its own analysis ID: $(cat "$FIX/last.log")"

for id in one-malicious one-suspicious; do
  [ "$(run_gate "binaries/objects/probe=$(url_for "$id")")" != "0" ] || \
    fail "$id must block"
done
# A low decisive-engine count must NOT block. It is VirusTotal fleet
# availability on the day, not a property of our binary: a ~300 MB release
# artifact is skipped or timed out by many engines, so the count moves run to
# run and a floor turns shipping into a lottery. It is reported, not enforced.
[ "$(run_gate "binaries/objects/probe=$(url_for low-engines)")" = "0" ] || \
  fail "a clean verdict must stand regardless of how many engines answered: $(cat "$FIX/last.log")"
grep -q 'NOTE: .*49/49 decisive engines' "$FIX/last.log" || \
  fail "a below-reference engine count must still be reported explicitly"

# A single Microsoft `!ml` verdict is the tolerated case: it passes, but it is
# reported and recorded rather than silently downgraded to "clean".
[ "$(run_gate "binaries/objects/probe=$(url_for named-engine)")" = "0" ] || \
  fail "a single Microsoft !ml detection must be tolerated: $(cat "$FIX/last.log")"
grep -q 'TOLERATED:' "$FIX/last.log" || \
  fail "a tolerated detection must be reported as TOLERATED, never as OK"
grep -q 'Microsoft = Trojan:Script/Wacatac.B!ml' "$FIX/last.log" || \
  fail "gate must report the flagging engine and label"
grep -q $'objects/probe\t.*\t1\t0\t' "$FIX/work/binaries/vt-results.tsv" || \
  fail "tolerated detection was not preserved as workflow evidence"
grep -Fq $'malicious\tTrojan:Script/Wacatac.B!ml\tmicrosoft-ml\t' \
  "$FIX/work/binaries/vt-results.tsv" || \
  fail "tolerated result must retain Microsoft's exact label and policy classification"
if grep -q 'detected by: Kaspersky' "$FIX/last.log"; then
  fail "gate listed a non-flagging engine as a detection"
fi

# Everything adjacent to the tolerated case still blocks.
[ "$(run_gate "binaries/objects/probe=$(url_for ms-signature)")" != "0" ] || \
  fail "a Microsoft signature (non-!ml) detection must block"
grep -Fq $'malicious\tTrojan:Win32/Emotet\thard\t' \
  "$FIX/work/binaries/vt-results.tsv" || \
  fail "blocking result must be recorded as hard with its exact label"
[ "$(run_gate "binaries/objects/probe=$(url_for other-engine)")" != "0" ] || \
  fail "a non-Microsoft detection must block"
[ "$(run_gate "binaries/objects/probe=$(url_for two-engines)")" != "0" ] || \
  fail "two flagging engines must block"

for id in wrong-hash wrong-size malformed-stats missing-analysis-id missing-microsoft microsoft-timeout wrong-response-type missing-malicious-stat detail-aggregate-mismatch malformed-microsoft-evidence; do
  [ "$(run_gate "binaries/objects/probe=$(url_for "$id")")" != "0" ] || \
    fail "$id response must fail closed"
done


# The independently validated association rows, not a mutable summary cell,
# decide whether an object is executable and therefore requires Microsoft.
write_manifest one
sed -i.bak 's/binary,runtime/archive,binary,runtime/' "$FIX/work/binaries/scan-set.tsv"
rm -f "$FIX/work/binaries/scan-set.tsv.bak"
[ "$(run_gate "$clean_output")" != "0" ] || \
  fail "archive container kinds must be rejected from the VirusTotal scan set"
grep -q 'unassociated object in expected set' "$FIX/last.log" || \
  fail "archive-container scan-set rejection is not diagnosable"
write_manifest one
sed -i.bak $'s/^member\t/archive\t/' "$FIX/work/binaries/associations.tsv"
rm -f "$FIX/work/binaries/associations.tsv.bak"
[ "$(run_gate "$clean_output")" != "0" ] || \
  fail "archive containers must be rejected from the VirusTotal association set"
grep -q 'malformed release association' "$FIX/last.log" || \
  fail "archive-container association rejection is not diagnosable"
write_manifest one
sed -i.bak 's/binary,runtime/runtime/' "$FIX/work/binaries/scan-set.tsv"
rm -f "$FIX/work/binaries/scan-set.tsv.bak"
[ "$(run_gate "$clean_output")" != "0" ] || \
  fail "scan-set kinds that contradict association rows must block"
grep -q 'association kinds differ' "$FIX/last.log" || fail "kind mismatch is not diagnosable"
write_manifest one

# Exact TSV schemas reject surplus cells instead of allowing DictReader to
# hide them under its implicit None key.
printf '\textra-cell\n' >> "$FIX/work/binaries/scan-set.tsv"
[ "$(run_gate "$clean_output")" != "0" ] || fail "surplus scan-set cells must block"
write_manifest one

# The action output itself is part of the gate. It must be a bijection with the
# expected set before any per-analysis verdict can matter.
write_manifest two
two_output="binaries/objects/probe=$(url_for clean-analysis),binaries/objects/probe2=$(url_for clean-analysis-2)"
[ "$(run_gate "$two_output")" = "0" ] || fail "two-object exact set must pass: $(cat "$FIX/last.log")"
[ "$(run_gate "binaries/objects/probe=$(url_for clean-analysis)")" != "0" ] || \
  fail "partial action output must block"
[ "$(run_gate "$two_output,binaries/objects/probe=$(url_for one-malicious)")" != "0" ] || \
  fail "duplicate action path must block"
[ "$(run_gate "$two_output,binaries/objects/unexpected=$(url_for one-malicious)")" != "0" ] || \
  fail "unexpected action path must block"
[ "$(run_gate "binaries/objects/probe")" != "0" ] || fail "malformed action entry must block"
[ "$(run_gate "binaries/objects/probe=$(url_for clean-analysis),")" != "0" ] || \
  fail "empty action entry must block"
[ "$(run_gate "binaries/objects/probe=$(url_for clean-analysis),binaries/objects/probe2=$(url_for clean-analysis)")" != "0" ] || \
  fail "one analysis URL reused for two objects must block"

# Local bytes are rehashed immediately before matching action output, so a
# post-extraction mutation cannot inherit the original clean result.
write_manifest one
printf 'tampered\n' > "$FIX/work/binaries/objects/probe"
[ "$(run_gate "$clean_output")" != "0" ] || fail "tampered staged object must block before polling"
grep -q 'changed after extraction' "$FIX/last.log" || fail "tamper failure is not diagnosable"

# ── Isolated sibling (policy cbm-vt-candidate-selection-v2) ─────────────────
# Two targets, three forms each, as the candidate stage scans them. One form
# flagged by ONE non-Microsoft engine, while that engine judged both sibling
# forms clean on the same engine version and definitions, is "isolated": it
# passes the candidate stage, is recorded with the engine's sibling answers,
# and is never shipped. Every weaker situation still blocks.
SIB="$FIX/sib"
mkdir -p "$SIB/binaries/objects" "$SIB/responses"
python3 - "$SIB" <<'SIBFIX'
import hashlib, pathlib, sys
root = pathlib.Path(sys.argv[1])
rows, assoc, cand = [], [], []
for target in ("windows-amd64", "linux-amd64"):
    for variant in ("unstripped", "debug-stripped", "stripped"):
        name = f"{target}-{variant}"
        body = f"{name}\n".encode()
        (root / "binaries/objects" / name).write_bytes(body)
        sha, size = hashlib.sha256(body).hexdigest(), len(body)
        rows.append(f"objects/{name}\t{sha}\t{size}\t1\tbinary")
        assoc.append(f"member\t{target}.zip\t{'c' * 64 if target.startswith('w') else 'd' * 64}\t{variant}\tbinary\t{variant}/codebase-memory-mcp\t\t\tobjects/{name}\t{sha}\t{size}")
        cand.append("\t".join([target, variant, f"{variant}/codebase-memory-mcp", "e" * 64, sha, sha,
                               str(size), "pe", "amd64", "native", "copy", "not-applicable",
                               "strip", "contract", "same-linker-output-v1", f"objects/{name}"]))
        (root / "sha" / name).parent.mkdir(exist_ok=True)
        (root / "sha" / name).write_text(f"{sha} {size}")
(root / "binaries/scan-set.tsv").write_text(
    "# cbm-release-scan-set-v2\n# scan_objects=6\n# associations=6\n"
    "scan_path\tsha256\tsize\tassociation_count\tassociation_kinds\n" + "\n".join(rows) + "\n")
(root / "binaries/associations.tsv").write_text(
    "# cbm-release-scan-associations-v3\n# archives=2\n# associations=6\n# scan_objects=6\n"
    "association_type\tarchive\tarchive_sha256\tvariant\tkind\tmember\tasset_path\tmime\tscan_path\tobject_sha256\tsize\n"
    + "\n".join(assoc) + "\n")
(root / "binaries/candidates.tsv").write_text(
    "# cbm-release-candidates-v1\n# targets=2\n# candidates=6\n"
    "target\tvariant\trelative_path\tsource_sha256\tpre_sign_sha256\tsha256\tsize\tformat\tarchitecture\t"
    "linkage\ttransform\tsignature\tstrip_tool\tstrip_version\tpair_verification\tscan_path\n"
    + "\n".join(cand) + "\n")
SIBFIX

# sib_response <object> <id> <apex-category|absent> [apex-defs] [extra JSON engines] [microsoft-category microsoft-result]
sib_response() {
  python3 - "$SIB" "$@" <<'SIBRESP'
import json, pathlib, sys
root, name, ident, apex = pathlib.Path(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4]
defs = sys.argv[5] if len(sys.argv) > 5 and sys.argv[5] else "20261204"
extra = json.loads(sys.argv[6]) if len(sys.argv) > 6 and sys.argv[6] else {}
ms_category = sys.argv[7] if len(sys.argv) > 7 and sys.argv[7] else "undetected"
ms_result = sys.argv[8] if len(sys.argv) > 8 and sys.argv[8] else None
sha, size = (root / "sha" / name).read_text().split()
results = {"Microsoft": {"category": ms_category, "result": ms_result,
                         "engine_version": "1.26100", "engine_update": "20261205"}}
if apex != "absent":
    results["APEX"] = {"category": apex, "result": "Malicious" if apex in ("malicious", "suspicious") else None,
                       "engine_version": "6.849", "engine_update": defs}
results.update(extra)
stats = {k: 0 for k in ("malicious", "suspicious", "undetected", "harmless", "timeout",
                        "confirmed-timeout", "failure", "type-unsupported")}
for answer in results.values():
    stats[answer["category"]] += 1
stats["undetected"] += 60
doc = {"meta": {"file_info": {"sha256": sha, "size": int(size)}},
       "data": {"id": ident, "type": "analysis",
                "attributes": {"status": "completed", "stats": stats, "results": results}}}
(root / "responses" / f"{ident}.json").write_text(json.dumps(doc))
SIBRESP
}

# scenario <name> <spec...>: spec entries are object:apex-category[:defs[:extra-json[:ms-cat[:ms-result]]]]
# for the objects that differ from "APEX undetected"; every other object is clean.
scenario() {
  local name="$1" output="" object
  shift
  rm -f "$SIB"/responses/*.json
  for object in windows-amd64-unstripped windows-amd64-debug-stripped windows-amd64-stripped \
                linux-amd64-unstripped linux-amd64-debug-stripped linux-amd64-stripped; do
    local spec="" entry
    for entry in "$@"; do
      [ "${entry%%=*}" = "$object" ] && spec="${entry#*=}"
    done
    local apex="undetected" defs="" extra="" ms_cat="" ms_res=""
    if [ -n "$spec" ]; then
      IFS='~' read -r apex defs extra ms_cat ms_res <<< "$spec"
    fi
    sib_response "$object" "$name-$object" "$apex" "$defs" "$extra" "$ms_cat" "$ms_res"
    output="${output:+$output,}binaries/objects/$object=$(url_for "$name-$object")"
  done
  printf '%s' "$output"
}

run_sib() { # action-output with-candidates(1|0) -> prints rc
  rm -f "$SIB/binaries/vt-results.tsv" "$FIX/last.log"
  local rc=0 sibling=""
  [ "$2" = 1 ] && sibling=binaries/candidates.tsv
  (cd "$SIB" &&
    PATH="$FIX/bin:$PATH" STUB_RESPONSES="$SIB/responses" VT_API_KEY=stub \
      VT_ANALYSIS="$1" VT_EXPECTED_SCAN_SET=binaries/scan-set.tsv \
      VT_ASSOCIATIONS=binaries/associations.tsv VT_RESULTS_PATH=binaries/vt-results.tsv \
      VT_ISOLATED_SIBLING_CANDIDATES="$sibling" \
      VT_REQUEST_INTERVAL_SECONDS=0 VT_POLL_TIMEOUT_SECONDS="$POLL_NET" VT_CURL_TIMEOUT_SECONDS=1 \
      MIN_ENGINES=50 bash "$GATE" > "$FIX/last.log" 2>&1) || rc=$?
  echo "$rc"
}
SIB_RESULTS="$SIB/binaries/vt-results.tsv"

# The v0.12.2-rc.1 case: APEX flags the unstripped Windows form only.
out="$(scenario isolated 'windows-amd64-unstripped=malicious')"
[ "$(run_sib "$out" 1)" = "0" ] || \
  fail "one engine flagging one form, with the same engine clean on both siblings, must pass the candidate stage: $(cat "$FIX/last.log")"
grep -q 'ISOLATED: objects/windows-amd64-unstripped flagged' "$FIX/last.log" || \
  fail "an isolated candidate must be reported as ISOLATED"
grep -q 'never shipped: APEX judged every sibling form clean on the same engine and definitions (engine 6.849, defs 20261204): objects/windows-amd64-debug-stripped=undetected, objects/windows-amd64-stripped=undetected' "$FIX/last.log" || \
  fail "the isolated report must name the engine, its definitions and every sibling's answer"
grep -Fq $'\tisolated\t' "$SIB_RESULTS" || fail "the isolated classification must be recorded"
grep -Fq 'APEX|malicious|Malicious|6.849|20261204' "$SIB_RESULTS" || \
  fail "the evidence must name the detecting engine, label, version and definitions"
grep -Fq 'APEX|6.849|20261204;objects/windows-amd64-debug-stripped=undetected;objects/windows-amd64-stripped=undetected' "$SIB_RESULTS" || \
  fail "the evidence must record the engine's answer for every sibling form"

# The same verdict without the candidate manifest (the surface scan) blocks.
[ "$(run_sib "$out" 0)" != "0" ] || fail "without the candidate manifest a non-Microsoft detection must block"
grep -q 'BLOCKED: objects/windows-amd64-unstripped flagged' "$FIX/last.log" || \
  fail "the strict gate must report BLOCKED: $(cat "$FIX/last.log")"
grep -Fq $'\thard\t' "$SIB_RESULTS" && ! grep -Fq $'\tisolated\t' "$SIB_RESULTS" || \
  fail "without the candidate manifest the evidence must record the verdict as hard, never isolated"

sib_must_block() { # label diagnostic spec...
  local label="$1" diagnostic="$2"
  shift 2
  out="$(scenario "$label" "$@")"
  [ "$(run_sib "$out" 1)" != "0" ] || fail "$label must block: $(cat "$FIX/last.log")"
  grep -Fq "$diagnostic" "$FIX/last.log" || fail "$label must be diagnosable as: $diagnostic"
  ! grep -q '^ISOLATED:' "$FIX/last.log" || fail "$label must not be reported as isolated"
}
sib_must_block sibling-other-defs 'BLOCKED: objects/windows-amd64-unstripped flagged' \
  'windows-amd64-unstripped=malicious' 'windows-amd64-stripped=undetected~20261203'
sib_must_block sibling-other-version 'BLOCKED: objects/windows-amd64-unstripped flagged' \
  'windows-amd64-unstripped=malicious' \
  'windows-amd64-debug-stripped=undetected~~{"APEX":{"category":"undetected","result":null,"engine_version":"6.850","engine_update":"20261204"}}'
sib_must_block sibling-engine-absent 'BLOCKED: objects/windows-amd64-unstripped flagged' \
  'windows-amd64-unstripped=malicious' 'windows-amd64-debug-stripped=absent'
sib_must_block sibling-engine-timeout 'BLOCKED: objects/windows-amd64-unstripped flagged' \
  'windows-amd64-unstripped=malicious' 'windows-amd64-stripped=timeout'
sib_must_block two-forms-flagged 'BLOCKED: objects/windows-amd64-debug-stripped flagged' \
  'windows-amd64-unstripped=malicious' 'windows-amd64-debug-stripped=malicious'
sib_must_block suspicious 'BLOCKED: objects/windows-amd64-unstripped flagged' \
  'windows-amd64-unstripped=suspicious'
sib_must_block second-engine 'BLOCKED: objects/windows-amd64-unstripped flagged' \
  'windows-amd64-unstripped=malicious~~{"Kaspersky":{"category":"malicious","result":"Trojan.Generic","engine_version":"22","engine_update":"20261204"}}'
sib_must_block sibling-microsoft-ml 'BLOCKED: objects/windows-amd64-unstripped flagged' \
  'windows-amd64-unstripped=malicious' 'windows-amd64-stripped=undetected~~~malicious~Trojan:Script/Wacatac.C!ml'
sib_must_block microsoft-signature 'BLOCKED: objects/windows-amd64-unstripped flagged' \
  'windows-amd64-unstripped=undetected~~~malicious~Trojan:Win32/Emotet'
sib_must_block two-isolated 'the policy allows at most one per release' \
  'windows-amd64-unstripped=malicious' 'linux-amd64-unstripped=malicious'

# The manifest must describe exactly the scanned bytes.
cp "$SIB/binaries/candidates.tsv" "$SIB/binaries/candidates.clean.tsv"
sed -i.bak '$d' "$SIB/binaries/candidates.tsv" && rm -f "$SIB/binaries/candidates.tsv.bak"
out="$(scenario isolated 'windows-amd64-unstripped=malicious')"
[ "$(run_sib "$out" 1)" != "0" ] || fail "a candidate manifest missing a scanned object must block"
grep -Fq 'candidate manifest does not cover every scanned candidate' "$FIX/last.log" || \
  fail "an incomplete candidate manifest must be diagnosable"
mv "$SIB/binaries/candidates.clean.tsv" "$SIB/binaries/candidates.tsv"

echo 'PASS: VT gate is exact-set and content-bound; tolerates exactly one Microsoft !ml verdict; at the candidate stage at most one isolated-sibling candidate; engine count is evidence, not a gate'
