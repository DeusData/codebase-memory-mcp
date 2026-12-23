#!/usr/bin/env bash
# Crash dumps on the x64 Windows test job (scripts/ci/windows-crash-dumps.sh).
#
# A suite process on that job sometimes dies with 0xC0000005 in its first test
# and leaves no sanitizer report. The job arms Windows Error Reporting local
# dumps for test-runner.exe, and on failure prints each dump's exception and
# stack and uploads the dumps. This contract pins:
#   - the wiring: x64 Windows only, PR and main runs only, armed before Test,
#     report and upload only on failure, upload pinned, 7 days, never an
#     error when there is nothing to upload, no secrets, no other job;
#   - the script: at most 20 minidumps; every outcome of the arm check is one
#     printed line and exit 0 (the job's verdict stays the tests' verdict);
#     the report runs the debugger once per dump, at most 20 times, and
#     resolves test-runner.exe frames with llvm-symbolizer --relative-address;
#     a wrong command line exits 2;
#   - the error mode: an MSYS2 shell hands its children SEM_NOGPFAULTERRORBOX,
#     with which Windows never calls WER. The Test step sets CBM_CRASH_DUMP_DIR
#     where dumps are armed; test-runner sets the bit first thing in every
#     process and clears it only in the suite process, and only that bit
#     (tests/crash_dump_mode.h); the arm probe is started from the same shell
#     with that variable and runs the same two calls.
# The Windows tools are replaced by stubs, so this runs on every venue.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
SCRIPT="$ROOT/scripts/ci/windows-crash-dumps.sh"

python3 - "$ROOT" <<'PY'
import pathlib
import re
import sys

root = pathlib.Path(sys.argv[1])
workflows = root / ".github" / "workflows"
failures = []


def require(ok, message):
    if not ok:
        failures.append(message)


def job_body(text, name):
    m = re.search(rf"(?ms)^  {re.escape(name)}:\n(.*?)(?=^  \S|\Z)", text)
    return m.group(1) if m else None


def steps(body):
    found = []
    for m in re.finditer(r"(?ms)^      - name: (.+?)\n(.*?)(?=^      - |\Z)", body):
        found.append((m.group(1).strip(), m.group(2)))
    return found


test_yml = (workflows / "_test.yml").read_text()
body = job_body(test_yml, "test-windows")
require(body is not None, "_test.yml must keep its test-windows job")
body = body or ""
by_name = {name: text for name, text in steps(body)}
order = [name for name, _ in steps(body)]

GUARD = ("matrix.pkg == 'x86_64' && (github.event_name == 'pull_request' "
         "|| github.ref == 'refs/heads/main')")
DIR_ENV = "CBM_CRASH_DUMP_DIR: ${{ runner.temp }}/cbm-crash-dumps"

for name in ("Arm crash dumps", "Crash dump report", "Crash dumps"):
    require(name in by_name, f"test-windows must have the step '{name}'")
if all(n in by_name for n in ("Arm crash dumps", "Crash dump report", "Crash dumps", "Test")):
    arm = by_name["Arm crash dumps"]
    report = by_name["Crash dump report"]
    upload = by_name["Crash dumps"]
    require(order.index("Arm crash dumps") < order.index("Test"),
            "dumps must be armed before the Test step")
    require(order.index("Test") < order.index("Crash dump report") < order.index("Crash dumps"),
            "the report and the upload must follow the Test step, report first")
    require(f"if: ${{{{ {GUARD} }}}}" in arm,
            "Arm crash dumps must run on x64 only, for PR and main runs only")
    for name, step in (("Crash dump report", report), ("Crash dumps", upload)):
        require(f"if: ${{{{ failure() && {GUARD} }}}}" in step,
                f"{name} must run only when the job failed, on x64, for PR and main runs")
    for name, step in (("Arm crash dumps", arm), ("Crash dump report", report)):
        require("continue-on-error: true" in step, f"{name} must never fail the job")
        require(DIR_ENV in step, f"{name} must use the shared dump folder")
    require(re.search(r"run: bash scripts/ci/windows-crash-dumps\.sh arm \"\$CBM_CRASH_DUMP_DIR\"\n", arm),
            "Arm crash dumps must call the script's arm mode")
    require("timeout-minutes: 15" in report, "the report step is capped at 15 minutes")
    require(re.search(r"run: bash scripts/ci/windows-crash-dumps\.sh report \"\$CBM_CRASH_DUMP_DIR\" "
                      r"build/c/test-runner\.exe\n", report),
            "Crash dump report must call the script's report mode on the built runner")
    require(re.search(r"uses: actions/upload-artifact@[0-9a-f]{40} # v", upload),
            "the dump upload must use a pinned upload-artifact")
    require("path: ${{ runner.temp }}/cbm-crash-dumps/*.dmp" in upload,
            "the upload must take only the .dmp files of the shared dump folder")
    require("retention-days: 7" in upload, "dumps are kept 7 days")
    require("if-no-files-found: ignore" in upload,
            "a failed job without dumps must not gain an upload error")
    for name, step in (("Arm crash dumps", arm), ("Crash dump report", report), ("Crash dumps", upload)):
        require("secrets." not in step, f"{name} must not read secrets")
        require("permissions" not in step, f"{name} must not change permissions")
    test_step = by_name["Test"]
    require(f"CBM_CRASH_DUMP_DIR: ${{{{ {GUARD} && format('{{0}}/cbm-crash-dumps', runner.temp) || '' }}}}"
            in test_step,
            "the Test step must set CBM_CRASH_DUMP_DIR to the shared dump folder exactly where "
            "dumps are armed, and to nothing elsewhere")

for path in sorted(workflows.glob("*.yml")):
    text = path.read_text()
    calls = len(re.findall(r"(?m)^\s+run: bash scripts/ci/windows-crash-dumps\.sh ", text))
    if path.name == "_test.yml":
        outside = text.replace(body, "") if body else text
        require("windows-crash-dumps.sh" not in outside,
                "only the test-windows job may use windows-crash-dumps.sh")
        require(calls == 2, "test-windows calls windows-crash-dumps.sh exactly twice (arm, report)")
    else:
        require("windows-crash-dumps.sh" not in text, f"{path.name} must not use windows-crash-dumps.sh")

script = (root / "scripts" / "ci" / "windows-crash-dumps.sh").read_text()
require(re.search(r"(?m)^DUMP_COUNT=20\b", script), "at most 20 dumps are kept")
require(re.search(r"(?m)^DUMP_TYPE=1\b", script), "dumps are minidumps (DumpType 1)")

# The error mode: which runner process Windows Error Reporting may see crash.
header = (root / "tests" / "crash_dump_mode.h").read_text()
default_fn = re.search(r"(?s)static inline void cbm_crash_dump_mode_default\(void\) \{(.*?)\n\}", header)
suite_fn = re.search(r"(?s)static inline void cbm_crash_dump_mode_suite\(void\) \{(.*?)\n\}", header)
require(default_fn and "SetErrorMode(GetErrorMode() | SEM_NOGPFAULTERRORBOX)" in default_fn.group(1),
        "cbm_crash_dump_mode_default must set SEM_NOGPFAULTERRORBOX and keep the other bits")
require(suite_fn and 'getenv("CBM_CRASH_DUMP_DIR")' in suite_fn.group(1)
        and "SetErrorMode(GetErrorMode() & ~(UINT)SEM_NOGPFAULTERRORBOX)" in suite_fn.group(1),
        "cbm_crash_dump_mode_suite must clear SEM_NOGPFAULTERRORBOX alone, and only under "
        "CBM_CRASH_DUMP_DIR")
require(not re.search(r"SetErrorMode\(\s*0\s*\)", header),
        "the header must never reset the whole error mode (SEM_FAILCRITICALERRORS stays)")
runner_main = (root / "tests" / "test_main.c").read_text()
require('#include "crash_dump_mode.h"' in runner_main, "test_main.c must include crash_dump_mode.h")
main_body = re.search(r"(?s)\nint main\(int argc, char \*\*argv\) \{\n(.*)", runner_main)
main_body = main_body.group(1) if main_body else ""
first_statement = re.sub(r"(?s)^(\s*/\*.*?\*/)*\s*", "", main_body).split("\n", 1)[0]
require(first_statement == "cbm_crash_dump_mode_default();",
        "every runner process must set the bit first thing in main, children included")
require(runner_main.count("cbm_crash_dump_mode_default();") == 1
        and runner_main.count("cbm_crash_dump_mode_suite();") == 1,
        "test_main.c calls each error-mode function exactly once")
dispatches = [m.end() for m in re.finditer(r"tf_role_dispatch\(TF_PHASE_\w+, argc, argv\);", main_body)]
suite_at = main_body.find("cbm_crash_dump_mode_suite();")
require(dispatches and suite_at > max(dispatches),
        "only the suite process clears the bit: after the last role dispatch in main")
require(re.search(r"cbm_crash_dump_mode_default\(\);'\s*'\s*cbm_crash_dump_mode_suite\(\);'", script)
        and "crash_dump_mode.h" in script,
        "the arm probe must run the runner's two error-mode calls, in the runner's order")

if failures:
    print("Windows crash dumps contract FAILED (wiring):")
    for failure in failures:
        print(f"  - {failure}")
    sys.exit(1)
print("wiring: ok")
PY

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
STUBS="$WORK/stubs"
mkdir -p "$STUBS"
FAILS=0

fail() {
    echo "  FAIL: $*"
    FAILS=$((FAILS + 1))
}

# The script converts paths with cygpath where it exists (MSYS2); so does this.
win_path() {
    if command -v cygpath >/dev/null 2>&1; then
        cygpath -w "$1"
    else
        printf '%s\n' "$1"
    fi
}

cat >"$STUBS/reg.sh" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"$STUB_LOG/reg.log"
case "$1" in
add) [ "${REG_FAIL:-0}" = 1 ] && exit 1 ;;
query)
    case "$2" in
    *Policies*) exit 1 ;;
    *) [ "$4" = Disabled ] && printf '\r\n    Disabled    REG_DWORD    0x0\r\n' ;;
    esac
    ;;
esac
exit 0
EOF
cat >"$STUBS/sc.sh" <<'EOF'
#!/usr/bin/env bash
state_file="$STUB_LOG/wersvc.state"
case "$1" in
qc) printf '        START_TYPE         : 3   DEMAND_START\r\n' ;;
query)
    if [ -f "$state_file" ]; then
        printf '        STATE              : 4  RUNNING\r\n'
    else
        printf '        STATE              : 1  STOPPED\r\n'
    fi
    ;;
start) : >"$state_file" ;;
esac
exit 0
EOF
cat >"$STUBS/cc.sh" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"$STUB_LOG/cc.log"
[ "${CC_FAIL:-0}" = 1 ] && exit 1
out=""
while [ $# -gt 0 ]; do
    case "$1" in
    -o) out="$2" ;;
    *.c) cp "$1" "$STUB_LOG/probe.c" ;;
    esac
    shift
done
{
    echo '#!/usr/bin/env bash'
    echo 'printf "%s\n" "${CBM_CRASH_DUMP_DIR-<unset>}" >>"$STUB_LOG/probe-env.log"'
    echo 'echo "error mode 0x3 -> 0x1"'
    [ "${PROBE_DUMPS:-1}" = 1 ] && echo ': >probe.dmp'
    echo 'exit 5'
} >"$out"
chmod +x "$out"
EOF
cat >"$STUBS/cdb.sh" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"$STUB_LOG/cdb.log"
echo "ExceptionCode: c0000005 (Access violation)"
echo "00 test_runner+0x1a2b"
echo "01 test_runner+0x3c4d"
echo "02 test_runner+0x1a2b"
echo "03 KERNEL32!BaseThreadInitThunk+0x17"
EOF
cat >"$STUBS/symbolizer.sh" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"$STUB_LOG/symbolizer.log"
for arg in "$@"; do last="$arg"; done
printf 'fn_for_%s\nsrc/x.c:1:2\n\n' "$last"
EOF
chmod +x "$STUBS"/*.sh

# Runs the script with every Windows tool stubbed; extra VAR=value words first.
run_script() {
    env STUB_LOG="$WORK/log" \
        CBM_CRASH_DUMPS_REG="$STUBS/reg.sh" \
        CBM_CRASH_DUMPS_SC="$STUBS/sc.sh" \
        CBM_CRASH_DUMPS_CC="$STUBS/cc.sh" \
        CBM_CRASH_DUMPS_CDB="$STUBS/cdb.sh" \
        CBM_CRASH_DUMPS_SYMBOLIZER="$STUBS/symbolizer.sh" \
        CBM_CRASH_DUMPS_PROBE=cbm-crash-probe.sh \
        "$@"
}

fresh_log() {
    rm -rf "$WORK/log"
    mkdir -p "$WORK/log"
}

# One arm run: expected verdict prefix, then VAR=value words for the stubs.
check_arm() {
    local expect="$1" out rc lines
    shift
    fresh_log
    rc=0
    out="$(run_script "$@" bash "$SCRIPT" arm "$WORK/dumps")" || rc=$?
    [ "$rc" -eq 0 ] || fail "arm ($expect) exited $rc"
    lines="$(printf '%s\n' "$out" | grep -c '^crash dumps: ' || true)"
    [ "$lines" -eq 1 ] || fail "arm ($expect) printed $lines 'crash dumps:' lines: $out"
    case "$out" in
    "crash dumps: $expect"*) ;;
    *) fail "arm verdict: want '$expect', got: $out" ;;
    esac
    LAST_OUT="$out"
}

echo "arm:"
check_arm "working"
dumps_w="$(win_path "$WORK/dumps")"
reg_log="$(cat "$WORK/log/reg.log")"
[ -d "$WORK/dumps" ] || fail "arm must create the dump folder"
for want in \
    'LocalDumps\test-runner.exe /v DumpFolder /t REG_EXPAND_SZ /d '"$dumps_w"' /f' \
    'LocalDumps\test-runner.exe /v DumpType /t REG_DWORD /d 1 /f' \
    'LocalDumps\test-runner.exe /v DumpCount /t REG_DWORD /d 20 /f' \
    'Windows Error Reporting /v DontShowUI /t REG_DWORD /d 1 /f' \
    'delete HKLM\SOFTWARE\Microsoft\Windows\Windows Error Reporting\LocalDumps\cbm-crash-probe.sh /f'; do
    printf '%s\n' "$reg_log" | grep -F -q -- "$want" || fail "reg.exe was not called with: $want"
done
case "$LAST_OUT" in
*"WerSvc STOPPED -> RUNNING (start DEMAND_START)"*"WER Disabled=0x0, policy Disabled=unset"*"probe: dump written (probe exit 5, error mode 0x3 -> 0x1)"*) ;;
*) fail "arm summary lacks the WerSvc, WER or probe facts: $LAST_OUT" ;;
esac
# The probe takes test-runner.exe's path: the runner's error-mode code, in the
# runner's order, started with the variable the Test step gives the runner.
grep -F -q -- "-I $ROOT/tests " "$WORK/log/cc.log" ||
    fail "the probe must compile against tests/crash_dump_mode.h: $(cat "$WORK/log/cc.log")"
grep -F -q '#include "crash_dump_mode.h"' "$WORK/log/probe.c" ||
    fail "the probe must include crash_dump_mode.h"
probe_calls="$(grep -o -E 'cbm_crash_dump_mode_(default|suite)\(\)' "$WORK/log/probe.c" | tr '\n' ' ' || true)"
[ "$probe_calls" = "cbm_crash_dump_mode_default() cbm_crash_dump_mode_suite() " ] ||
    fail "the probe must call default, then suite, as the runner does: $probe_calls"
[ "$(cat "$WORK/log/probe-env.log")" = "$dumps_w" ] ||
    fail "the probe must run with CBM_CRASH_DUMP_DIR set to the dump folder: $(cat "$WORK/log/probe-env.log")"
check_arm "armed, but the probe left no dump" PROBE_DUMPS=0
check_arm "armed, not proven" CC_FAIL=1
check_arm "not armed (reg.exe refused a value)" REG_FAIL=1
check_arm "armed, not proven" CBM_CRASH_DUMPS_SC="$WORK/no-such-sc" CC_FAIL=1
case "$LAST_OUT" in
*"WerSvc unknown -> unknown (start unknown)"*) ;;
*) fail "a missing sc.exe must read as unknown: $LAST_OUT" ;;
esac
: >"$WORK/blocker"
fresh_log
rc=0
out="$(run_script bash "$SCRIPT" arm "$WORK/blocker/dumps" 2>/dev/null)" || rc=$?
[ "$rc" -eq 0 ] || fail "arm with an uncreatable folder exited $rc"
[ "$out" = "crash dumps: not armed (cannot create $WORK/blocker/dumps)" ] ||
    fail "arm with an uncreatable folder: $out"
[ ! -f "$WORK/log/reg.log" ] || fail "arm must not touch the registry without a dump folder"

echo "report:"
runner="$WORK/build/test-runner.exe"
mkdir -p "$WORK/build" "$WORK/empty" "$WORK/two" "$WORK/many"
: >"$runner"
fresh_log
out="$(run_script bash "$SCRIPT" report "$WORK/empty" "$runner")" || fail "report on no dumps exited nonzero"
case "$out" in
"crash dumps: none in $WORK/empty") ;;
*) fail "report on no dumps: $out" ;;
esac
[ ! -f "$WORK/log/cdb.log" ] || fail "no dumps must not start the debugger"

: >"$WORK/two/test-runner.exe.11.dmp"
: >"$WORK/two/test-runner.exe.22.dmp"
: >"$WORK/two/notes.txt"
fresh_log
out="$(run_script bash "$SCRIPT" report "$WORK/two" "$runner")" || fail "report on two dumps exited nonzero"
[ "$(wc -l <"$WORK/log/cdb.log" | tr -d ' ')" -eq 2 ] || fail "the debugger must run once per dump"
grep -F -q -- "-z $(win_path "$WORK/two/test-runner.exe.11.dmp") " "$WORK/log/cdb.log" ||
    fail "the debugger must open the dump with -z"
grep -F -q -- "-c .exr -1;.ecxr;kn 40;lm;q" "$WORK/log/cdb.log" ||
    fail "the debugger must print the exception record, stack and modules"
grep -F -q -- "-y $(win_path "$WORK/build")" "$WORK/log/cdb.log" ||
    fail "the debugger's symbol path must be the runner's folder"
[ "$(wc -l <"$WORK/log/symbolizer.log" | tr -d ' ')" -eq 4 ] ||
    fail "each distinct test-runner frame resolves once per dump (2 frames x 2 dumps)"
grep -F -q -- "--obj=$(win_path "$runner") --relative-address 0x1a2b" "$WORK/log/symbolizer.log" ||
    fail "frames must resolve against the runner with --relative-address"
case "$out" in
"crash dumps: 2 in $WORK/two"*"=== crash dump 1 of 2: test-runner.exe.11.dmp"*"fn_for_0x1a2b"*"=== crash dump 2 of 2"*) ;;
*) fail "report output lacks the count, the headers or the resolved frames: $out" ;;
esac

for i in $(seq 1 25); do : >"$WORK/many/test-runner.exe.$i.dmp"; done
fresh_log
run_script bash "$SCRIPT" report "$WORK/many" "$runner" >/dev/null || fail "report on 25 dumps exited nonzero"
[ "$(wc -l <"$WORK/log/cdb.log" | tr -d ' ')" -eq 20 ] || fail "the report reads at most 20 dumps"

fresh_log
out="$(run_script CBM_CRASH_DUMPS_CDB="$WORK/no-such-cdb" bash "$SCRIPT" report "$WORK/two" "$runner")" ||
    fail "report without a debugger exited nonzero"
case "$out" in
*"cdb.exe is not on this image"*) ;;
*) fail "report without a debugger must say so: $out" ;;
esac

echo "command line:"
bash "$SCRIPT" --help | grep -q '^arm <dump-dir>' || fail "--help must describe arm"
for args in "" "arm" "report $WORK/two" "arm a b" "bogus"; do
    rc=0
    # shellcheck disable=SC2086 # the words are the point
    bash "$SCRIPT" $args >/dev/null 2>&1 || rc=$?
    [ "$rc" -eq 2 ] || fail "'$args' must exit 2, got $rc"
done

if [ "$FAILS" -ne 0 ]; then
    echo "Windows crash dumps contract FAILED ($FAILS)"
    exit 1
fi
echo "Windows crash dumps contract passed"
