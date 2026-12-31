#!/usr/bin/env bash
# windows-crash-dumps.sh - keep a crash dump of every test-runner.exe that
# Windows ends with an unhandled exception, on the x64 Windows test job.
#
# Why: on that job a suite process sometimes dies with 0xC0000005 inside its
# first test, with no sanitizer report (an ASan report would end the process
# with exit code 1 instead), so the suite log cannot say where. A dump can.
# Remove this script and its steps in _test.yml once the cause is known.
#
# arm <dump-dir>       Turn on Windows Error Reporting local dumps for
#                      test-runner.exe: minidumps, at most 20 kept (the oldest
#                      is replaced), written to <dump-dir>. Then check once
#                      whether dumps work on this runner (WER not disabled,
#                      WerSvc able to start, a probe that crashes on purpose
#                      leaves a dump) and print one "crash dumps:" line. The
#                      probe is started as test.sh starts test-runner.exe and
#                      runs its error-mode code (tests/crash_dump_mode.h); the
#                      Test step sets CBM_CRASH_DUMP_DIR for test-runner.exe.
# report <dump-dir> <test-runner.exe>
#                      For each dump: the exception record, the stack of the
#                      faulting thread (cdb from the Windows SDK) and its
#                      test-runner.exe frames as function and line
#                      (llvm-symbolizer). Prints "crash dumps: none" if empty.
#
# Never fails on what it finds: every outcome is printed and the exit status
# is 0. Only a wrong command line exits 2. The contract test
# (tests/test_windows_crash_dumps_contract.sh) swaps the Windows tools through
# CBM_CRASH_DUMPS_REG, _SC, _CC, _CDB, _SYMBOLIZER and _PROBE, and the header's
# directory through CBM_CRASH_DUMPS_TESTS.
set -u

DUMP_TYPE=1   # 1 = minidump: thread stacks, modules, exception record
DUMP_COUNT=20 # WER replaces the oldest dump beyond this
REPORT_LINES=150
DEBUGGER_SECONDS=60 # per dump; the report step is capped at 15 minutes
RUNNER_IMAGE=test-runner.exe
WER_KEY='HKLM\SOFTWARE\Microsoft\Windows\Windows Error Reporting'
WER_POLICY_KEY='HKLM\SOFTWARE\Policies\Microsoft\Windows\Windows Error Reporting'

REG="${CBM_CRASH_DUMPS_REG:-reg.exe}"
SC="${CBM_CRASH_DUMPS_SC:-sc.exe}"
PROBE_CC="${CBM_CRASH_DUMPS_CC:-clang}"
SYMBOLIZER="${CBM_CRASH_DUMPS_SYMBOLIZER:-llvm-symbolizer}"
PROBE="${CBM_CRASH_DUMPS_PROBE:-cbm-crash-probe.exe}"
# The directory of tests/crash_dump_mode.h, which the probe includes.
TESTS_DIR="${CBM_CRASH_DUMPS_TESTS:-$(cd "$(dirname "$0")/../../tests" 2>/dev/null && pwd)}"

usage() {
    awk 'NR == 1 { next } /^#/ { sub(/^# ?/, ""); print; next } { exit }' "$0"
}

win_path() {
    if command -v cygpath >/dev/null 2>&1; then
        cygpath -w "$1"
    else
        printf '%s\n' "$1"
    fi
}

unix_path() {
    if command -v cygpath >/dev/null 2>&1; then
        cygpath -u "$1"
    else
        printf '%s\n' "$1"
    fi
}

# reg.exe takes /v /t /d /f switches: keep MSYS2 from rewriting them as paths.
reg_run() {
    MSYS2_ARG_CONV_EXCL='*' "$REG" "$@"
}

reg_set() {
    reg_run add "$1" /v "$2" /t "$3" /d "$4" /f >/dev/null 2>&1
}

reg_value() {
    reg_run query "$1" /v "$2" 2>/dev/null | tr -d '\r' |
        awk -v name="$2" '$1 == name { $1 = ""; $2 = ""; sub(/^ +/, ""); print }'
}

service_field() {
    "$SC" "$1" WerSvc 2>/dev/null | tr -d '\r' |
        awk -v field="$2" '$1 == field { print $4; found = 1 } END { if (!found) print "unknown" }'
}

# Bounds the debugger; MSYS2 must pass its -z/-y/-c arguments through as given.
with_timeout() {
    if command -v timeout >/dev/null 2>&1; then
        MSYS2_ARG_CONV_EXCL='*' timeout "$DEBUGGER_SECONDS" "$@"
    else
        MSYS2_ARG_CONV_EXCL='*' "$@"
    fi
}

dump_files() {
    find "$1" -maxdepth 1 -type f -name '*.dmp' 2>/dev/null | sort
}

# Crash a tiny program on purpose under its own local-dump key and report
# whether WER wrote its dump. Without this, a crash that leaves no dump would
# say nothing; with it, no dump means the exception never reached WER.
#
# The probe takes the path a test-runner crash takes: it is started from this
# MSYS2 shell, as test.sh starts test-runner.exe, with CBM_CRASH_DUMP_DIR set,
# and it runs the same error-mode code (tests/crash_dump_mode.h). An MSYS2
# shell hands its children SEM_NOGPFAULTERRORBOX, with which Windows never
# calls WER at all; the header clears it for the suite process only.
probe_dump() {
    local dump_dir="$1" tmp key rc found out mode
    tmp=$(mktemp -d 2>/dev/null) || {
        echo "not run (no temporary directory)"
        return 0
    }
    printf '%s\n' '#include <stdio.h>' '#include "crash_dump_mode.h"' 'int main(void) {' \
        '    unsigned inherited = (unsigned)GetErrorMode();' \
        '    cbm_crash_dump_mode_default();' '    cbm_crash_dump_mode_suite();' \
        '    printf("error mode 0x%x -> 0x%x\n", inherited, (unsigned)GetErrorMode());' \
        '    fflush(stdout);' '    volatile int *p = 0;' '    *p = 1;' '    return 0;' \
        '}' >"$tmp/probe.c"
    if ! "$PROBE_CC" -O0 -I "$TESTS_DIR" -o "$tmp/$PROBE" "$tmp/probe.c" >/dev/null 2>&1; then
        rm -rf "$tmp"
        echo "not run (the probe did not compile)"
        return 0
    fi
    key="$WER_KEY\\LocalDumps\\$PROBE"
    reg_set "$key" DumpFolder REG_EXPAND_SZ "$(win_path "$tmp")"
    reg_set "$key" DumpType REG_DWORD "$DUMP_TYPE"
    reg_set "$key" DumpCount REG_DWORD 1
    rc=0
    out=$( (cd "$tmp" && CBM_CRASH_DUMP_DIR="$dump_dir" "./$PROBE") 2>/dev/null) || rc=$?
    mode=$(printf '%s\n' "$out" | tr -d '\r' | sed -n 's/^error mode //p' | head -n 1)
    found=$(dump_files "$tmp" | wc -l | tr -d ' ')
    reg_run delete "$key" /f >/dev/null 2>&1
    rm -rf "$tmp"
    if [ "$found" -gt 0 ]; then
        echo "dump written (probe exit $rc, error mode ${mode:-unknown})"
    else
        echo "no dump (probe exit $rc, error mode ${mode:-unknown})"
    fi
}

arm() {
    local dir dir_w key armed disabled policy before after start probe verdict
    dir=$(unix_path "$1")
    if ! mkdir -p "$dir"; then
        echo "crash dumps: not armed (cannot create $1)"
        return 0
    fi
    dir_w=$(win_path "$dir")
    key="$WER_KEY\\LocalDumps\\$RUNNER_IMAGE"
    armed=yes
    reg_set "$key" DumpFolder REG_EXPAND_SZ "$dir_w" || armed=no
    reg_set "$key" DumpType REG_DWORD "$DUMP_TYPE" || armed=no
    reg_set "$key" DumpCount REG_DWORD "$DUMP_COUNT" || armed=no
    # A crashed process must never wait on a dialog.
    reg_set "$WER_KEY" DontShowUI REG_DWORD 1 || armed=no
    disabled=$(reg_value "$WER_KEY" Disabled)
    policy=$(reg_value "$WER_POLICY_KEY" Disabled)
    start=$(service_field qc START_TYPE)
    before=$(service_field query STATE)
    # WER starts WerSvc itself when it handles a crash: a stopped service still
    # gets the dump written, so nothing here waits for RUNNING. The start only
    # shows in the line below whether the service can start on this runner.
    "$SC" start WerSvc >/dev/null 2>&1 # demand start; already running is fine
    after=$(service_field query STATE)
    probe=$(probe_dump "$dir_w")
    if [ "$armed" = no ]; then
        verdict="not armed (reg.exe refused a value)"
    else
        case "$probe" in
        "dump written"*) verdict="working" ;;
        "not run"*) verdict="armed, not proven" ;;
        *) verdict="armed, but the probe left no dump" ;;
        esac
    fi
    echo "crash dumps: $verdict; folder $dir_w; WerSvc $before -> $after (start $start);" \
        "WER Disabled=${disabled:-unset}, policy Disabled=${policy:-unset}; probe: $probe"
}

symbolize() {
    local output="$1" runner="$2" offsets
    offsets=$(printf '%s\n' "$output" | grep -o -E 'test[-_]runner\+0x[0-9a-fA-F]+' |
        sed -E 's/^test[-_]runner\+//' | awk '!seen[$0]++' | head -n 40)
    [ -n "$offsets" ] || return 0
    if ! command -v "$SYMBOLIZER" >/dev/null 2>&1; then
        echo "  ($SYMBOLIZER not found: frames stay offsets into test-runner.exe)"
        return 0
    fi
    echo "  test-runner.exe frames:"
    printf '%s\n' "$offsets" | while IFS= read -r offset; do
        # cdb prints offsets from the image base, hence --relative-address.
        printf '    %s  ' "$offset"
        "$SYMBOLIZER" --obj="$runner" --relative-address "$offset" 2>/dev/null |
            awk 'NF { printf "%s  ", $0 } END { print "" }'
    done
}

find_cdb() {
    local candidate
    if [ -n "${CBM_CRASH_DUMPS_CDB:-}" ]; then
        if [ -x "$CBM_CRASH_DUMPS_CDB" ]; then
            printf '%s\n' "$CBM_CRASH_DUMPS_CDB"
        fi
        return 0
    fi
    for candidate in "/c/Program Files (x86)/Windows Kits/10/Debuggers/x64/cdb.exe" \
        "/c/Program Files/Windows Kits/10/Debuggers/x64/cdb.exe"; do
        if [ -x "$candidate" ]; then
            printf '%s\n' "$candidate"
            return 0
        fi
    done
    command -v cdb.exe 2>/dev/null || true
}

report() {
    local dir runner runner_w dumps cdb count n dump output
    dir=$(unix_path "$1")
    runner=$(unix_path "$2")
    runner_w=$(win_path "$runner")
    dumps=$(dump_files "$dir")
    if [ -z "$dumps" ]; then
        echo "crash dumps: none in $1"
        return 0
    fi
    count=$(printf '%s\n' "$dumps" | wc -l | tr -d ' ')
    echo "crash dumps: $count in $1 (the job uploads them as an artifact)"
    cdb=$(find_cdb)
    n=0
    while IFS= read -r dump; do
        n=$((n + 1))
        [ "$n" -le "$DUMP_COUNT" ] || break
        echo "=== crash dump $n of $count: $(basename "$dump") ($(wc -c <"$dump" | tr -d ' ') bytes)"
        if [ -z "$cdb" ]; then
            echo "  cdb.exe is not on this image: open the dump from the artifact"
            continue
        fi
        # -y: the runner's own folder as symbol path, so cdb never waits on a
        # symbol server. One pass: exception record, faulting stack, modules.
        output=$(with_timeout "$cdb" -z "$(win_path "$dump")" \
            -y "$(win_path "$(dirname "$runner")")" -c '.exr -1;.ecxr;kn 40;lm;q' 2>&1)
        printf '%s\n' "$output" | head -n "$REPORT_LINES" | sed 's/^/  /'
        symbolize "$output" "$runner_w"
    done <<EOF
$dumps
EOF
}

case "${1:-}" in
-h | --help)
    usage
    ;;
arm)
    if [ $# -ne 2 ]; then
        echo "windows-crash-dumps.sh: arm takes <dump-dir>. Please consult --help." >&2
        exit 2
    fi
    arm "$2"
    ;;
report)
    if [ $# -ne 3 ]; then
        echo "windows-crash-dumps.sh: report takes <dump-dir> <test-runner.exe>. Please consult --help." >&2
        exit 2
    fi
    report "$2" "$3"
    ;;
*)
    usage >&2
    exit 2
    ;;
esac
exit 0
