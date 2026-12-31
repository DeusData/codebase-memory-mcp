/*
 * crash_dump_mode.h - which test-runner process Windows Error Reporting may
 * see crash, on the CI job that keeps crash dumps
 * (scripts/ci/windows-crash-dumps.sh).
 *
 * An MSYS2 shell runs with SEM_NOGPFAULTERRORBOX in its error mode, and a
 * process inherits its parent's error mode, so every test-runner the job's
 * shell starts has it too. With that bit set, Windows ends a process on an
 * unhandled exception without handing it to Windows Error Reporting, and no
 * local dump is ever written. Clearing it costs about two seconds for each
 * crash WER then handles, and tests crash child processes on purpose, so only
 * the process that runs the suites clears it:
 *
 *   cbm_crash_dump_mode_default()  first thing in every test-runner process,
 *                                  re-executed children included: sets the
 *                                  bit, the mode the shell gives them;
 *   cbm_crash_dump_mode_suite()    once the process is known to run suites,
 *                                  and only when CBM_CRASH_DUMP_DIR is set:
 *                                  clears the bit for this process alone.
 *
 * SEM_FAILCRITICALERRORS is left as it is, and the arm step sets DontShowUI,
 * so a crash never waits on a dialog. The arm step's probe includes this
 * header and calls both functions, started from the same shell, so its
 * verdict is about the path a real crash takes.
 */
#ifndef CBM_TESTS_CRASH_DUMP_MODE_H
#define CBM_TESTS_CRASH_DUMP_MODE_H

#ifdef _WIN32
#include <stdlib.h>
#ifndef WIN32_LEAN_AND_MEAN /* as foundation/compat.h includes it */
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>

static inline void cbm_crash_dump_mode_default(void) {
    (void)SetErrorMode(GetErrorMode() | SEM_NOGPFAULTERRORBOX);
}

static inline void cbm_crash_dump_mode_suite(void) {
    const char *dir = getenv("CBM_CRASH_DUMP_DIR");
    if (dir && dir[0]) {
        (void)SetErrorMode(GetErrorMode() & ~(UINT)SEM_NOGPFAULTERRORBOX);
    }
}
#else
static inline void cbm_crash_dump_mode_default(void) {}
static inline void cbm_crash_dump_mode_suite(void) {}
#endif

#endif /* CBM_TESTS_CRASH_DUMP_MODE_H */
