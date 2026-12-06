/*
 * image_probe_main.c — entry point of the image probe (tests/test_image_probe.h),
 * the small executable that copied-image and install tests run instead of the
 * test runner. Its roles live in tests/image_probe_roles.c.
 */
#include "test_image_probe.h"
#include "foundation/compat.h"
#include "foundation/compat_fs.h"
#include "foundation/platform.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef _WIN32
#include <windows.h>
#else
#include <signal.h>
#include <unistd.h>
#endif

#define PROBE_BLOCKING_GIT_MARKER_ENV "CBM_TEST_RUNTIME_BLOCKING_GIT_PID_FILE"

#ifdef _WIN32
static bool probe_invoked_as_windows_git_module(void) {
    wchar_t image[32768];
    DWORD image_length = GetModuleFileNameW(NULL, image, (DWORD)(sizeof(image) / sizeof(image[0])));
    if (image_length == 0 || image_length >= (DWORD)(sizeof(image) / sizeof(image[0]))) {
        return false;
    }
    const wchar_t *base = image;
    for (const wchar_t *cursor = image; *cursor; cursor++) {
        if (*cursor == L'/' || *cursor == L'\\') {
            base = cursor + 1;
        }
    }
    return CompareStringOrdinal(base, -1, L"git.exe", -1, TRUE) == CSTR_EQUAL;
}

static BOOL WINAPI probe_blocking_git_control_handler(DWORD event) {
    return event == CTRL_C_EVENT || event == CTRL_BREAK_EVENT;
}
#endif

static bool probe_invoked_as_blocking_git(const char *argv0) {
    if (!getenv(PROBE_BLOCKING_GIT_MARKER_ENV)) {
        return false;
    }
#ifdef _WIN32
    (void)argv0;
    return probe_invoked_as_windows_git_module();
#else
    if (!argv0 || !argv0[0]) {
        return false;
    }
    const char *base = argv0;
    for (const char *cursor = argv0; *cursor; cursor++) {
        if (*cursor == '/' || *cursor == '\\') {
            base = cursor + 1;
        }
    }
    return strcmp(base, "git") == 0 || strcmp(base, "git.exe") == 0 || strcmp(base, "GIT.EXE") == 0;
#endif
}

static int probe_maybe_run_blocking_git(int argc, char **argv) {
    (void)argc;
#ifdef _WIN32
    bool windows_git_module = probe_invoked_as_windows_git_module();
    if (windows_git_module && !getenv(PROBE_BLOCKING_GIT_MARKER_ENV)) {
        (void)puts("TF_BLOCKING_GIT_DIAGNOSTIC marker_environment_missing");
        (void)fflush(stdout);
        return 32;
    }
#endif
    if (!argv || !probe_invoked_as_blocking_git(argv[0])) {
        return -1;
    }
    const char *marker_path = getenv(PROBE_BLOCKING_GIT_MARKER_ENV);
    errno = 0;
#ifdef _WIN32
    SetLastError(ERROR_SUCCESS);
#endif
    FILE *marker = cbm_fopen(marker_path, "wbx");
    if (!marker) {
#ifdef _WIN32
        int marker_errno = errno;
        DWORD marker_error = GetLastError();
        bool marker_exists = cbm_file_exists(marker_path);
        (void)printf("TF_BLOCKING_GIT_DIAGNOSTIC marker_open_failed errno=%d win_error=%lu "
                     "exists=%d\n",
                     marker_errno, (unsigned long)marker_error, marker_exists ? 1 : 0);
        (void)fflush(stdout);
        return marker_exists ? 0 : 30;
#else
        return cbm_file_exists(marker_path) ? 0 : 30;
#endif
    }
#ifdef _WIN32
    unsigned long long process_id = (unsigned long long)GetCurrentProcessId();
#else
    unsigned long long process_id = (unsigned long long)getpid();
#endif
    bool published =
        fprintf(marker, "%llu\n", process_id) > 0 && fflush(marker) == 0 && fclose(marker) == 0;
    if (!published) {
        return 31;
    }
#ifdef _WIN32
    (void)SetConsoleCtrlHandler(probe_blocking_git_control_handler, TRUE);
#else
    (void)signal(SIGTERM, SIG_IGN);
    (void)signal(SIGINT, SIG_IGN);
#endif
    for (;;) {
        cbm_usleep(100000);
    }
}

#if defined(__has_feature)
#if __has_feature(memory_sanitizer)
#define PROBE_MSAN_MIMALLOC_OUTPUT 1
#endif
#endif

#ifdef PROBE_MSAN_MIMALLOC_OUTPUT
#include <mimalloc.h>
#include <sanitizer/msan_interface.h>

/* MSan lane only, exactly as the runner's tf_msan_mi_output (tests/test_main.c):
 * mimalloc is uninstrumented there, so text it formats on its own stack must
 * be marked initialized before it reaches an MSan interceptor. */
static bool probe_msan_mi_output_live;

static void probe_msan_mi_output(const char *msg, void *arg) {
    (void)arg;
    if (!probe_msan_mi_output_live || !msg) {
        return;
    }
    __msan_unpoison_string(msg);
    if (!msg[0]) {
        return;
    }
    (void)fputs(msg, stderr);
}
#endif

int main(int argc, char **argv) {
#ifdef PROBE_MSAN_MIMALLOC_OUTPUT
    mi_register_output(probe_msan_mi_output, NULL);
    probe_msan_mi_output_live = true;
#endif
    int git_rc = probe_maybe_run_blocking_git(argc, argv);
    if (git_rc >= 0) {
        return git_rc;
    }
    /* An install verifies the candidate it staged by running it with
     * --version (src/cli/cli.c); the probe stands in for that binary. */
    if (argc == 2 && strcmp(argv[1], "--version") == 0) {
        (void)puts("codebase-memory-mcp test image probe");
        return 0;
    }
    int role_rc = tf_image_probe_dispatch(argc, argv);
    if (role_rc >= 0) {
        return role_rc;
    }
    (void)fprintf(stderr, "image probe: no role named by argv[1] (tests/test_image_probe.h)\n");
    return 2;
}
