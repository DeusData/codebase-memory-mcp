/*
 * repro_post_extract_spin.c — extract of a libtomcrypt LUT prefix must return.
 *
 * Full index of bitfighter (3699 files) logs parallel.extract.file.done for
 * sqlite/sqlite3.c and then never logs parallel.extract.done. sqlite is
 * position 0, so it is one of the files that always logs. The worker that
 * is still running is inside cbm_extract_file on
 * libtomcrypt/src/math/fp/ltc_ecc_fp_mulmod.c, which is past the log
 * threshold and never prints file.done. The stack is
 * nearest_import_ancestor -> ts_node_parent -> ts_node_child_with_descendant.
 * The main thread is in pthread_join.
 *
 * The committed input is the prefix of that file that already fails to
 * return: the includes, the LTC_MUTEX_GLOBAL call, and the nested
 * lut_orders initializer through the FP_LUT > 8 rows. It is stored as .txt
 * so indexing this repository does not parse it as C. Same shape as the
 * public-domain LibTomCrypt source in bitfighter.
 */

#include "test_framework.h"
#include "repro_harness.h"

#if !defined(_WIN32)
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static const char *k_fixture = "tests/repro/fixtures/post_extract_spin_lut.c.txt";
enum { k_alarm_s = 20 };

static char *read_fixture(void) {
    FILE *f = fopen(k_fixture, "rb");
    if (!f) {
        return NULL;
    }
    if (fseek(f, 0, SEEK_END) != 0) {
        fclose(f);
        return NULL;
    }
    long n = ftell(f);
    if (n < 0) {
        fclose(f);
        return NULL;
    }
    if (fseek(f, 0, SEEK_SET) != 0) {
        fclose(f);
        return NULL;
    }
    char *buf = malloc((size_t)n + 1);
    if (!buf) {
        fclose(f);
        return NULL;
    }
    size_t got = fread(buf, 1, (size_t)n, f);
    fclose(f);
    buf[got] = '\0';
    return buf;
}

TEST(repro_post_extract_spin_extract_returns) {
    char *content = read_fixture();
    if (!content) {
        FAIL("fixture tests/repro/fixtures/post_extract_spin_lut.c.txt is missing");
    }

    fflush(NULL);
    pid_t pid = fork();
    if (pid < 0) {
        free(content);
        FAIL("fork failed");
    }
    if (pid == 0) {
        if (!getenv("ASAN_OPTIONS")) {
            setenv("ASAN_OPTIONS", "detect_leaks=0", 0);
        }
        alarm(k_alarm_s);
        RFile file = {"ltc_ecc_fp_mulmod.c", content};
        RProj lp;
        memset(&lp, 0, sizeof(lp));
        cbm_store_t *store = rh_index_files(&lp, &file, 1);
        int ok = store != NULL;
        rh_cleanup(&lp, store);
        _exit(ok ? 0 : 2);
    }
    free(content);

    int status = 0;
    if (waitpid(pid, &status, 0) < 0) {
        FAIL("waitpid failed");
    }
    if (WIFSIGNALED(status) && WTERMSIG(status) == SIGALRM) {
        FAIL("extract did not return before the alarm");
    }
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
        FAIL("extract exited without a store");
    }
    PASS();
}

#endif /* !_WIN32 */

SUITE(repro_post_extract_spin) {
#if !defined(_WIN32)
    RUN_TEST(repro_post_extract_spin_extract_returns);
#endif
}
