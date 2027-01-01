/*
 * test_artifact.c — Tests for persistent artifact export/import.
 */
#include "test_framework.h"
#include "sqlite3.h" /* vendored/sqlite3 — seed a legacy project_summaries row in ADR tests */
#include "store/store.h"
#include "pipeline/artifact.h"
#include "pipeline/pipeline.h"
#include "pipeline/pipeline_internal.h"
#include "foundation/compat.h"
#include "foundation/compat_fs.h"
#include "foundation/log.h"
#include "foundation/platform.h"

#include <sys/stat.h>
#include <stdio.h>
#ifndef _WIN32
#include <unistd.h> /* symlink for the checked-in artifact-dir link */
#include <utime.h>
#else
#include <sys/utime.h>
#endif
#include <stdarg.h>
#include <string.h>

/* ── Helpers ─────────────────────────────────────────────────────── */

static char g_tmpdir[1024];
static char g_repo[1024];
static char g_db[1024];
enum { ART_TEST_LOG_BUF = 32768 };
static char g_log_capture[ART_TEST_LOG_BUF];
static CBMLogLevel g_prev_log_level;

static void setup_artifact_test(void) {
    snprintf(g_tmpdir, sizeof(g_tmpdir), "%s/cbm_test_artifact_XXXXXX", cbm_tmpdir());
    cbm_mkdtemp(g_tmpdir);

    snprintf(g_repo, sizeof(g_repo), "%s/repo", g_tmpdir);
    cbm_mkdir_p(g_repo, 0755);

    snprintf(g_db, sizeof(g_db), "%s/test.db", g_tmpdir);
}

/* Create a minimal but valid DB with some nodes and edges. */
static void create_test_db(const char *path) {
    cbm_store_t *s = cbm_store_open_path(path);
    if (!s) {
        return;
    }

    cbm_store_exec(s, "INSERT OR IGNORE INTO projects(name, indexed_at, root_path) "
                      "VALUES('test-proj', '2026-01-01', '/tmp/test');");

    cbm_store_exec(s, "INSERT INTO nodes(project, label, name, qualified_name, file_path) "
                      "VALUES('test-proj', 'Function', 'foo', 'test-proj.foo', 'main.c');");
    cbm_store_exec(s, "INSERT INTO nodes(project, label, name, qualified_name, file_path) "
                      "VALUES('test-proj', 'Function', 'bar', 'test-proj.bar', 'main.c');");

    cbm_store_exec(s, "INSERT INTO edges(project, source_id, target_id, type) "
                      "VALUES('test-proj', 1, 2, 'CALLS');");

    cbm_store_close(s);
}

static void cleanup_dir(const char *path) {
    char cmd[2048];
    snprintf(cmd, sizeof(cmd), "rm -rf '%s'", path);
    (void)system(cmd);
}

/* Remove a destination graph DB (+ its -wal/-shm/-journal) while leaving the ADR
 * sidecar "<db>.adr.db" in place. Import only runs when the graph DB is missing
 * (try_artifact_bootstrap); this mirrors that shape so the import rename does not
 * hit an existing file (which Windows refuses, unlike POSIX). */
static void remove_graph_db_keep_sidecar(const char *db) {
    char p[1200];
    (void)cbm_unlink(db);
    snprintf(p, sizeof(p), "%s-wal", db);
    (void)cbm_unlink(p);
    snprintf(p, sizeof(p), "%s-shm", db);
    (void)cbm_unlink(p);
    snprintf(p, sizeof(p), "%s-journal", db);
    (void)cbm_unlink(p);
}

static void write_text_file(const char *path, const char *text) {
    FILE *fp = fopen(path, "w");
    if (!fp) {
        return;
    }
    fputs(text, fp);
    fclose(fp);
}

static void capture_log_sink(const char *line) {
    size_t used = strlen(g_log_capture);
    size_t avail = sizeof(g_log_capture) - used;
    if (avail <= 1) {
        return;
    }
    int n = snprintf(g_log_capture + used, avail, "%s\n", line);
    if (n < 0 || (size_t)n >= avail) {
        g_log_capture[sizeof(g_log_capture) - 1] = '\0';
    }
}

static void capture_logs_start(void) {
    g_log_capture[0] = '\0';
    g_prev_log_level = cbm_log_get_level();
    cbm_log_set_level(CBM_LOG_DEBUG);
    cbm_log_set_sink(capture_log_sink);
}

static const char *capture_logs_end(void) {
    cbm_log_set_sink(NULL);
    cbm_log_set_level(g_prev_log_level);
    return g_log_capture;
}

/* ── Tests ───────────────────────────────────────────────────────── */

/* Rewrite the "original_size" number in an artifact.json in place, adding
 * `delta` to it. Returns false if the field / a digit run isn't found. */
static bool bump_artifact_original_size(const char *meta_path, long delta) {
    FILE *fp = fopen(meta_path, "rb");
    if (!fp) {
        return false;
    }
    char buf[4096];
    size_t n = fread(buf, 1, sizeof(buf) - 1, fp);
    fclose(fp);
    buf[n] = '\0';
    char *key = strstr(buf, "\"original_size\"");
    if (!key) {
        return false;
    }
    char *colon = strchr(key, ':');
    if (!colon) {
        return false;
    }
    char *ds = colon + 1;
    while (*ds == ' ' || *ds == '\t') {
        ds++;
    }
    char *de = ds;
    while (*de >= '0' && *de <= '9') {
        de++;
    }
    if (de == ds) {
        return false;
    }
    long val = strtol(ds, NULL, 10) + delta;
    char out[4096];
    int pre = (int)(ds - buf);
    snprintf(out, sizeof(out), "%.*s%ld%s", pre, buf, val, de);
    fp = fopen(meta_path, "wb");
    if (!fp) {
        return false;
    }
    fwrite(out, 1, strlen(out), fp);
    fclose(fp);
    return true;
}

/* The decompressed size is driven by the zstd frame's own content-size header,
 * not the separately-stored original_size field (which travels in plaintext
 * artifact.json and is trivially editable). A mismatch between the two must be
 * rejected — this is the check that keeps the destination allocation and the
 * decoder capacity pinned to the same verified size, so a doctored size can
 * never make the decoder write past the buffer. */
TEST(artifact_import_rejects_size_mismatch) {
    setup_artifact_test();
    create_test_db(g_db);
    ASSERT_EQ(cbm_artifact_export(g_db, g_repo, "test-proj", CBM_ARTIFACT_FAST), 0);

    char meta[1024];
    snprintf(meta, sizeof(meta), "%s/.codebase-memory/artifact.json", g_repo);
    ASSERT_TRUE(
        bump_artifact_original_size(meta, 4096)); /* claim 4 KiB more than the frame holds */

    char import_db[1024];
    snprintf(import_db, sizeof(import_db), "%s/imported.db", g_tmpdir);
    int rc = cbm_artifact_import(g_repo, import_db);
    ASSERT_NEQ(rc, 0); /* must reject the mismatch, not import on the doctored size */

    cleanup_dir(g_tmpdir);
    PASS();
}

TEST(artifact_export_fast_roundtrip) {
    setup_artifact_test();
    create_test_db(g_db);

    /* Export with fast quality (zstd -3, no index stripping) */
    int rc = cbm_artifact_export(g_db, g_repo, "test-proj", CBM_ARTIFACT_FAST);
    ASSERT_EQ(rc, 0);

    /* Verify artifact files exist */
    char zst[1024];
    snprintf(zst, sizeof(zst), "%s/.codebase-memory/graph.db.zst", g_repo);
    struct stat st;
    ASSERT_EQ(stat(zst, &st), 0);
    ASSERT_GT((int)st.st_size, 0);

    char meta[1024];
    snprintf(meta, sizeof(meta), "%s/.codebase-memory/artifact.json", g_repo);
    ASSERT_EQ(stat(meta, &st), 0);

    /* Import to a new path */
    char import_db[1024];
    snprintf(import_db, sizeof(import_db), "%s/imported.db", g_tmpdir);
    rc = cbm_artifact_import(g_repo, import_db);
    ASSERT_EQ(rc, 0);

    /* Verify imported DB has correct data */
    cbm_store_t *s = cbm_store_open_path(import_db);
    ASSERT_NOT_NULL(s);
    int nodes = cbm_store_count_nodes(s, "test-proj");
    int edges = cbm_store_count_edges(s, "test-proj");
    ASSERT_EQ(nodes, 2);
    ASSERT_EQ(edges, 1);
    cbm_store_close(s);

    cleanup_dir(g_tmpdir);
    PASS();
}

/* The ADR travels with the exported artifact: it lives in the "<db>.adr.db"
 * sidecar, and export must carry it into graph.db.zst so an import restores it
 * into the destination's sidecar (round-2 review item 7d). */
TEST(artifact_export_roundtrip_keeps_adr) {
    setup_artifact_test();
    create_test_db(g_db);

    const char *adr_text = "# Decision\nThe team chose the sidecar design.";
    cbm_store_t *src = cbm_store_open_path(g_db);
    ASSERT_NOT_NULL(src);
    ASSERT_EQ(cbm_store_adr_store(src, "test-proj", adr_text), CBM_STORE_OK);
    cbm_store_close(src);

    ASSERT_EQ(cbm_artifact_export(g_db, g_repo, "test-proj", CBM_ARTIFACT_FAST), 0);

    char import_db[1024];
    snprintf(import_db, sizeof(import_db), "%s/imported.db", g_tmpdir);
    ASSERT_EQ(cbm_artifact_import(g_repo, import_db), 0);

    /* The imported project starts with the team's ADR (restored into the
     * destination sidecar by import). */
    cbm_store_t *dst = cbm_store_open_path(import_db);
    ASSERT_NOT_NULL(dst);
    cbm_adr_t adr = {0};
    ASSERT_EQ(cbm_store_adr_get(dst, "test-proj", &adr), CBM_STORE_OK);
    ASSERT_NOT_NULL(adr.content);
    ASSERT_STR_EQ(adr.content, adr_text);
    cbm_store_adr_free(&adr);
    cbm_store_close(dst);

    /* The fresh destination sidecar is marked migrated after the import, so a
     * later reindex's migrate-before-delete is a no-op. Opening the sidecar for
     * the restore already commits the marker; the restore itself adds none. */
    char side[1100];
    snprintf(side, sizeof(side), "%s.adr.db", import_db);
    sqlite3 *raw = NULL;
    ASSERT_EQ(sqlite3_open_v2(side, &raw, SQLITE_OPEN_READONLY, NULL), SQLITE_OK);
    sqlite3_stmt *st = NULL;
    ASSERT_EQ(
        sqlite3_prepare_v2(raw, "SELECT value FROM adr_meta WHERE key='migrated';", -1, &st, NULL),
        SQLITE_OK);
    ASSERT_EQ(sqlite3_step(st), SQLITE_ROW);
    sqlite3_finalize(st);
    sqlite3_close(raw);

    cleanup_dir(g_tmpdir);
    PASS();
}

/* Regression: a stale legacy `project_summaries` row that lingers in the graph DB
 * after its ADR was migrated then DELETED must NOT resurrect through an export.
 * With the sidecar empty, the snapshot must ship an empty table, so an import
 * finds no ADR. (Before the DELETE-first fix, VACUUM INTO copied the stale row
 * and import restored a deleted decision record.) */
TEST(artifact_export_without_adr_does_not_resurrect_legacy_row) {
    setup_artifact_test();
    create_test_db(g_db);

    /* Pre-sidecar layout: an ADR lingering only in the graph DB. */
    sqlite3 *raw = NULL;
    ASSERT_EQ(sqlite3_open(g_db, &raw), SQLITE_OK);
    char *sql = sqlite3_mprintf(
        "INSERT INTO project_summaries (project, summary, source_hash, created_at, updated_at) "
        "VALUES (%Q, %Q, '', '2020-01-01T00:00:00Z', '2020-01-01T00:00:00Z');",
        "test-proj", "# Decision\nstale, later deleted");
    ASSERT_NOT_NULL(sql);
    ASSERT_EQ(sqlite3_exec(raw, sql, NULL, NULL, NULL), SQLITE_OK);
    sqlite3_free(sql);
    sqlite3_close(raw);

    /* Migrate it into the sidecar (marker set), then DELETE it. The graph row
     * still lingers; the sidecar is now migrated-but-empty. */
    cbm_store_t *s = cbm_store_open_path(g_db);
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_adr_migrate_once(s), CBM_STORE_OK);
    ASSERT_EQ(cbm_store_adr_delete(s, "test-proj"), CBM_STORE_OK);
    cbm_store_close(s);

    ASSERT_EQ(cbm_artifact_export(g_db, g_repo, "test-proj", CBM_ARTIFACT_FAST), 0);

    char import_db[1024];
    snprintf(import_db, sizeof(import_db), "%s/imported.db", g_tmpdir);
    ASSERT_EQ(cbm_artifact_import(g_repo, import_db), 0);

    cbm_store_t *dst = cbm_store_open_path(import_db);
    ASSERT_NOT_NULL(dst);
    cbm_adr_t adr = {0};
    ASSERT_EQ(cbm_store_adr_get(dst, "test-proj", &adr), CBM_STORE_NOT_FOUND);
    cbm_store_adr_free(&adr);
    cbm_store_close(dst);

    cleanup_dir(g_tmpdir);
    PASS();
}

/* An import must not clobber an ADR already present locally: the restore uses
 * INSERT OR IGNORE, so the teammate's own decision record survives importing a
 * shared artifact. */
TEST(artifact_import_does_not_clobber_local_adr) {
    setup_artifact_test();
    create_test_db(g_db);

    /* The shared artifact carries ADR "A". */
    cbm_store_t *src = cbm_store_open_path(g_db);
    ASSERT_NOT_NULL(src);
    ASSERT_EQ(cbm_store_adr_store(src, "test-proj", "# Decision\nshared A"), CBM_STORE_OK);
    cbm_store_close(src);
    ASSERT_EQ(cbm_artifact_export(g_db, g_repo, "test-proj", CBM_ARTIFACT_FAST), 0);

    /* The importing machine already has its own local ADR "B" for this project. */
    char import_db[1024];
    snprintf(import_db, sizeof(import_db), "%s/imported.db", g_tmpdir);
    cbm_store_t *local = cbm_store_open_path(import_db);
    ASSERT_NOT_NULL(local);
    ASSERT_EQ(cbm_store_adr_store(local, "test-proj", "# Decision\nlocal B"), CBM_STORE_OK);
    cbm_store_close(local);

    /* Import only runs when the graph DB is missing (try_artifact_bootstrap), and
     * Windows cannot rename over an existing file. Remove the destination graph DB
     * (keeping the sidecar + its marker) to match production. */
    remove_graph_db_keep_sidecar(import_db);
    ASSERT_EQ(cbm_artifact_import(g_repo, import_db), 0);

    /* Local B is preserved — the import did not overwrite it with shared A. */
    cbm_store_t *dst = cbm_store_open_path(import_db);
    ASSERT_NOT_NULL(dst);
    cbm_adr_t adr = {0};
    ASSERT_EQ(cbm_store_adr_get(dst, "test-proj", &adr), CBM_STORE_OK);
    ASSERT_NOT_NULL(adr.content);
    ASSERT_STR_EQ(adr.content, "# Decision\nlocal B");
    cbm_store_adr_free(&adr);
    cbm_store_close(dst);

    cleanup_dir(g_tmpdir);
    PASS();
}

/* The shared ADR must reach a teammate who has ALREADY indexed the project: their
 * sidecar is marked migrated but has no ADR row, so the marker-gated migrate-once
 * would skip it. Import restores-if-absent (ungated), so the artifact's ADR "A"
 * arrives. (On main, import replaced the whole DB, so the ADR always came through;
 * the sidecar must preserve that.) */
TEST(artifact_import_restores_adr_when_local_absent) {
    setup_artifact_test();
    create_test_db(g_db);

    /* The shared artifact carries ADR "A". */
    cbm_store_t *src = cbm_store_open_path(g_db);
    ASSERT_NOT_NULL(src);
    ASSERT_EQ(cbm_store_adr_store(src, "test-proj", "# Decision\nshared A"), CBM_STORE_OK);
    cbm_store_close(src);
    ASSERT_EQ(cbm_artifact_export(g_db, g_repo, "test-proj", CBM_ARTIFACT_FAST), 0);

    /* The destination is already indexed: a marked sidecar with NO ADR row. */
    char import_db[1024];
    snprintf(import_db, sizeof(import_db), "%s/imported.db", g_tmpdir);
    create_test_db(import_db);
    cbm_store_t *pre = cbm_store_open_path(import_db);
    ASSERT_NOT_NULL(pre);
    ASSERT_EQ(cbm_store_adr_migrate_once(pre), CBM_STORE_OK); /* marks the sidecar, no ADR */
    cbm_adr_t none = {0};
    ASSERT_EQ(cbm_store_adr_get(pre, "test-proj", &none), CBM_STORE_NOT_FOUND);
    cbm_store_adr_free(&none);
    cbm_store_close(pre);

    /* Import only runs when the graph DB is missing; remove it (keep the marked
     * sidecar) so the rename succeeds on Windows too. */
    remove_graph_db_keep_sidecar(import_db);
    ASSERT_EQ(cbm_artifact_import(g_repo, import_db), 0);

    /* The shared ADR "A" is restored despite the pre-existing marker. */
    cbm_store_t *dst = cbm_store_open_path(import_db);
    ASSERT_NOT_NULL(dst);
    cbm_adr_t adr = {0};
    ASSERT_EQ(cbm_store_adr_get(dst, "test-proj", &adr), CBM_STORE_OK);
    ASSERT_NOT_NULL(adr.content);
    ASSERT_STR_EQ(adr.content, "# Decision\nshared A");
    cbm_store_adr_free(&adr);
    cbm_store_close(dst);

    cleanup_dir(g_tmpdir);
    PASS();
}

/* A failed ADR restore must not be silent (#2315 follow-up). A DIRECTORY at
 * "<db>.adr.db" makes the sidecar open fail deterministically (no hook). The
 * graph DB is already installed when the restore runs, so the import still
 * succeeds (best-effort, unchanged), but the team ADR that did not arrive is
 * logged with the store's reason instead of being dropped without a trace. */
TEST(artifact_import_logs_failed_adr_restore) {
    setup_artifact_test();
    create_test_db(g_db);

    cbm_store_t *src = cbm_store_open_path(g_db);
    ASSERT_NOT_NULL(src);
    ASSERT_EQ(cbm_store_adr_store(src, "test-proj", "# Decision\nshared A"), CBM_STORE_OK);
    cbm_store_close(src);
    ASSERT_EQ(cbm_artifact_export(g_db, g_repo, "test-proj", CBM_ARTIFACT_FAST), 0);

    char import_db[1024];
    snprintf(import_db, sizeof(import_db), "%s/imported.db", g_tmpdir);
    char adr_dir[1100];
    snprintf(adr_dir, sizeof(adr_dir), "%s.adr.db", import_db);
    ASSERT_EQ(cbm_mkdir(adr_dir), 0);

    capture_logs_start();
    int rc = cbm_artifact_import(g_repo, import_db);
    const char *logs = capture_logs_end();

    ASSERT_EQ(rc, 0); /* the graph DB is installed; the restore stays best-effort */
    ASSERT_TRUE(cbm_file_exists(import_db));
    const char *line = strstr(logs, "level=warn msg=artifact.import err=adr_restore");
    ASSERT_NOT_NULL(line);
    /* The store's reason is carried (the text log format maps spaces to '_'). */
    ASSERT(strstr(line, "detail=adr_sidecar_open") != NULL);

    cleanup_dir(g_tmpdir);
    PASS();
}

TEST(artifact_export_best_roundtrip) {
    setup_artifact_test();
    create_test_db(g_db);

    /* Export with best quality (zstd -9, index stripping + VACUUM) */
    int rc = cbm_artifact_export(g_db, g_repo, "test-proj", CBM_ARTIFACT_BEST);
    ASSERT_EQ(rc, 0);

    /* Source DB should be untouched (VACUUM INTO doesn't modify source) */
    cbm_store_t *src = cbm_store_open_path(g_db);
    ASSERT_NOT_NULL(src);
    ASSERT_EQ(cbm_store_count_nodes(src, "test-proj"), 2);
    cbm_store_close(src);

    /* Import and verify */
    char import_db[1024];
    snprintf(import_db, sizeof(import_db), "%s/imported.db", g_tmpdir);
    rc = cbm_artifact_import(g_repo, import_db);
    ASSERT_EQ(rc, 0);

    cbm_store_t *s = cbm_store_open_path(import_db);
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_count_nodes(s, "test-proj"), 2);
    ASSERT_EQ(cbm_store_count_edges(s, "test-proj"), 1);
    cbm_store_close(s);

    cleanup_dir(g_tmpdir);
    PASS();
}

TEST(artifact_exists_check) {
    setup_artifact_test();
    create_test_db(g_db);

    /* No artifact yet */
    ASSERT_FALSE(cbm_artifact_exists(g_repo));

    /* Export creates the artifact */
    cbm_artifact_export(g_db, g_repo, "test-proj", CBM_ARTIFACT_FAST);
    ASSERT_TRUE(cbm_artifact_exists(g_repo));

    cleanup_dir(g_tmpdir);
    PASS();
}

TEST(artifact_commit_hash) {
    setup_artifact_test();
    create_test_db(g_db);

    cbm_artifact_export(g_db, g_repo, "test-proj", CBM_ARTIFACT_FAST);

    /* commit hash may be empty if repo is not a git repo, but should not crash */
    char *commit = cbm_artifact_commit(g_repo);
    /* For a non-git directory, commit will be NULL (git rev-parse HEAD fails) */
    free(commit);

    cleanup_dir(g_tmpdir);
    PASS();
}

TEST(artifact_schema_version_mismatch) {
    setup_artifact_test();
    create_test_db(g_db);
    cbm_artifact_export(g_db, g_repo, "test-proj", CBM_ARTIFACT_FAST);

    /* Overwrite artifact.json with incompatible schema version */
    char meta[1024];
    snprintf(meta, sizeof(meta), "%s/.codebase-memory/artifact.json", g_repo);
    FILE *fp = fopen(meta, "w");
    ASSERT_NOT_NULL(fp);
    fprintf(fp, "{\"schema_version\": 999, \"original_size\": 1000}");
    fclose(fp);

    /* exists should return false for incompatible version */
    ASSERT_FALSE(cbm_artifact_exists(g_repo));

    /* Import should fail */
    char import_db[1024];
    snprintf(import_db, sizeof(import_db), "%s/imported.db", g_tmpdir);
    int rc = cbm_artifact_import(g_repo, import_db);
    ASSERT_NEQ(rc, 0);

    cleanup_dir(g_tmpdir);
    PASS();
}

TEST(artifact_import_missing) {
    setup_artifact_test();

    /* Import from repo without artifact should fail gracefully */
    char import_db[1024];
    snprintf(import_db, sizeof(import_db), "%s/imported.db", g_tmpdir);
    int rc = cbm_artifact_import(g_repo, import_db);
    ASSERT_NEQ(rc, 0);

    cleanup_dir(g_tmpdir);
    PASS();
}

TEST(artifact_gitattributes_created) {
    setup_artifact_test();
    create_test_db(g_db);

    cbm_artifact_export(g_db, g_repo, "test-proj", CBM_ARTIFACT_FAST);

    char ga[1024];
    snprintf(ga, sizeof(ga), "%s/.codebase-memory/.gitattributes", g_repo);
    struct stat st;
    ASSERT_EQ(stat(ga, &st), 0);

    /* Attribute ORDER is load-bearing: gitattributes apply left to right and
     * the `binary` macro expands to `-diff -merge -text`, so a trailing
     * `binary` unsets a preceding `merge=ours` (git check-attr merge reports
     * "unset" and concurrent artifact refreshes produce binary conflicts
     * instead of auto-resolving). The driver must come after the macro. */
    FILE *gaf = fopen(ga, "r");
    ASSERT_NOT_NULL(gaf);
    char content[512] = {0};
    size_t rd = fread(content, 1, sizeof(content) - 1, gaf);
    (void)fclose(gaf);
    ASSERT_TRUE(rd > 0);
    ASSERT_NOT_NULL(strstr(content, CBM_ARTIFACT_FILENAME " binary merge=ours"));
    ASSERT_TRUE(strstr(content, "merge=ours binary") == NULL);

    cleanup_dir(g_tmpdir);
    PASS();
}

/* Read a small file through the UTF-8 path layer (wide on Windows), so a
 * non-ASCII path is never misread by the test's own ANSI CRT call. Returns the
 * byte count, or 0 when the file cannot be opened or is empty. */
static size_t read_small_file_utf8(const char *path, char *buf, size_t cap) {
    buf[0] = '\0';
    FILE *fp = cbm_fopen(path, "rb");
    if (!fp) {
        return 0;
    }
    size_t rd = fread(buf, 1, cap - 1, fp);
    (void)fclose(fp);
    buf[rd] = '\0';
    return rd;
}

/* #1171: a repository (and a cache directory) under a non-ASCII path must
 * export, report the artifact present, and import — also onto an existing
 * cache db. On Windows the atomic writer used the ANSI CRT fopen + MoveFileExA
 * and the existence check the ANSI stat, so CJK characters outside the active
 * code page made every step fail. The same export also writes the
 * .gitattributes merge=ours protection, which ensure_gitattributes created
 * with the ANSI CRT open(): on Windows it was silently missing. The bytes are
 * escaped UTF-8 for a CJK repo directory name and a CJK cache directory name
 * (kept ASCII in source). */
#define ART_CJK_REPO "\xe6\x8c\x81\xe4\xb9\x85\xe5\x8c\x96\xe5\xa4\x8d\xe7\x8e\xb0"
#define ART_CJK_CACHE "\xe5\xaf\xbc\xe5\x85\xa5"
TEST(artifact_roundtrip_non_ascii_paths) {
    setup_artifact_test();
    create_test_db(g_db);

    char repo[1024];
    snprintf(repo, sizeof(repo), "%s/cbm-" ART_CJK_REPO, g_tmpdir);
    ASSERT_TRUE(cbm_mkdir_p(repo, 0755));

    ASSERT_EQ(cbm_artifact_export(g_db, repo, "test-proj", CBM_ARTIFACT_FAST), 0);
    char zst[1024];
    snprintf(zst, sizeof(zst), "%s/.codebase-memory/graph.db.zst", repo);
    ASSERT_TRUE(cbm_file_exists(zst));
    ASSERT_TRUE(cbm_artifact_exists(repo));

    char ga[1024];
    snprintf(ga, sizeof(ga), "%s/.codebase-memory/.gitattributes", repo);
    char ga_content[512];
    ASSERT_TRUE(read_small_file_utf8(ga, ga_content, sizeof(ga_content)) > 0);
    ASSERT_NOT_NULL(strstr(ga_content, CBM_ARTIFACT_FILENAME " binary merge=ours"));

    /* Create-only-if-absent: a re-export never rewrites an existing
     * .gitattributes the user may have edited. */
    static const char user_ga[] = "# user-owned\n";
    FILE *uga = cbm_fopen(ga, "wb");
    ASSERT_NOT_NULL(uga);
    ASSERT_TRUE(fputs(user_ga, uga) >= 0);
    ASSERT_EQ(fclose(uga), 0);
    ASSERT_EQ(cbm_artifact_export(g_db, repo, "test-proj", CBM_ARTIFACT_FAST), 0);
    ASSERT_EQ(read_small_file_utf8(ga, ga_content, sizeof(ga_content)), strlen(user_ga));
    ASSERT_STR_EQ(ga_content, user_ga);

    char cache_dir[1024];
    snprintf(cache_dir, sizeof(cache_dir), "%s/" ART_CJK_CACHE, g_tmpdir);
    ASSERT_TRUE(cbm_mkdir_p(cache_dir, 0755));
    char import_db[1024];
    snprintf(import_db, sizeof(import_db), "%s/imported.db", cache_dir);
    ASSERT_EQ(cbm_artifact_import(repo, import_db), 0);
    /* Re-import replaces the existing cache db (the second-session path). */
    ASSERT_EQ(cbm_artifact_import(repo, import_db), 0);

    cbm_store_t *s = cbm_store_open_path(import_db);
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_count_nodes(s, "test-proj"), 2);
    ASSERT_EQ(cbm_store_count_edges(s, "test-proj"), 1);
    cbm_store_close(s);

    cleanup_dir(g_tmpdir);
    PASS();
}

TEST(artifact_export_rename_failure_logs_specific_error) {
    setup_artifact_test();
    create_test_db(g_db);

    char art_dir[1024];
    snprintf(art_dir, sizeof(art_dir), "%s/.codebase-memory", g_repo);
    cbm_mkdir_p(art_dir, 0755);

    char zst[1024];
    snprintf(zst, sizeof(zst), "%s/graph.db.zst", art_dir);
    cbm_mkdir_p(zst, 0755);

    capture_logs_start();
    int rc = cbm_artifact_export(g_db, g_repo, "test-proj", CBM_ARTIFACT_FAST);
    const char *logs = capture_logs_end();

    ASSERT_NEQ(rc, 0);
    ASSERT_FALSE(cbm_artifact_exists(g_repo));
    ASSERT_NOT_NULL(cbm_artifact_export_last_error());
    ASSERT(strstr(cbm_artifact_export_last_error(), "write_artifact") != NULL);
    ASSERT(strstr(cbm_artifact_export_last_error(), "rename_temp") != NULL);
    ASSERT(strstr(logs, "msg=artifact.export") != NULL);
    ASSERT(strstr(logs, "stage=write_artifact") != NULL);
    ASSERT(strstr(logs, "err=rename_temp") != NULL);

    cleanup_dir(g_tmpdir);
    PASS();
}

TEST(pipeline_persistence_export_failure_returns_error) {
    setup_artifact_test();

    char src[1024];
    snprintf(src, sizeof(src), "%s/main.c", g_repo);
    write_text_file(src, "int main(void) { return 0; }\n");

    char art_dir[1024];
    snprintf(art_dir, sizeof(art_dir), "%s/.codebase-memory", g_repo);
    cbm_mkdir_p(art_dir, 0755);

    char zst[1024];
    snprintf(zst, sizeof(zst), "%s/graph.db.zst", art_dir);
    cbm_mkdir_p(zst, 0755);

    cbm_pipeline_t *p = cbm_pipeline_new(g_repo, g_db, CBM_MODE_FAST);
    ASSERT_NOT_NULL(p);
    cbm_pipeline_set_persistence(p, true);

    capture_logs_start();
    int rc = cbm_pipeline_run(p);
    const char *logs = capture_logs_end();
    cbm_pipeline_free(p);

    ASSERT_NEQ(rc, 0);
    ASSERT_FALSE(cbm_artifact_exists(g_repo));
    ASSERT(strstr(logs, "msg=pipeline.err") != NULL);
    ASSERT(strstr(logs, "phase=artifact_export") != NULL);

    cleanup_dir(g_tmpdir);
    PASS();
}

static bool file_has_text(const char *path, const char *text) {
    char buf[CBM_SZ_256] = "";
    FILE *fp = cbm_fopen(path, "rb");
    if (!fp) {
        return false;
    }
    size_t n = fread(buf, 1, sizeof(buf) - 1, fp);
    (void)fclose(fp);
    buf[n] = '\0';
    return strcmp(buf, text) == 0;
}

/* The export writes temporary files next to its two outputs. A file that is
 * already there under such a name belongs to someone else and must come through
 * unchanged, and the export must leave no temporary file of its own behind. */
TEST(artifact_export_keeps_existing_tmp_files) {
    setup_artifact_test();
    create_test_db(g_db);

    char dir[1100];
    char zst_tmp[1200];
    char meta_tmp[1200];
    snprintf(dir, sizeof(dir), "%s/%s", g_repo, CBM_ARTIFACT_DIR);
    ASSERT_TRUE(cbm_mkdir_p(dir, 0755));
    snprintf(zst_tmp, sizeof(zst_tmp), "%s/%s.tmp", dir, CBM_ARTIFACT_FILENAME);
    snprintf(meta_tmp, sizeof(meta_tmp), "%s/%s.tmp", dir, CBM_ARTIFACT_META);
    write_text_file(zst_tmp, "first");
    write_text_file(meta_tmp, "second");

    ASSERT_EQ(cbm_artifact_export(g_db, g_repo, "test-proj", CBM_ARTIFACT_FAST), 0);
    ASSERT_TRUE(cbm_artifact_exists(g_repo));
    ASSERT_TRUE(file_has_text(zst_tmp, "first"));
    ASSERT_TRUE(file_has_text(meta_tmp, "second"));

    int tmp_files = 0;
    cbm_dir_t *listing = cbm_opendir(dir);
    ASSERT_NOT_NULL(listing);
    for (cbm_dirent_t *entry = cbm_readdir(listing); entry; entry = cbm_readdir(listing)) {
        size_t len = strlen(entry->name);
        if (len > 4 && strcmp(entry->name + len - 4, ".tmp") == 0) {
            tmp_files++;
        }
    }
    cbm_closedir(listing);
    ASSERT_EQ(tmp_files, 2);

    cleanup_dir(g_tmpdir);
    PASS();
}

/* A checkout can ship `.codebase-memory` as a symlink. Git creates it owned by
 * whoever cloned, so it is user-owned without being user-intended, and the
 * export uses the plain walk that does not follow user-owned links: nothing
 * may land behind the link, and the failure names the stage. With the link
 * gone the same export succeeds, so the refusal was the link and nothing
 * else. */
TEST(artifact_export_refuses_symlinked_artifact_dir) {
#ifdef _WIN32
    SKIP_PLATFORM("POSIX symlink contract");
#else
    setup_artifact_test();
    create_test_db(g_db);

    char outside[1024];
    char artifact_link[1024];
    snprintf(outside, sizeof(outside), "%s/outside", g_tmpdir);
    snprintf(artifact_link, sizeof(artifact_link), "%s/%s", g_repo, CBM_ARTIFACT_DIR);
    ASSERT_TRUE(cbm_mkdir_p(outside, 0755));
    ASSERT_EQ(symlink(outside, artifact_link), 0);
    /* Git creates the link owned by whoever cloned. A root run must model
     * that account as non-root: root-owned links are trusted infrastructure
     * for every walk, which is the pre-existing contract. */
    if (geteuid() == 0) {
        enum { CLONING_UID = 65533 };
        ASSERT_EQ(lchown(artifact_link, CLONING_UID, CLONING_UID), 0);
    }

    int rc = cbm_artifact_export(g_db, g_repo, "test-proj", CBM_ARTIFACT_FAST);
    ASSERT_NEQ(rc, 0);
    const char *err = cbm_artifact_export_last_error();
    ASSERT_NOT_NULL(err);
    ASSERT_NOT_NULL(strstr(err, "prepare_artifact_dir"));

    /* Nothing landed behind the link: not the artifact, not its metadata,
     * not the .gitattributes the export writes first, nothing at all. */
    char leaked[1024];
    snprintf(leaked, sizeof(leaked), "%s/%s", outside, CBM_ARTIFACT_FILENAME);
    ASSERT_FALSE(cbm_file_exists(leaked));
    snprintf(leaked, sizeof(leaked), "%s/%s", outside, CBM_ARTIFACT_META);
    ASSERT_FALSE(cbm_file_exists(leaked));
    snprintf(leaked, sizeof(leaked), "%s/.gitattributes", outside);
    ASSERT_FALSE(cbm_file_exists(leaked));
    cbm_dir_t *listing = cbm_opendir(outside);
    ASSERT_NOT_NULL(listing);
    int entries = 0;
    for (cbm_dirent_t *entry = cbm_readdir(listing); entry; entry = cbm_readdir(listing)) {
        if (strcmp(entry->name, ".") != 0 && strcmp(entry->name, "..") != 0) {
            entries++;
        }
    }
    cbm_closedir(listing);
    ASSERT_EQ(entries, 0);

    ASSERT_EQ(cbm_unlink(artifact_link), 0);
    ASSERT_EQ(cbm_artifact_export(g_db, g_repo, "test-proj", CBM_ARTIFACT_FAST), 0);

    cleanup_dir(g_tmpdir);
    PASS();
#endif
}

TEST(artifact_null_safety) {
    ASSERT_NEQ(cbm_artifact_export(NULL, "/tmp", "p", 0), 0);
    ASSERT_NEQ(cbm_artifact_export("/tmp/x.db", NULL, "p", 0), 0);
    ASSERT_NEQ(cbm_artifact_import(NULL, "/tmp/x.db"), 0);
    ASSERT_NEQ(cbm_artifact_import("/tmp", NULL), 0);
    ASSERT_FALSE(cbm_artifact_exists(NULL));
    ASSERT_NULL(cbm_artifact_commit(NULL));
    ASSERT_EQ(cbm_artifact_reconcile_hashes(NULL, "/tmp/x.db", "p"), -1);
    ASSERT_EQ(cbm_artifact_reconcile_hashes("/tmp", NULL, "p"), -1);
    ASSERT_EQ(cbm_artifact_reconcile_hashes("/tmp", "/tmp/x.db", NULL), -1);
    PASS();
}

/* ── git shell-out path safety ────────────────────────────────────────────────
 *
 * artifact.c shells out to git via cbm_popen with the repo path interpolated into
 * the command. It previously used single quotes (`git -C '%s'`) with NO validation
 * — but cmd.exe does not honor single quotes, so on Windows a repo path with a space
 * broke argument grouping, and an embedded quote/metacharacter could break out of the
 * intended argument entirely. The hardening validates the path and switches to double
 * quotes; cbm_artifact_repo_path_is_shell_safe() is the guard. Rejecting quotes and
 * shell/cmd.exe metacharacters is the contract; spaces must stay allowed (double
 * quotes handle them) — that is the concrete regression the single-quote form caused. */
TEST(artifact_repo_path_shell_safe_accepts_plain_and_spaced) {
    ASSERT_TRUE(cbm_artifact_repo_path_is_shell_safe("/home/user/repo"));
    ASSERT_TRUE(cbm_artifact_repo_path_is_shell_safe("C:/Users/me/repo"));
    ASSERT_TRUE(cbm_artifact_repo_path_is_shell_safe("/home/user/my repo")); /* space OK */
    PASS();
}

TEST(artifact_repo_path_shell_safe_rejects_injection) {
    ASSERT_FALSE(cbm_artifact_repo_path_is_shell_safe(NULL));
    ASSERT_FALSE(cbm_artifact_repo_path_is_shell_safe("it's"));        /* single quote */
    ASSERT_FALSE(cbm_artifact_repo_path_is_shell_safe("a\"b"));        /* double quote */
    ASSERT_FALSE(cbm_artifact_repo_path_is_shell_safe("x; rm -rf /")); /* command sep */
    ASSERT_FALSE(cbm_artifact_repo_path_is_shell_safe("$(whoami)"));   /* substitution */
    ASSERT_FALSE(cbm_artifact_repo_path_is_shell_safe("a`id`b"));      /* backtick */
    ASSERT_FALSE(cbm_artifact_repo_path_is_shell_safe("a|b"));         /* pipe */
    PASS();
}

TEST(artifact_repo_path_shell_safe_rejects_cmd_metachars_on_windows) {
#ifdef _WIN32
    /* cmd.exe expands %VAR%, delayed !VAR!, and escapes with ^ even inside double
     * quotes — git_context.c rejects these on Windows and this must match. */
    ASSERT_FALSE(cbm_artifact_repo_path_is_shell_safe("C:/a%USERPROFILE%b"));
    ASSERT_FALSE(cbm_artifact_repo_path_is_shell_safe("C:/a!b"));
    ASSERT_FALSE(cbm_artifact_repo_path_is_shell_safe("C:/a^b"));
#else
    /* POSIX shells treat % ! ^ literally inside double quotes — allowed. */
    ASSERT_TRUE(cbm_artifact_repo_path_is_shell_safe("/a%b"));
    ASSERT_TRUE(cbm_artifact_repo_path_is_shell_safe("/a^b"));
#endif
    PASS();
}

/* #895: the FAST export path (watcher/incremental auto-update) read the
 * raw main-file bytes of a live WAL-mode store — committed rows still in
 * the -wal were missing and mid-checkpoint reads produced torn snapshots
 * that imported as page-corrupted caches. Export must snapshot
 * consistently (VACUUM INTO) on BOTH quality levels. */
TEST(artifact_fast_export_snapshots_live_wal_store) {
    setup_artifact_test();
    enum { WAL_NODES = 60 };

    /* Live store: rows committed but NOT checkpointed into the main file —
     * exactly the state the watcher export runs against. */
    cbm_store_t *s = cbm_store_open_path(g_db);
    ASSERT_NOT_NULL(s);
    cbm_store_upsert_project(s, "test-proj", "/tmp/test");
    for (int i = 0; i < WAL_NODES; i++) {
        char name[64];
        char qn[128];
        snprintf(name, sizeof(name), "walnode_%03d", i);
        snprintf(qn, sizeof(qn), "test-proj.mod.%s", name);
        cbm_node_t n = {.project = "test-proj",
                        .label = "Function",
                        .name = name,
                        .qualified_name = qn,
                        .file_path = "mod.py",
                        .start_line = i + 1,
                        .end_line = i + 2};
        ASSERT_TRUE(cbm_store_upsert_node(s, &n) > 0);
    }

    /* Export WHILE the writer connection is still open. */
    ASSERT_EQ(cbm_artifact_export(g_db, g_repo, "test-proj", CBM_ARTIFACT_FAST), 0);
    cbm_store_close(s);

    char import_db[1024];
    snprintf(import_db, sizeof(import_db), "%s/imported_wal.db", g_tmpdir);
    ASSERT_EQ(cbm_artifact_import(g_repo, import_db), 0);

    cbm_store_t *imp = cbm_store_open_path(import_db);
    ASSERT_NOT_NULL(imp);
    /* Torn snapshot = the WAL-resident rows are missing. */
    ASSERT_EQ(cbm_store_count_nodes(imp, "test-proj"), WAL_NODES);
    cbm_store_close(imp);
    PASS();
}

/* #895 (import half): page-level corruption must be refused at import.
 * The shallow integrity check only sanity-checks the projects table; the
 * deep variant runs PRAGMA quick_check and catches corrupt pages. */
TEST(store_deep_integrity_detects_page_corruption) {
    setup_artifact_test();
    enum { DEEP_NODES = 800, PAGE = 4096, ZERO_PAGES = 10 };
    char db2[1024];
    snprintf(db2, sizeof(db2), "%s/deep.db", g_tmpdir);
    cbm_store_t *s = cbm_store_open_path(db2);
    ASSERT_NOT_NULL(s);
    cbm_store_upsert_project(s, "deep", "/tmp/deep");
    for (int i = 0; i < DEEP_NODES; i++) {
        char name[64];
        char qn[192];
        snprintf(name, sizeof(name), "deep_probe_%04d", i);
        snprintf(qn, sizeof(qn), "deep.rather.long.module.path.for.page.fill.%s_pad_pad_pad", name);
        cbm_node_t n = {.project = "deep",
                        .label = "Function",
                        .name = name,
                        .qualified_name = qn,
                        .file_path = "deep.py",
                        .start_line = i + 1,
                        .end_line = i + 2};
        ASSERT_TRUE(cbm_store_upsert_node(s, &n) > 0);
    }
    cbm_store_close(s);

    /* Healthy file passes the deep check. */
    cbm_store_t *ok = cbm_store_open_path(db2);
    ASSERT_NOT_NULL(ok);
    ASSERT_TRUE(cbm_store_check_integrity_deep(ok));
    cbm_store_close(ok);

    /* Zero a mid-file band and the deep check must refuse. */
    FILE *f = fopen(db2, "rb+");
    ASSERT_NOT_NULL(f);
    (void)fseek(f, 0, SEEK_END);
    long pages = ftell(f) / PAGE;
    ASSERT_TRUE(pages > ZERO_PAGES + 6);
    char zero[PAGE];
    memset(zero, 0, sizeof(zero));
    (void)fseek(f, (pages / 2) * (long)PAGE, SEEK_SET);
    for (int i = 0; i < ZERO_PAGES; i++) {
        ASSERT_EQ(fwrite(zero, 1, PAGE, f), (size_t)PAGE);
    }
    (void)fclose(f);

    cbm_store_t *bad = cbm_store_open_path(db2);
    ASSERT_NOT_NULL(bad);
    ASSERT_FALSE(cbm_store_check_integrity_deep(bad));
    cbm_store_close(bad);
    PASS();
}

/* ── Bootstrap reconciliation ─────────────────────────────────────────────────
 *
 * Ported from the contributor's stack (#868). Every git command below uses
 * DOUBLE quotes, matching the production rule stated in artifact.c: cmd.exe
 * does not honor single quotes, so `git -C '%s'` breaks on Windows. The same
 * rule that fixes production applies to this harness. */

/* printf-formatted system() wrapper; returns the exit status. */
static int runf(const char *fmt, ...) {
    char cmd[4096];
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(cmd, sizeof(cmd), fmt, ap);
    va_end(ap);
    if (n < 0 || (size_t)n >= sizeof(cmd)) {
        return -1;
    }
    return system(cmd);
}

static void git_init(const char *repo) {
    runf("git -C \"%s\" init -q", repo);
    runf("git -C \"%s\" config user.email t@t.com", repo);
    runf("git -C \"%s\" config user.name t", repo);
    runf("git -C \"%s\" config commit.gpgsign false", repo);
}

/* Portable local mtime_ns for assertions (reads via cbm_path_info_utf8,
 * matching semantic_manifest_hash_file, classify_files,
 * coverage_path_freshness_capture, db_hashes_match_disk, and
 * reconcile_restamp_rows). */
static int64_t t_mtime_ns(const char *path) {
    cbm_path_info_t info;
    if (cbm_path_info_utf8(path, &info) != 0) {
        return -1;
    }
    return info.mtime_ns;
}

/* True iff <repo>/.codebase-memory/artifact.json contains substr. */
static bool meta_contains(const char *repo, const char *substr) {
    char path[1024];
    snprintf(path, sizeof(path), "%s/.codebase-memory/artifact.json", repo);
    FILE *fp = fopen(path, "r");
    if (!fp) {
        return false;
    }
    char buf[4096];
    size_t n = fread(buf, 1, sizeof(buf) - 1, fp);
    fclose(fp);
    buf[n] = '\0';
    return strstr(buf, substr) != NULL;
}

static int64_t row_mtime(cbm_file_hash_t *rows, int n, const char *rel) {
    for (int i = 0; i < n; i++) {
        if (strcmp(rows[i].rel_path, rel) == 0) {
            return rows[i].mtime_ns;
        }
    }
    return -1;
}

static int64_t row_size(cbm_file_hash_t *rows, int n, const char *rel) {
    for (int i = 0; i < n; i++) {
        if (strcmp(rows[i].rel_path, rel) == 0) {
            return rows[i].size;
        }
    }
    return -1;
}

/* Overwrite one file_hashes row's mtime with a caller-chosen sentinel.
 * Tests assert against this sentinel rather than against "a different
 * wall-clock time": on Windows mtime_ns has ONE-SECOND resolution, so two
 * writes in the same second are indistinguishable and an inequality
 * assertion would be a coin flip (O9 — a verdict must not depend on
 * filesystem timestamp granularity). */
static bool stamp_row_mtime(const char *db, const char *proj, const char *rel, int64_t sentinel,
                            const char *sha) {
    cbm_store_t *s = cbm_store_open_path(db);
    if (!s) {
        return false;
    }
    int rc = cbm_store_upsert_file_hash(s, proj, rel, sha ? sha : "", sentinel, 1);
    cbm_store_close(s);
    return rc == CBM_STORE_OK;
}

/* Why the last build_trusted_artifact_repo() call returned NULL. Read by the
 * BUILD_TRUSTED_REPO_OR_FAIL() call sites.
 *
 * A setup helper whose only failure signal is "NULL" is untestable on a
 * platform nobody can attach to: six distinct exits (git commit, pipeline
 * construction, pipeline run, marker absence, artifact commit, project-name
 * derivation) all reported the same thing, and CI could not tell a failed
 * `git commit` from a missing reconcile_basis marker. Every exit now names
 * itself and carries the number that decided it. */
static char g_build_repo_err[4096];

static void build_repo_errf(const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(g_build_repo_err, sizeof(g_build_repo_err), fmt, ap);
    va_end(ap);
}

/* Report which of export's four clean-basis preconditions denied the marker.
 * Read straight from export's recorded blocker rather than recomputed: export's
 * own ensure_gitattributes leaves an untracked .gitattributes behind, so any
 * later evaluation answers tree_not_clean whatever the real cause was. Must run
 * on the thread that ran the pipeline (cbm_pipeline_run exports inline). */
static void describe_missing_marker(const char *repo) {
    const char *blocker = cbm_artifact_reconcile_basis_last_blocker();
    char meta[1152];
    snprintf(meta, sizeof(meta), "%s/.codebase-memory/artifact.json", repo);
    struct stat st;
    build_repo_errf(
        "step=reconcile_basis: marker absent from %s (artifact.json %s); export blocked by: %s",
        meta, stat(meta, &st) == 0 ? "present" : "MISSING",
        blocker ? blocker
                : "<nothing — export believed it wrote the marker, so the file read here is not "
                  "the file export wrote>");
}

/* Build a git repo at g_repo with 5 .rs files, full-index + export (clean tree
 * -> reconcile_basis marker set), and commit .codebase-memory so a clone receives
 * the artifact. Returns the derived project name (caller frees) or NULL, with
 * g_build_repo_err naming the failing step. */
static char *build_trusted_artifact_repo(void) {
    g_build_repo_err[0] = '\0';
    git_init(g_repo);
    const char *names[] = {"a.rs", "b.rs", "c.rs", "d.rs", "e.rs"};
    for (int i = 0; i < 5; i++) {
        char p[1024];
        snprintf(p, sizeof(p), "%s/%s", g_repo, names[i]);
        char body[128];
        snprintf(body, sizeof(body), "pub fn f%d() {}\n", i);
        write_text_file(p, body);
    }
    int git_rc = runf("git -C \"%s\" add -A && git -C \"%s\" commit -qm init", g_repo, g_repo);
    if (git_rc != 0) {
        build_repo_errf("step=commit_sources: `git add -A && git commit -qm init` in %s "
                        "exited status=%d",
                        g_repo, git_rc);
        return NULL;
    }
    cbm_pipeline_t *p = cbm_pipeline_new(g_repo, g_db, CBM_MODE_FAST);
    if (!p) {
        build_repo_errf("step=pipeline_new: cbm_pipeline_new(repo=%s, db=%s) returned NULL", g_repo,
                        g_db);
        return NULL;
    }
    cbm_pipeline_set_persistence(p, true);
    int rc = cbm_pipeline_run(p);
    cbm_pipeline_free(p);
    if (rc != 0) {
        build_repo_errf("step=pipeline_run: cbm_pipeline_run(repo=%s) rc=%d", g_repo, rc);
        return NULL;
    }
    char *project = cbm_project_name_from_path(g_repo);
    if (!project) {
        build_repo_errf("step=project_name: cbm_project_name_from_path(%s) returned NULL", g_repo);
        return NULL;
    }
    /* Clean source tree at export -> marker must be present. */
    if (!meta_contains(g_repo, "\"reconcile_basis\"")) {
        describe_missing_marker(g_repo);
        free(project);
        return NULL;
    }
    git_rc = runf("git -C \"%s\" add -A && git -C \"%s\" commit -qm artifact", g_repo, g_repo);
    if (git_rc != 0) {
        build_repo_errf("step=commit_artifact: `git add -A && git commit -qm artifact` in %s "
                        "exited status=%d",
                        g_repo, git_rc);
        free(project);
        return NULL;
    }
    return project;
}

/* Call-site form: keeps file:line on the failing TEST while printing the step
 * that actually failed inside the helper. */
#define BUILD_TRUSTED_REPO_OR_FAIL(var)        \
    do {                                       \
        (var) = build_trusted_artifact_repo(); \
        if (!(var)) {                          \
            FAIL(g_build_repo_err);            \
        }                                      \
    } while (0)

/* Clones g_repo (A) into <tmp>/work/repo (B) so both share the basename "repo"
 * and thus the derived project name — required for artifact bootstrap. */
static bool clone_to_b(char *repoB_out, size_t repoB_sz) {
    char work[1024];
    snprintf(work, sizeof(work), "%s/work", g_tmpdir);
    cbm_mkdir_p(work, 0755);
    snprintf(repoB_out, repoB_sz, "%s/repo", work);
    if (runf("git clone -q \"%s\" \"%s\"", g_repo, repoB_out) != 0) {
        return false;
    }
    /* A clone does NOT inherit the source repo's local user config, and CI
     * runners have no global identity -- `git commit` then exits 128. Set it
     * on the clone the same way git_init() does for the source repo. */
    return runf("git -C \"%s\" config user.email t@t.com", repoB_out) == 0 &&
           runf("git -C \"%s\" config user.name t", repoB_out) == 0;
}

TEST(artifact_export_marks_clean_basis) {
    setup_artifact_test();
    git_init(g_repo);
    char src[1024];
    snprintf(src, sizeof(src), "%s/a.rs", g_repo);
    write_text_file(src, "pub fn f0() {}\n");
    ASSERT_EQ(runf("git -C \"%s\" add -A && git -C \"%s\" commit -qm init", g_repo, g_repo), 0);

    char *proj = cbm_project_name_from_path(g_repo);
    ASSERT_NOT_NULL(proj);

    /* Full index + export on a clean source tree -> clean-basis marker set.
     * This assert is the one that failed on Windows CI for the original patch:
     * the single-quoted `:(exclude)` pathspec made tree_clean_for_reconcile
     * always report dirty under cmd.exe, so the marker was never written. It is
     * a PRODUCTION assert, not a harness artifact. */
    cbm_pipeline_t *p = cbm_pipeline_new(g_repo, g_db, CBM_MODE_FAST);
    ASSERT_NOT_NULL(p);
    cbm_pipeline_set_persistence(p, true);
    ASSERT_EQ(cbm_pipeline_run(p), 0);
    cbm_pipeline_free(p);
    if (!meta_contains(g_repo, "\"reconcile_basis\"")) {
        describe_missing_marker(g_repo);
        free(proj);
        FAIL(g_build_repo_err);
    }

    /* Dirty the source tree (uncommitted edit). Re-export must omit the marker:
     * the tree is non-clean outside .codebase-memory (and the a.rs hash row no
     * longer matches disk). */
    write_text_file(src, "pub fn dirty() {}\n");
    ASSERT_EQ(cbm_artifact_export(g_db, g_repo, proj, CBM_ARTIFACT_FAST), 0);
    ASSERT_FALSE(meta_contains(g_repo, "\"reconcile_basis\""));

    free(proj);
    cleanup_dir(g_tmpdir);
    PASS();
}

TEST(artifact_reconcile_restamps_unchanged) {
    setup_artifact_test();
    char *proj = NULL;
    BUILD_TRUSTED_REPO_OR_FAIL(proj);

    char repoB[1024];
    ASSERT(clone_to_b(repoB, sizeof(repoB)));

    /* B: modify 2 files + add 1, commit. (Clone gave B fresh mtimes.) */
    char m1[1152], m2[1152], add[1152];
    snprintf(m1, sizeof(m1), "%s/a.rs", repoB);
    snprintf(m2, sizeof(m2), "%s/b.rs", repoB);
    snprintf(add, sizeof(add), "%s/added.rs", repoB);
    write_text_file(m1, "pub fn f0() { /* changed */ }\n");
    write_text_file(m2, "pub fn f1() { /* changed */ }\n");
    write_text_file(add, "pub fn new_fn() {}\n");
    ASSERT_EQ(runf("git -C \"%s\" add -A && git -C \"%s\" commit -qm edits", repoB, repoB), 0);

    /* Import A's artifact into a fresh cache DB for B. */
    char dbB[1152];
    snprintf(dbB, sizeof(dbB), "%s/b.db", g_tmpdir);
    ASSERT_EQ(cbm_artifact_import(repoB, dbB), 0);

    /* Pin a.rs's row to a sentinel so "changed rows stay foreign" is a
     * deterministic assertion instead of an mtime-granularity race. */
    const int64_t foreign_mtime = 12345;
    ASSERT(stamp_row_mtime(dbB, proj, "a.rs", foreign_mtime, ""));

    /* Reconcile: 5 rows; a.rs+b.rs changed (left foreign), 3 unchanged restamped. */
    int restamped = cbm_artifact_reconcile_hashes(repoB, dbB, proj);
    ASSERT_EQ(restamped, 3);

    /* Unchanged row (c.rs) now carries B's local mtime; the changed row (a.rs)
     * still carries its foreign stamp — untouched. */
    cbm_store_t *s = cbm_store_open_path(dbB);
    ASSERT_NOT_NULL(s);
    cbm_file_hash_t *rows = NULL;
    int n = 0;
    ASSERT_EQ(cbm_store_get_file_hashes(s, proj, &rows, &n), 0);
    char c_path[1152];
    snprintf(c_path, sizeof(c_path), "%s/c.rs", repoB);
    ASSERT_EQ(row_mtime(rows, n, "c.rs"), t_mtime_ns(c_path));
    ASSERT_EQ(row_mtime(rows, n, "a.rs"), foreign_mtime);
    cbm_store_free_file_hashes(rows, n);
    cbm_store_close(s);

    free(proj);
    cleanup_dir(g_tmpdir);
    PASS();
}

TEST(artifact_reconcile_skips_untracked_rows) {
    setup_artifact_test();
    char *proj = NULL;
    BUILD_TRUSTED_REPO_OR_FAIL(proj);
    char repoB[1024];
    ASSERT(clone_to_b(repoB, sizeof(repoB)));

    /* B: a gitignored-yet-indexed file (the .cbmignore-negation shape, #500).
     * git diff/ls-files are both blind to it, so without the tracked-at-commit
     * gate it would be restamped as "unchanged" even though git cannot vouch
     * for its content. */
    char gen[1152], gi[1152];
    snprintf(gen, sizeof(gen), "%s/gen.rs", repoB);
    snprintf(gi, sizeof(gi), "%s/.gitignore", repoB);
    write_text_file(gen, "pub fn generated_local() {}\n");
    write_text_file(gi, "gen.rs\n");
    ASSERT_EQ(runf("git -C \"%s\" add .gitignore && git -C \"%s\" commit -qm ignore", repoB, repoB),
              0);

    char dbB[1152];
    snprintf(dbB, sizeof(dbB), "%s/b.db", g_tmpdir);
    ASSERT_EQ(cbm_artifact_import(repoB, dbB), 0);

    /* Simulate the exporter having indexed gen.rs: insert a foreign-mtime row. */
    const int64_t foreign_mtime = 12345;
    ASSERT(stamp_row_mtime(dbB, proj, "gen.rs", foreign_mtime, ""));

    /* Reconcile: the 5 tracked unchanged rows restamp; gen.rs must not. */
    ASSERT_EQ(cbm_artifact_reconcile_hashes(repoB, dbB, proj), 5);

    cbm_store_t *s = cbm_store_open_path(dbB);
    ASSERT_NOT_NULL(s);
    cbm_file_hash_t *rows = NULL;
    int n = 0;
    ASSERT_EQ(cbm_store_get_file_hashes(s, proj, &rows, &n), CBM_STORE_OK);
    ASSERT_EQ(row_mtime(rows, n, "gen.rs"), foreign_mtime);
    char c_path[1152];
    snprintf(c_path, sizeof(c_path), "%s/c.rs", repoB);
    ASSERT_EQ(row_mtime(rows, n, "c.rs"), t_mtime_ns(c_path));
    cbm_store_free_file_hashes(rows, n);
    cbm_store_close(s);

    free(proj);
    cleanup_dir(g_tmpdir);
    PASS();
}

TEST(artifact_reconcile_skips_untrusted_metadata) {
    setup_artifact_test();
    char *proj = NULL;
    BUILD_TRUSTED_REPO_OR_FAIL(proj);
    char repoB[1024];
    ASSERT(clone_to_b(repoB, sizeof(repoB)));

    char dbB[1152];
    snprintf(dbB, sizeof(dbB), "%s/b.db", g_tmpdir);
    ASSERT_EQ(cbm_artifact_import(repoB, dbB), 0);

    /* Snapshot one foreign mtime, then strip the trust marker. */
    cbm_store_t *s = cbm_store_open_path(dbB);
    ASSERT_NOT_NULL(s);
    cbm_file_hash_t *rows = NULL;
    int n = 0;
    ASSERT_EQ(cbm_store_get_file_hashes(s, proj, &rows, &n), CBM_STORE_OK);
    int64_t before = row_mtime(rows, n, "c.rs");
    cbm_store_free_file_hashes(rows, n);
    cbm_store_close(s);

    char meta[1152];
    snprintf(meta, sizeof(meta), "%s/.codebase-memory/artifact.json", repoB);
    /* Rewrite artifact.json without reconcile_basis (schema_version preserved). */
    FILE *fp = fopen(meta, "w");
    ASSERT_NOT_NULL(fp);
    fprintf(fp, "{\"schema_version\":2,\"commit\":\"deadbeef\","
                "\"original_size\":1000,\"indexed_at\":\"2026-01-01T00:00:00Z\"}");
    fclose(fp);

    ASSERT_EQ(cbm_artifact_reconcile_hashes(repoB, dbB, proj), -1);

    /* Rows untouched: still the foreign value captured before. */
    s = cbm_store_open_path(dbB);
    ASSERT_NOT_NULL(s);
    ASSERT_EQ(cbm_store_get_file_hashes(s, proj, &rows, &n), CBM_STORE_OK);
    ASSERT_EQ(row_mtime(rows, n, "c.rs"), before);
    cbm_store_free_file_hashes(rows, n);
    cbm_store_close(s);

    free(proj);
    cleanup_dir(g_tmpdir);
    PASS();
}

TEST(artifact_reconcile_skips_unknown_commit) {
    setup_artifact_test();
    char *proj = NULL;
    BUILD_TRUSTED_REPO_OR_FAIL(proj);
    char repoB[1024];
    ASSERT(clone_to_b(repoB, sizeof(repoB)));

    char dbB[1152];
    snprintf(dbB, sizeof(dbB), "%s/b.db", g_tmpdir);
    ASSERT_EQ(cbm_artifact_import(repoB, dbB), 0);

    /* Rewrite artifact.json: keep the marker but point commit at a hex-valid
     * SHA that does not exist locally -> the object-existence gate fails. */
    char meta[1152];
    snprintf(meta, sizeof(meta), "%s/.codebase-memory/artifact.json", repoB);
    FILE *fp = fopen(meta, "w");
    ASSERT_NOT_NULL(fp);
    fprintf(fp,
            "{\"schema_version\":2,\"commit\":\"%s\","
            "\"original_size\":1000,\"reconcile_basis\":\"git-clean-head\"}",
            "1111111111111111111111111111111111111111");
    fclose(fp);

    ASSERT_EQ(cbm_artifact_reconcile_hashes(repoB, dbB, proj), -1);

    free(proj);
    cleanup_dir(g_tmpdir);
    PASS();
}

TEST(artifact_reconcile_skips_non_hex_commit) {
    setup_artifact_test();
    char *proj = NULL;
    BUILD_TRUSTED_REPO_OR_FAIL(proj);
    char repoB[1024];
    ASSERT(clone_to_b(repoB, sizeof(repoB)));

    char dbB[1152];
    snprintf(dbB, sizeof(dbB), "%s/b.db", g_tmpdir);
    ASSERT_EQ(cbm_artifact_import(repoB, dbB), 0);

    /* A commit field carrying shell metacharacters must never reach a command
     * string: is_hex_oid is the hard gate in front of every interpolation. */
    char meta[1152];
    snprintf(meta, sizeof(meta), "%s/.codebase-memory/artifact.json", repoB);
    FILE *fp = fopen(meta, "w");
    ASSERT_NOT_NULL(fp);
    fprintf(fp, "{\"schema_version\":2,\"commit\":\"a$(touch pwned)b\","
                "\"original_size\":1000,\"reconcile_basis\":\"git-clean-head\"}");
    fclose(fp);

    ASSERT_EQ(cbm_artifact_reconcile_hashes(repoB, dbB, proj), -1);

    char pwned[1152];
    snprintf(pwned, sizeof(pwned), "%s/pwned", repoB);
    struct stat st;
    ASSERT_NEQ(stat(pwned, &st), 0);

    free(proj);
    cleanup_dir(g_tmpdir);
    PASS();
}

TEST(artifact_reconcile_skips_without_git) {
    setup_artifact_test();
    char *proj = NULL;
    BUILD_TRUSTED_REPO_OR_FAIL(proj);
    char repoB[1024];
    ASSERT(clone_to_b(repoB, sizeof(repoB)));

    char dbB[1152];
    snprintf(dbB, sizeof(dbB), "%s/b.db", g_tmpdir);
    ASSERT_EQ(cbm_artifact_import(repoB, dbB), 0);

    /* Disable the repo by renaming .git (portable; `rm -rf` is not a cmd.exe
     * builtin). Marker + commit still present, but every git call now fails. */
    char gitdir[1152], disabled[1152];
    snprintf(gitdir, sizeof(gitdir), "%s/.git", repoB);
    snprintf(disabled, sizeof(disabled), "%s/.git-disabled", repoB);
    ASSERT_EQ(cbm_rename_replace(gitdir, disabled), 0);

    ASSERT_EQ(cbm_artifact_reconcile_hashes(repoB, dbB, proj), -1);

    free(proj);
    cleanup_dir(g_tmpdir);
    PASS();
}

TEST(artifact_reconcile_roundtrip_matches_incremental_and_export) {
    setup_artifact_test();
    char *proj = NULL;
    BUILD_TRUSTED_REPO_OR_FAIL(proj);

    char repoB[1024];
    ASSERT(clone_to_b(repoB, sizeof(repoB)));

    char dbB[1152];
    int ndb = snprintf(dbB, sizeof(dbB), "%s/b.db", g_tmpdir);
    ASSERT_TRUE(ndb > 0 && (size_t)ndb < sizeof(dbB));
    ASSERT_EQ(cbm_artifact_import(repoB, dbB), 0);

    const char *names[] = {"a.rs", "b.rs", "c.rs", "d.rs", "e.rs"};
    const int64_t foreign_mtime = 12345;
    for (int i = 0; i < 5; i++) {
        ASSERT(stamp_row_mtime(dbB, proj, names[i], foreign_mtime, ""));
    }

    /* All 5 clean tracked files must restamp via cbm_path_info_utf8. */
    ASSERT_EQ(cbm_artifact_reconcile_hashes(repoB, dbB, proj), 5);

    cbm_store_t *s = cbm_store_open_path(dbB);
    ASSERT_NOT_NULL(s);
    cbm_file_hash_t *rows = NULL;
    int n = 0;
    ASSERT_EQ(cbm_store_get_file_hashes(s, proj, &rows, &n), CBM_STORE_OK);
    for (int i = 0; i < 5; i++) {
        char fpath[1152];
        int nw = snprintf(fpath, sizeof(fpath), "%s/%s", repoB, names[i]);
        ASSERT_TRUE(nw > 0 && (size_t)nw < sizeof(fpath));
        cbm_path_info_t info;
        ASSERT_EQ(cbm_path_info_utf8(fpath, &info), 0);
        ASSERT_EQ(row_mtime(rows, n, names[i]), info.mtime_ns);
        ASSERT_EQ(row_size(rows, n, names[i]), info.size);
    }
    cbm_store_free_file_hashes(rows, n);
    cbm_store_close(s);

    /* db_hashes_match_disk (checked during export) must agree with the
     * restamped rows and emit the clean-basis marker on every platform. */
    ASSERT_EQ(cbm_artifact_export(dbB, repoB, proj, CBM_ARTIFACT_FAST), 0);
    ASSERT_TRUE(meta_contains(repoB, "\"reconcile_basis\""));
    ASSERT_NULL(cbm_artifact_reconcile_basis_last_blocker());

    /* classify_files (incremental classifier) must see all 5 reconciled files
     * as unchanged and take the no-op path without re-parsing them. */
    cbm_pipeline_t *p = cbm_pipeline_new(repoB, dbB, CBM_MODE_FAST);
    ASSERT_NOT_NULL(p);
    ASSERT_TRUE(cbm_pipeline_set_project_name(p, proj));
    ASSERT_STR_EQ(cbm_pipeline_project_name(p), proj);
    cbm_pipeline_incremental_test_force_legacy_partial_once();
    capture_logs_start();
    int rc = cbm_pipeline_run(p);
    const char *logs = capture_logs_end();
    cbm_pipeline_free(p);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(strstr(logs, "msg=incremental.classify"));
    ASSERT_NOT_NULL(strstr(logs, "changed=0"));
    ASSERT_NOT_NULL(strstr(logs, "unchanged=5"));
    ASSERT_NOT_NULL(strstr(logs, "msg=incremental.noop"));

    /* Mixed control: modify a.rs locally and re-import; only the 4 unchanged
     * files restamp, a.rs keeps its foreign sentinel, and classify_files sees
     * changed=1 unchanged=4. */
    char a_path[1152];
    int na = snprintf(a_path, sizeof(a_path), "%s/a.rs", repoB);
    ASSERT_TRUE(na > 0 && (size_t)na < sizeof(a_path));
    write_text_file(a_path, "pub fn f0() { let _x = 42; }\n");

    char dbB2[1152];
    int ndb2 = snprintf(dbB2, sizeof(dbB2), "%s/b2.db", g_tmpdir);
    ASSERT_TRUE(ndb2 > 0 && (size_t)ndb2 < sizeof(dbB2));
    ASSERT_EQ(cbm_artifact_import(repoB, dbB2), 0);
    for (int i = 0; i < 5; i++) {
        ASSERT(stamp_row_mtime(dbB2, proj, names[i], foreign_mtime, ""));
    }
    ASSERT_EQ(cbm_artifact_reconcile_hashes(repoB, dbB2, proj), 4);

    s = cbm_store_open_path(dbB2);
    ASSERT_NOT_NULL(s);
    rows = NULL;
    n = 0;
    ASSERT_EQ(cbm_store_get_file_hashes(s, proj, &rows, &n), CBM_STORE_OK);
    ASSERT_EQ(row_mtime(rows, n, "a.rs"), foreign_mtime);
    for (int i = 1; i < 5; i++) {
        char fpath[1152];
        int nw = snprintf(fpath, sizeof(fpath), "%s/%s", repoB, names[i]);
        ASSERT_TRUE(nw > 0 && (size_t)nw < sizeof(fpath));
        cbm_path_info_t info;
        ASSERT_EQ(cbm_path_info_utf8(fpath, &info), 0);
        ASSERT_EQ(row_mtime(rows, n, names[i]), info.mtime_ns);
        ASSERT_EQ(row_size(rows, n, names[i]), info.size);
    }
    cbm_store_free_file_hashes(rows, n);
    cbm_store_close(s);

    p = cbm_pipeline_new(repoB, dbB2, CBM_MODE_FAST);
    ASSERT_NOT_NULL(p);
    ASSERT_TRUE(cbm_pipeline_set_project_name(p, proj));
    cbm_pipeline_incremental_test_force_legacy_partial_once();
    capture_logs_start();
    rc = cbm_pipeline_run(p);
    logs = capture_logs_end();
    cbm_pipeline_free(p);
    ASSERT_EQ(rc, 0);
    ASSERT_NOT_NULL(strstr(logs, "msg=incremental.classify"));
    ASSERT_NOT_NULL(strstr(logs, "changed=1"));
    ASSERT_NOT_NULL(strstr(logs, "unchanged=4"));

    free(proj);
    cleanup_dir(g_tmpdir);
    PASS();
}

TEST(artifact_reconcile_skips_non_regular_and_symlink_rows) {
    setup_artifact_test();
    git_init(g_repo);

    const char *names[] = {"a.rs", "b.rs", "c.rs", "d.rs", "e.rs"};
    for (int i = 0; i < 5; i++) {
        char p[1024];
        int nw = snprintf(p, sizeof(p), "%s/%s", g_repo, names[i]);
        ASSERT_TRUE(nw > 0 && (size_t)nw < sizeof(p));
        char body[128];
        int nb = snprintf(body, sizeof(body), "pub fn f%d() {}\n", i);
        ASSERT_TRUE(nb > 0 && (size_t)nb < sizeof(body));
        write_text_file(p, body);
    }

    /* Track a gitlink directory `sub` (mode 160000) so `sub` is in git ls-tree
     * and clean in git diff, while on disk it is a directory (non-regular). */
    char sub_dir[1152];
    int ns = snprintf(sub_dir, sizeof(sub_dir), "%s/sub", g_repo);
    ASSERT_TRUE(ns > 0 && (size_t)ns < sizeof(sub_dir));
    ASSERT_TRUE(cbm_mkdir_p(sub_dir, 0755));
    ASSERT_EQ(runf("git -C \"%s\" update-index --add --cacheinfo "
                   "160000,1111111111111111111111111111111111111111,sub",
                   g_repo),
              0);

#ifndef _WIN32
    /* Track a symlink `link.rs -> a.rs` so it is tracked and clean in git diff,
     * while on disk cbm_path_info_utf8 reports is_symlink=true. */
    char link_a[1152];
    int nl = snprintf(link_a, sizeof(link_a), "%s/link.rs", g_repo);
    ASSERT_TRUE(nl > 0 && (size_t)nl < sizeof(link_a));
    ASSERT_EQ(symlink("a.rs", link_a), 0);
    ASSERT_EQ(runf("git -C \"%s\" add a.rs b.rs c.rs d.rs e.rs link.rs", g_repo), 0);
#else
    ASSERT_EQ(runf("git -C \"%s\" add a.rs b.rs c.rs d.rs e.rs", g_repo), 0);
#endif
    ASSERT_EQ(runf("git -C \"%s\" commit -qm init", g_repo), 0);

    cbm_pipeline_t *p = cbm_pipeline_new(g_repo, g_db, CBM_MODE_FAST);
    ASSERT_NOT_NULL(p);
    cbm_pipeline_set_persistence(p, true);
    ASSERT_EQ(cbm_pipeline_run(p), 0);
    cbm_pipeline_free(p);

    char *proj = cbm_project_name_from_path(g_repo);
    ASSERT_NOT_NULL(proj);
    if (!meta_contains(g_repo, "\"reconcile_basis\"")) {
        describe_missing_marker(g_repo);
        free(proj);
        FAIL(g_build_repo_err);
    }
    ASSERT_EQ(runf("git -C \"%s\" add .codebase-memory && "
                   "git -C \"%s\" commit -qm artifact",
                   g_repo, g_repo),
              0);

    char repoB[1024];
    ASSERT(clone_to_b(repoB, sizeof(repoB)));

    /* Modify a.rs in repoB as a changed-file control; b.rs..e.rs stay clean. */
    char a_path[1152];
    int na = snprintf(a_path, sizeof(a_path), "%s/a.rs", repoB);
    ASSERT_TRUE(na > 0 && (size_t)na < sizeof(a_path));
    write_text_file(a_path, "pub fn f0() { /* modified */ }\n");

    char dbB[1152];
    int ndb = snprintf(dbB, sizeof(dbB), "%s/b.db", g_tmpdir);
    ASSERT_TRUE(ndb > 0 && (size_t)ndb < sizeof(dbB));
    ASSERT_EQ(cbm_artifact_import(repoB, dbB), 0);

    /* Inject foreign sentinels for: modified a.rs, unchanged b.rs, tracked
     * non-regular directory sub, untracked.rs, and (POSIX) tracked symlink. */
    const int64_t foreign_mtime = 12345;
    ASSERT(stamp_row_mtime(dbB, proj, "a.rs", foreign_mtime, ""));
    ASSERT(stamp_row_mtime(dbB, proj, "b.rs", foreign_mtime, ""));
    ASSERT(stamp_row_mtime(dbB, proj, "sub", foreign_mtime, ""));
    ASSERT(stamp_row_mtime(dbB, proj, "untracked.rs", foreign_mtime, ""));
#ifndef _WIN32
    ASSERT(stamp_row_mtime(dbB, proj, "link.rs", foreign_mtime, ""));
#endif

    /* Only the 4 unchanged regular files (b.rs..e.rs) may be restamped. */
    ASSERT_EQ(cbm_artifact_reconcile_hashes(repoB, dbB, proj), 4);

    cbm_store_t *s = cbm_store_open_path(dbB);
    ASSERT_NOT_NULL(s);
    cbm_file_hash_t *rows = NULL;
    int n = 0;
    ASSERT_EQ(cbm_store_get_file_hashes(s, proj, &rows, &n), CBM_STORE_OK);

    char b_path[1152];
    int nb = snprintf(b_path, sizeof(b_path), "%s/b.rs", repoB);
    ASSERT_TRUE(nb > 0 && (size_t)nb < sizeof(b_path));
    cbm_path_info_t b_info;
    ASSERT_EQ(cbm_path_info_utf8(b_path, &b_info), 0);
    ASSERT_EQ(row_mtime(rows, n, "b.rs"), b_info.mtime_ns);
    ASSERT_EQ(row_size(rows, n, "b.rs"), b_info.size);

    ASSERT_EQ(row_mtime(rows, n, "sub"), foreign_mtime);
    ASSERT_EQ(row_mtime(rows, n, "a.rs"), foreign_mtime);
    ASSERT_EQ(row_mtime(rows, n, "untracked.rs"), foreign_mtime);
#ifndef _WIN32
    ASSERT_EQ(row_mtime(rows, n, "link.rs"), foreign_mtime);
#endif

    cbm_store_free_file_hashes(rows, n);
    cbm_store_close(s);

    free(proj);
    cleanup_dir(g_tmpdir);
    PASS();
}

/* ── Refresh gate (#1884) ────────────────────────────────────────── */

/* Enough files that ten edits stay an update and never become a full rebuild. */
enum { REFRESH_FILES = 64 };

static bool refresh_set_mtime(const char *path, time_t seconds) {
#ifdef _WIN32
    struct _utimbuf times = {seconds, seconds};
    return _utime(path, &times) == 0;
#else
    struct utimbuf times = {seconds, seconds};
    return utime(path, &times) == 0;
#endif
}

/* A whole index run logs more than the capture holds; keep the lines tested. */
static void refresh_log_sink(const char *line) {
    if (strstr(line, "msg=artifact.export")) {
        capture_log_sink(line);
    }
}

static bool refresh_index(void) {
    cbm_pipeline_t *p = cbm_pipeline_new(g_repo, g_db, CBM_MODE_FAST);
    if (!p || !cbm_pipeline_set_project_name(p, "refresh-proj")) {
        cbm_pipeline_free(p);
        return false;
    }
    capture_logs_start();
    cbm_log_set_sink(refresh_log_sink);
    int rc = cbm_pipeline_run(p);
    (void)capture_logs_end();
    cbm_pipeline_free(p);
    return rc == 0;
}

static void refresh_file(char *out, size_t n, int i) {
    snprintf(out, n, "%s/f%d.c", g_repo, i);
}

/* An indexed repository whose files are all older than its artifact. */
static bool refresh_setup(void) {
    setup_artifact_test();
    char path[1200];
    for (int i = 0; i < REFRESH_FILES; i++) {
        char text[64];
        refresh_file(path, sizeof(path), i);
        snprintf(text, sizeof(text), "int f%d(void) { return %d; }\n", i, i);
        write_text_file(path, text);
        if (!refresh_set_mtime(path, 1000000000)) {
            return false;
        }
    }
    return refresh_index() && cbm_artifact_export(g_db, g_repo, "refresh-proj", 0) == 0;
}

static void refresh_edit(int i) {
    char path[1200];
    char text[64];
    refresh_file(path, sizeof(path), i);
    snprintf(text, sizeof(text), "int f%d(void) { return %d + 1; }\n", i, i);
    write_text_file(path, text);
}

static bool refresh_skipped(void) {
    return strstr(g_log_capture, "artifact.export_skipped") != NULL &&
           strstr(g_log_capture, "msg=artifact.export ") == NULL;
}

TEST(artifact_refresh_waits_for_enough_changes) {
    ASSERT_TRUE(refresh_setup());
    refresh_edit(0);
    ASSERT_TRUE(refresh_index());
    ASSERT_TRUE(refresh_skipped());
    ASSERT_NOT_NULL(strstr(g_log_capture, "min_changes=10"));
    /* Small updates add up: the run that brings the tenth change exports. */
    for (int i = 1; i < 9; i++) {
        refresh_edit(i);
    }
    ASSERT_TRUE(refresh_index());
    ASSERT_TRUE(refresh_skipped());
    refresh_edit(9);
    ASSERT_TRUE(refresh_index());
    ASSERT_FALSE(refresh_skipped());
    ASSERT_NOT_NULL(strstr(g_log_capture, "msg=artifact.export "));
    cleanup_dir(g_tmpdir);
    PASS();
}

static bool refresh_logged(const char *text) {
    return strstr(g_log_capture, text) != NULL;
}

/* Deleted files count as well. Documents: a deleted source file rebuilds the
 * index in full, and that exports without counting. */
TEST(artifact_refresh_counts_deleted_files) {
    enum { NOTES = 12 };
    ASSERT_TRUE(refresh_setup());
    char path[1200];
    for (int i = 0; i < NOTES; i++) {
        snprintf(path, sizeof(path), "%s/note%d.md", g_repo, i);
        write_text_file(path, "# Note\n\ntext\n");
        ASSERT_TRUE(refresh_set_mtime(path, 1000000000));
    }
    ASSERT_TRUE(refresh_index());
    ASSERT_FALSE(refresh_skipped());
    for (int i = 0; i < 10; i++) {
        snprintf(path, sizeof(path), "%s/note%d.md", g_repo, i);
        ASSERT_EQ(cbm_unlink(path), 0);
        if (i == 8) {
            ASSERT_TRUE(refresh_index());
            ASSERT_TRUE(refresh_skipped());
            ASSERT_TRUE(refresh_logged("changed=9 "));
        }
    }
    ASSERT_TRUE(refresh_index());
    ASSERT_FALSE(refresh_skipped());
    ASSERT_TRUE(refresh_logged("msg=artifact.export "));
    cleanup_dir(g_tmpdir);
    PASS();
}

/* The artifact carries the project's ADR: a new, a changed and a deleted one are
 * exported with the next update, and then it is left alone again. */
TEST(artifact_refresh_when_the_adr_changed) {
    ASSERT_TRUE(refresh_setup());
    static const char *const adrs[] = {"# One\n", "# Two\n", NULL};
    for (size_t i = 0; i < sizeof(adrs) / sizeof(adrs[0]); i++) {
        cbm_store_t *s = cbm_store_open_path(g_db);
        ASSERT_NOT_NULL(s);
        int rc = adrs[i] ? cbm_store_adr_store(s, "refresh-proj", adrs[i])
                         : cbm_store_adr_delete(s, "refresh-proj");
        cbm_store_close(s);
        ASSERT_EQ(rc, CBM_STORE_OK);
        ASSERT_TRUE(refresh_index());
        ASSERT_FALSE(refresh_skipped());
        ASSERT_TRUE(refresh_logged("msg=artifact.export "));
        ASSERT_TRUE(refresh_index());
        ASSERT_TRUE(refresh_skipped());
    }
    cleanup_dir(g_tmpdir);
    PASS();
}

/* A graph.db.zst that is not the one artifact.json describes, a pointer of Git LFS
 * for example, is written anew with the next update. */
TEST(artifact_refresh_when_the_file_is_damaged) {
    ASSERT_TRUE(refresh_setup());
    char path[1200];
    snprintf(path, sizeof(path), "%s/.codebase-memory/graph.db.zst", g_repo);
    write_text_file(path, "version https://git-lfs.github.com/spec/v1\n");
    ASSERT_TRUE(refresh_index());
    ASSERT_FALSE(refresh_skipped());
    ASSERT_TRUE(cbm_file_size(path) > 100);
    ASSERT_TRUE(refresh_index());
    ASSERT_TRUE(refresh_skipped());
    cleanup_dir(g_tmpdir);
    PASS();
}

/* A file saved while the run was still working is not in its graph: changes count
 * from the start of the run, not from the end of the export. */
TEST(artifact_refresh_counts_from_the_start_of_the_run) {
    ASSERT_TRUE(refresh_setup());
    time_t now = time(NULL);
    ASSERT_EQ(cbm_artifact_export_since(g_db, g_repo, "refresh-proj", CBM_ARTIFACT_FAST, now - 60),
              0);
    char path[1200];
    for (int i = 0; i < 10; i++) {
        refresh_edit(i);
        refresh_file(path, sizeof(path), i);
        ASSERT_TRUE(refresh_set_mtime(path, now - 30));
    }
    ASSERT_TRUE(refresh_index());
    ASSERT_FALSE(refresh_skipped());
    cleanup_dir(g_tmpdir);
    PASS();
}

TEST(artifact_refresh_limits_from_environment) {
    ASSERT_TRUE(refresh_setup());
    refresh_edit(0);
    cbm_setenv("CBM_ARTIFACT_EXPORT_MIN_CHANGES", "0", 1);
    bool every_run = refresh_index() && !refresh_skipped();
    cbm_unsetenv("CBM_ARTIFACT_EXPORT_MIN_CHANGES");
    cbm_setenv("CBM_ARTIFACT_EXPORT_MAX_AGE_S", "0", 1);
    bool aged = cbm_artifact_refresh_due(g_db, g_repo, "refresh-proj");
    cbm_unsetenv("CBM_ARTIFACT_EXPORT_MAX_AGE_S");
    ASSERT_TRUE(every_run);
    ASSERT_TRUE(aged);
    ASSERT_FALSE(cbm_artifact_refresh_due(g_db, g_repo, "refresh-proj"));
    cleanup_dir(g_tmpdir);
    PASS();
}

/* An artifact.json of an older version, a damaged one, or one from the future
 * never blocks a refresh. */
TEST(artifact_refresh_when_export_time_is_unusable) {
    ASSERT_TRUE(refresh_setup());
    char meta[1200];
    snprintf(meta, sizeof(meta), "%s/.codebase-memory/artifact.json", g_repo);
    static const char *const bad[] = {
        "{\"schema_version\": 2, \"indexed_at\": \"2026-01-01T00:00:00Z\"}",
        "{\"schema_version\": 2, \"exported_epoch\": 9223372036854775807, \"files\": 12}",
        "{\"schema_version\": 2, \"exported_epoch\": -5, \"files\": 12}",
        "not json",
    };
    for (size_t i = 0; i < sizeof(bad) / sizeof(bad[0]); i++) {
        write_text_file(meta, bad[i]);
        ASSERT_TRUE(cbm_artifact_refresh_due(g_db, g_repo, "refresh-proj"));
    }
    cleanup_dir(g_tmpdir);
    PASS();
}

SUITE(artifact) {
    RUN_TEST(artifact_fast_export_snapshots_live_wal_store);
    RUN_TEST(store_deep_integrity_detects_page_corruption);
    RUN_TEST(artifact_repo_path_shell_safe_accepts_plain_and_spaced);
    RUN_TEST(artifact_repo_path_shell_safe_rejects_injection);
    RUN_TEST(artifact_repo_path_shell_safe_rejects_cmd_metachars_on_windows);
    RUN_TEST(artifact_export_fast_roundtrip);
    RUN_TEST(artifact_export_roundtrip_keeps_adr);
    RUN_TEST(artifact_export_without_adr_does_not_resurrect_legacy_row);
    RUN_TEST(artifact_import_does_not_clobber_local_adr);
    RUN_TEST(artifact_import_restores_adr_when_local_absent);
    RUN_TEST(artifact_import_logs_failed_adr_restore);
    RUN_TEST(artifact_export_best_roundtrip);
    RUN_TEST(artifact_exists_check);
    RUN_TEST(artifact_commit_hash);
    RUN_TEST(artifact_schema_version_mismatch);
    RUN_TEST(artifact_import_missing);
    RUN_TEST(artifact_gitattributes_created);
    RUN_TEST(artifact_roundtrip_non_ascii_paths);
    RUN_TEST(artifact_export_rename_failure_logs_specific_error);
    RUN_TEST(pipeline_persistence_export_failure_returns_error);
    RUN_TEST(artifact_import_rejects_size_mismatch);
    RUN_TEST(artifact_export_keeps_existing_tmp_files);
    RUN_TEST(artifact_export_refuses_symlinked_artifact_dir);
    RUN_TEST(artifact_null_safety);
    RUN_TEST(artifact_export_marks_clean_basis);
    RUN_TEST(artifact_reconcile_restamps_unchanged);
    RUN_TEST(artifact_reconcile_skips_untracked_rows);
    RUN_TEST(artifact_reconcile_skips_untrusted_metadata);
    RUN_TEST(artifact_reconcile_skips_unknown_commit);
    RUN_TEST(artifact_reconcile_skips_non_hex_commit);
    RUN_TEST(artifact_reconcile_skips_without_git);
    RUN_TEST(artifact_reconcile_roundtrip_matches_incremental_and_export);
    RUN_TEST(artifact_reconcile_skips_non_regular_and_symlink_rows);
    RUN_TEST(artifact_refresh_waits_for_enough_changes);
    RUN_TEST(artifact_refresh_counts_deleted_files);
    RUN_TEST(artifact_refresh_when_the_adr_changed);
    RUN_TEST(artifact_refresh_when_the_file_is_damaged);
    RUN_TEST(artifact_refresh_counts_from_the_start_of_the_run);
    RUN_TEST(artifact_refresh_limits_from_environment);
    RUN_TEST(artifact_refresh_when_export_time_is_unusable);
}
