/* CLI-only, append-only evidence ledger. A dependency gates the batch result.
 * It never adds an axiom to another proof. Every accepted certificate is
 * checked against this run's request, including the actual source bytes. */
#include "verify/ledger.h"
#include "verify/api.h"
#include "verify/graph.h"
#include "store/immutable_uri.h"
#include "foundation/compat_fs.h"
#include "foundation/json_writer.h"
#include "foundation/sha256.h"
#include <sqlite3.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

enum {
    CLAIM_LIMIT = 64,
    ID_LIMIT = 64,
    RUN_LIMIT = 8 * 1024 * 1024,
    MANIFEST_LIMIT = 2 * 1024 * 1024,
    DB_LIMIT = 256 * 1024 * 1024
};

#define RUN_TABLE "CREATE TABLE hv_runs(run TEXT PRIMARY KEY,base TEXT,n INTEGER) WITHOUT ROWID"
#define CLAIM_TABLE                                                                     \
    "CREATE TABLE hv_claims(run TEXT,id TEXT,policy TEXT,trust TEXT,dependencies TEXT," \
    "verdict TEXT,certificate TEXT,PRIMARY KEY(run,id)) WITHOUT ROWID"

typedef struct {
    const char *id;
    yyjson_val *request, *deps;
    uint64_t needs, consumers, pending;
    unsigned depth;
    const char *blocked_by, *root_blocker;
    bool dirty, eligible;
} claim;

typedef struct {
    yyjson_mut_val *statuses, *unknown_by_status, *subjects, *changes;
    int proven, refuted, unknown, unreported_subjects;
    int replay_attempts, dependency_invalidations;
    int policy_drift, assumption_drift;
    unsigned dependency_visits, dependency_depth;
} scorecard;

typedef struct {
    const char *run, *base, *project, *claim_id;
    cbm_store_t *store;
    claim items[CLAIM_LIMIT];
    size_t count, bytes;
    sqlite3 *db;
    yyjson_mut_doc *out;
    yyjson_mut_val *rows, *removed;
    bool overlay, ephemeral, revision;
    const char *base_project, *base_generation;
    yyjson_mut_val *nodes, *edges;
    scorecard score;
    hv_graph_batch projections;
    int proven, blocked, replayed, exit_code;
    char *generation;
    const char *error;
} batch;

static bool eq(const char *a, const char *b) {
    return a && b && !strcmp(a, b);
}

static const char *str(yyjson_val *o, const char *key) {
    return yyjson_get_str(yyjson_obj_get(o, key));
}

static bool valid_id(const char *id) {
    return id && *id && strlen(id) <= ID_LIMIT &&
           !id[strspn(id, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._-")];
}

/* Check keys before lookup, including duplicate fields and decoded NULs. */
static bool fields(yyjson_val *o, const char *a, const char *b, const char *c, const char *extra) {
    if (!yyjson_is_obj(o) || yyjson_obj_size(o) > (a ? (extra ? 4 : 3) : 16))
        return false;
    size_t i, n;
    yyjson_val *k, *v;
    yyjson_obj_foreach(o, i, n, k, v) {
        const char *name = yyjson_get_str(k);
        if (!name || strlen(name) != yyjson_get_len(k) || yyjson_obj_get(o, name) != v)
            return false;
        if (a && !eq(name, a) && !eq(name, b) && !eq(name, c) && !eq(name, extra))
            return false;
        if (!a && !yyjson_is_str(v))
            return false;
        if (yyjson_is_str(v) && strlen(yyjson_get_str(v)) != yyjson_get_len(v))
            return false;
    }
    return true;
}

static int order(const void *a, const void *b) {
    const claim *left = a, *right = b;
    return strcmp(left->id, right->id);
}

static claim *lookup(batch *b, const char *id) {
    claim key = {.id = id};
    return bsearch(&key, b->items, b->count, sizeof(claim), order);
}

static bool dependencies(batch *b, claim *c) {
    if (!c->deps)
        return true;
    if (!yyjson_is_arr(c->deps) || yyjson_arr_size(c->deps) > CLAIM_LIMIT)
        return false;
    size_t i, n;
    yyjson_val *v;
    yyjson_arr_foreach(c->deps, i, n, v) {
        const char *name = yyjson_get_str(v);
        if (!valid_id(name) || strlen(name) != yyjson_get_len(v))
            return false;
        claim *d = lookup(b, name);
        if (!d)
            return false;
        uint64_t bit = UINT64_C(1) << (d - b->items);
        if (c->needs & bit)
            return false;
        c->needs |= bit;
        d->consumers |= UINT64_C(1) << (c - b->items);
    }
    return true;
}

/* Claim indices are sorted by ID. Visit the lowest set bit first to keep
 * dependency serialization, blocker selection and scheduling deterministic.
 * The caller always supplies a nonempty mask, including at the 64-claim limit. */
static size_t take_first(uint64_t *bits) {
    uint64_t mask = *bits;
    *bits &= mask - 1;
#if defined(__GNUC__) || defined(__clang__)
    return (size_t)__builtin_ctzll(mask);
#else
    size_t i = 0;
    while (!(mask & 1)) {
        mask >>= 1;
        i++;
    }
    return i;
#endif
}

static bool parse(batch *b, yyjson_val *root) {
    yyjson_val *overlay = yyjson_obj_get(root, "overlay");
    b->overlay = yyjson_is_true(overlay);
    if (!fields(root, "run", "base", "claims", "overlay") || (overlay && !yyjson_is_bool(overlay)))
        return false;
    b->run = str(root, "run");
    b->base = str(root, "base");
    yyjson_val *rows = yyjson_obj_get(root, "claims");
    if ((b->ephemeral && b->base) || !valid_id(b->run) ||
        (yyjson_obj_get(root, "base") && !valid_id(b->base)) || !yyjson_is_arr(rows) ||
        !yyjson_arr_size(rows) || yyjson_arr_size(rows) > CLAIM_LIMIT)
        return false;
    size_t i, n;
    yyjson_val *v;
    yyjson_arr_foreach(rows, i, n, v) {
        if (!fields(v, "id", "request", "depends_on", NULL))
            return false;
        claim *c = &b->items[b->count++];
        c->id = str(v, "id");
        c->deps = yyjson_obj_get(v, "depends_on");
        c->request = yyjson_obj_get(v, "request");
        if (!valid_id(c->id) || !fields(c->request, NULL, NULL, NULL, NULL) ||
            !eq(str(c->request, "action"), "check") || str(c->request, "certificate") ||
            yyjson_obj_get(c->request, "manifest") || yyjson_obj_get(c->request, "base_manifest") ||
            (str(c->request, "project") && !eq(str(c->request, "project"), b->project)))
            return false;
    }
    qsort(b->items, b->count, sizeof(claim), order);
    for (i = 0; i < b->count; i++) {
        if ((i && eq(b->items[i].id, b->items[i - 1].id)) || !dependencies(b, &b->items[i]))
            return false;
    }
    return true;
}

static bool exec_fixed(sqlite3 *db, const char *sql) {
    return sqlite3_exec(db, sql, NULL, NULL, NULL) == SQLITE_OK;
}

static const char *column(sqlite3_stmt *st, int n) {
    const char *s = (const char *)sqlite3_column_text(st, n);
    return s && (size_t)sqlite3_column_bytes(st, n) == strlen(s) ? s : NULL;
}

static bool integer(sqlite3 *db, const char *sql, int value) {
    sqlite3_stmt *st = NULL;
    bool ok = sqlite3_prepare_v2(db, sql, -1, &st, NULL) == SQLITE_OK &&
              sqlite3_step(st) == SQLITE_ROW && sqlite3_column_int(st, 0) == value &&
              sqlite3_step(st) == SQLITE_DONE;
    sqlite3_finalize(st);
    return ok;
}

static bool ledger_schema(sqlite3 *db) {
    sqlite3_stmt *st = NULL;
    bool ok = integer(db, "PRAGMA application_id", 0x48564c31) &&
              integer(db, "PRAGMA user_version", 1) && integer(db, "PRAGMA page_size", 4096) &&
              sqlite3_prepare_v2(db, "SELECT sql FROM sqlite_master ORDER BY name LIMIT 3", -1, &st,
                                 NULL) == SQLITE_OK &&
              sqlite3_step(st) == SQLITE_ROW && eq(column(st, 0), CLAIM_TABLE) &&
              sqlite3_step(st) == SQLITE_ROW && eq(column(st, 0), RUN_TABLE) &&
              sqlite3_step(st) == SQLITE_DONE;
    sqlite3_finalize(st);
    return ok;
}

static bool connect_db(sqlite3 **db, const char *path, int flags) {
    if (sqlite3_open_v2(path, db, flags | SQLITE_OPEN_NOFOLLOW, NULL) != SQLITE_OK)
        return false;
    sqlite3_limit(*db, SQLITE_LIMIT_ATTACHED, 0);
    sqlite3_limit(*db, SQLITE_LIMIT_LENGTH, MANIFEST_LIMIT);
    int enabled = 0;
    return sqlite3_db_config(*db, SQLITE_DBCONFIG_DEFENSIVE, 1, &enabled) == SQLITE_OK &&
           sqlite3_db_config(*db, SQLITE_DBCONFIG_TRUSTED_SCHEMA, 0, &enabled) == SQLITE_OK;
}

/* A writer may have exited after spilling pages but before COMMIT. SQLite
 * cannot roll back its hot journal through a read-only handle. Inspect only
 * the fixed schema on the main file in that case, never the claim contents.
 * SQLite itself recovers on the subsequent writable BEGIN, and the recovered
 * schema must pass the same checks before we read any claims. */
static bool probe_ledger(const char *real) {
    sqlite3 *ro = NULL;
    bool ok = connect_db(&ro, real, SQLITE_OPEN_READONLY) && ledger_schema(ro);
    bool interrupted = !ok && ro && sqlite3_extended_errcode(ro) == SQLITE_READONLY_ROLLBACK;
    sqlite3_close(ro);
    if (!interrupted)
        return ok;
#ifndef _WIN32
    /* The shared URI builder normalizes Windows separators. A literal
     * backslash on POSIX must never select a different database. */
    if (strchr(real, '\\'))
        return false;
#endif
    char uri[3 * 4096 + 64];
    if (!cbm_store_build_immutable_uri(real, uri, sizeof(uri)))
        return false;
    ro = NULL;
    ok = connect_db(&ro, uri, SQLITE_OPEN_READONLY | SQLITE_OPEN_URI) && ledger_schema(ro);
    sqlite3_close(ro);
    return ok;
}

/* Probe an existing file read-only before requesting write access. Recheck
 * the complete schema inside the transaction. New files are exclusive. */
static bool open_ledger(batch *b, const char *path, bool readonly) {
    if (!path || !*path || *path == ':' || !strncmp(path, "file:", 5) || !strncmp(path, "//", 2) ||
        !strncmp(path, "\\\\", 2))
        return false;
    cbm_path_info_t info = {0};
    int status = cbm_path_info_utf8(path, &info);
    bool create = status == CBM_PATH_INFO_ABSENT;
    if (create && readonly)
        return false;
    if (create) {
        FILE *f = cbm_fopen(path, "wbx");
        if (!f || fclose(f) != 0)
            return false;
        status = cbm_path_info_utf8(path, &info);
    }
    /* Resolve directory aliases such as macOS /tmp. Keep the final file
     * type check and NOFOLLOW on the canonical path on both opens. */
    char real[4096];
    if (status != CBM_PATH_INFO_OK || !info.is_regular || info.is_symlink ||
        (create ? info.size != 0 : info.size <= 0) || info.size > DB_LIMIT ||
        !cbm_canonical_path(path, real, sizeof(real)) || !strncmp(real, "\\\\", 2))
        return false;
    if (readonly)
        return connect_db(&b->db, real, SQLITE_OPEN_READONLY) && exec_fixed(b->db, "BEGIN") &&
               ledger_schema(b->db);
    if (!create && !probe_ledger(real))
        return false;
    if (!connect_db(&b->db, real, SQLITE_OPEN_READWRITE))
        return false;
    if (create && !integer(b->db, "PRAGMA page_count", 0))
        return false;
    if (create &&
        !exec_fixed(b->db, "PRAGMA page_size=4096;BEGIN IMMEDIATE;"
                           "PRAGMA application_id=0x48564c31;PRAGMA user_version=1;" RUN_TABLE
                           ";" CLAIM_TABLE ";COMMIT;"))
        return false;
    return exec_fixed(b->db, "BEGIN IMMEDIATE") && ledger_schema(b->db) &&
           integer(b->db, "PRAGMA max_page_count=65536", 65536);
}

static bool bind_text(sqlite3_stmt *st, int col, const char *text) {
    return sqlite3_bind_text(st, col, text, -1, SQLITE_TRANSIENT) == SQLITE_OK;
}

static bool begin_run(batch *b) {
    sqlite3_stmt *st = NULL;
    bool ok = sqlite3_prepare_v2(b->db, "INSERT INTO hv_runs VALUES(?,?,?)", -1, &st, NULL) ==
                  SQLITE_OK &&
              bind_text(st, 1, b->run) && bind_text(st, 2, b->base) &&
              sqlite3_bind_int(st, 3, (int)b->count) == SQLITE_OK &&
              sqlite3_step(st) == SQLITE_DONE;
    sqlite3_finalize(st);
    return ok;
}

static bool baseline(batch *b) {
    if (!b->base)
        return true;
    sqlite3_stmt *st = NULL;
    const char *sql =
        "SELECT id,n FROM hv_claims JOIN hv_runs USING(run) WHERE run=? ORDER BY id LIMIT 65";
    bool ok =
        sqlite3_prepare_v2(b->db, sql, -1, &st, NULL) == SQLITE_OK && bind_text(st, 1, b->base);
    int rc = 0, count = 0, expected = 0;
    while (ok && (rc = sqlite3_step(st)) == SQLITE_ROW) {
        const char *id = column(st, 0);
        expected = sqlite3_column_int(st, 1);
        count++;
        ok = valid_id(id) && count <= CLAIM_LIMIT;
        if (ok && !lookup(b, id)) {
            ok = yyjson_mut_arr_add_strcpy(b->out, b->removed, id);
            b->exit_code = 2;
        }
    }
    sqlite3_finalize(st);
    return ok && rc == SQLITE_DONE && expected > 0 && count == expected;
}

static void hash_part(cbm_sha256_ctx *ctx, const char *s) {
    if (!s)
        s = "";
    cbm_sha256_update(ctx, s, strlen(s) + 1);
}

static void digest(cbm_sha256_ctx *ctx, char *out) {
    uint8_t bytes[CBM_SHA256_DIGEST_LEN];
    cbm_sha256_final(ctx, bytes);
    cbm_sha256_hex(bytes, sizeof(bytes), out);
}

/* Each export reads one snapshot and returns one historical claim. Verify
 * the complete bounded run on every page, including rows after the cursor.
 * These are stored bytes. Only independent replay can certify a verdict. */
enum { CURSOR_SIZE = CBM_SHA256_HEX_LEN + 4 };

static void page_cursor(cbm_sha256_ctx state, int offset, char *out) {
    snprintf(out, CURSOR_SIZE, "%02d.", offset);
    hash_part(&state, out);
    digest(&state, out + 3);
}

static bool export_row(batch *b, sqlite3_stmt *st, cbm_sha256_ctx *hash, bool selected) {
    static const char *const keys[] = {
        "id", "policy", "trust", "dependencies", "stored_verdict", "certificate", "base"};
    yyjson_mut_val *page = yyjson_mut_doc_get_root(b->out);
    for (int i = 0; i < 7; ++i) {
        if ((i == 5 || i == 6) && sqlite3_column_type(st, i) == SQLITE_NULL) {
            hash_part(hash, "");
            continue;
        }
        const char *value = column(st, i);
        if (!value || sqlite3_column_type(st, i) != SQLITE_TEXT)
            return false;
        size_t n = strlen(value);
        if (((i == 0 || i == 6) && !valid_id(value)) ||
            ((i == 1 || i == 2) && n != CBM_SHA256_HEX_LEN) ||
            (i == 3 && n > CLAIM_LIMIT * (ID_LIMIT + 1)) ||
            (i == 4 && !eq(value, "PROVEN") && !eq(value, "DISPROVEN") && !eq(value, "UNKNOWN")))
            return false;
        if (i == 5) {
            if (!n || n > HV_PUBLIC_CERT_BYTES || n > RUN_LIMIT - b->bytes)
                return false;
            b->bytes += n;
        }
        hash_part(hash, value);
        if (selected && !yyjson_mut_obj_add_strcpy(b->out, page, keys[i], value))
            return false;
    }
    return true;
}

static int scan_export(batch *b, int offset, cbm_sha256_ctx *hash) {
    const char *sql = "SELECT id,policy,trust,dependencies,verdict,certificate,base,n "
                      "FROM hv_claims JOIN hv_runs USING(run) WHERE run=? ORDER BY id LIMIT 65";
    sqlite3_stmt *st = NULL;
    bool ok =
        sqlite3_prepare_v2(b->db, sql, -1, &st, NULL) == SQLITE_OK && bind_text(st, 1, b->run);
    int rc = 0, count = 0;
    sqlite3_int64 expected = 0;
    while (ok && (rc = sqlite3_step(st)) == SQLITE_ROW) {
        expected = sqlite3_column_int64(st, 7);
        ok = sqlite3_column_type(st, 7) == SQLITE_INTEGER && count < CLAIM_LIMIT &&
             export_row(b, st, hash, count == offset);
        ++count;
    }
    sqlite3_finalize(st);
    return ok && rc == SQLITE_DONE && count == expected && offset < count ? count : 0;
}

static char *export_page(batch *b, const char *path, yyjson_val *request) {
    b->run = str(request, "export");
    const char *cursor = str(request, "cursor");
    if (b->project || !fields(request, "export", "cursor", NULL, NULL) || !valid_id(b->run) ||
        (yyjson_obj_get(request, "cursor") &&
         (!cursor || strlen(cursor) != CURSOR_SIZE - 1 || strspn(cursor, "0123456789") != 2 ||
          cursor[2] != '.')))
        return NULL;
    int offset = cursor ? (cursor[0] - '0') * 10 + cursor[1] - '0' : 0;
    b->error = "missing_or_incomplete_export";
    yyjson_mut_val *page = yyjson_mut_obj(b->out);
    if (!page || !open_ledger(b, path, true))
        return NULL;
    yyjson_mut_doc_set_root(b->out, page);
    cbm_sha256_ctx hash;
    cbm_sha256_init(&hash);
    hash_part(&hash, "ledger-export-v1");
    hash_part(&hash, b->run);
    int total = scan_export(b, offset, &hash);
    if (!total)
        return NULL;
    char token[CURSOR_SIZE];
    page_cursor(hash, offset, token);
    if (cursor && (!offset || !eq(cursor, token))) {
        b->error = "stale_cursor";
        return NULL;
    }
    int remaining = total - offset - 1;
    page_cursor(hash, offset + 1, token);
    if (!yyjson_mut_obj_add_str(b->out, page, "run", b->run) ||
        !yyjson_mut_obj_add_bool(b->out, page, "verified", false) ||
        !yyjson_mut_obj_add_int(b->out, page, "total", total) ||
        !yyjson_mut_obj_add_int(b->out, page, "remaining", remaining) ||
        (remaining && !yyjson_mut_obj_add_str(b->out, page, "next_cursor", token)))
        return NULL;
    return yyjson_mut_write_opts(b->out, 0, cbm_json_writer_allocator(), NULL, NULL);
}

static void policy_hash(batch *b, claim *c, char *out) {
    static const char *const keys[] = {"language",   "symbol",  "file", "qualified_name",
                                       "requires",   "ensures", "rule", "edge_type",
                                       "from",       "to",      "via",  "protocol",
                                       "composition"};
    cbm_sha256_ctx hash;
    cbm_sha256_init(&hash);
    hash_part(&hash, b->revision ? "@paired-revision-v1" : b->project);
    for (size_t i = 0; i < sizeof(keys) / sizeof(*keys); i++) {
        const char *value = str(c->request, keys[i]);
        /* Paired indexes qualify identical names under different roots. Only
         * strip a complete root component. Tag absolute names separately so
         * an unrelated unqualified endpoint cannot collide with a suffix. */
        if (b->revision && value &&
            (eq(keys[i], "qualified_name") || eq(keys[i], "from") || eq(keys[i], "to") ||
             eq(keys[i], "via"))) {
            size_t n = strlen(b->project);
            bool local = !strncmp(value, b->project, n) && value[n] == '.';
            hash_part(&hash, local ? "@local" : "@absolute");
            if (local)
                value += n + 1;
        }
        if (!value && eq(keys[i], "requires"))
            value = "true";
        hash_part(&hash, value);
    }
    const char *stdlib = str(c->request, "assume_stdlib");
    if (stdlib) {
        hash_part(&hash, "@assume_stdlib");
        hash_part(&hash, stdlib);
    }
    const char *hint = str(c->request, "invariant");
    if (hint) {
        /* The tag cannot be a dependency ID. Older scalar policy hashes stay stable. */
        hash_part(&hash, "@invariant");
        hash_part(&hash, hint);
    }
    const char *scope = str(c->request, "scope");
    if (scope) {
        hash_part(&hash, "@scope");
        hash_part(&hash, scope);
    }
    const char *contract = str(c->request, "contract");
    if (contract) {
        hash_part(&hash, "@contract");
        hash_part(&hash, contract);
    }
    for (uint64_t ids = c->needs; ids;)
        hash_part(&hash, b->items[take_first(&ids)].id);
    digest(&hash, out);
}

static void trust_hash(yyjson_val *o, char *out) {
    cbm_sha256_ctx hash;
    cbm_sha256_init(&hash);
    hash_part(&hash, str(o, "subject"));
    size_t i, n;
    yyjson_val *parameter;
    yyjson_arr_foreach(yyjson_obj_get(o, "parameters"), i, n, parameter) {
        hash_part(&hash, yyjson_get_str(parameter));
    }
    hash_part(&hash, NULL);
    hash_part(&hash, str(o, "profile"));
    hash_part(&hash, str(o, "scope"));
    hash_part(&hash, str(o, "assumption"));
    digest(&hash, out);
}

typedef struct {
    char policy[CBM_SHA256_HEX_LEN + 1], trust[CBM_SHA256_HEX_LEN + 1];
    const char *before, *old_trust, *old_certificate;
    const char *verdict, *status, *change, *certificate;
    bool drift, blocked, replayed, invalidated;
} evaluation;

static yyjson_doc *verify_request(batch *b, claim *c, const char *certificate) {
    yyjson_mut_doc *d = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *req = yyjson_val_mut_copy(d, c->request);
    yyjson_mut_doc_set_root(d, req);
    bool ok = req != NULL;
    if (ok && certificate) {
        ok = yyjson_mut_obj_remove_key(req, "action") &&
             yyjson_mut_obj_add_str(d, req, "action", "replay") &&
             yyjson_mut_obj_add_str(d, req, "certificate", certificate);
    }
    char *args = ok ? yyjson_mut_write_opts(d, 0, cbm_json_writer_allocator(), NULL, NULL) : NULL;
    char *result = args ? hv_verify_member(b->store, b->project, args, &b->projections) : NULL;
    yyjson_doc *response = result ? yyjson_read(result, strlen(result), 0) : NULL;
    cbm_free(CBM_MEM_CLASS_OTHER, result);
    cbm_free(CBM_MEM_CLASS_OTHER, args);
    yyjson_mut_doc_free(d);
    return response;
}

static bool persist(batch *b, claim *c, const evaluation *e) {
    size_t size = e->certificate ? strlen(e->certificate) : 0;
    if (size > HV_PUBLIC_CERT_BYTES || b->bytes + size > RUN_LIMIT)
        return false;
    b->bytes += size;
    if (!b->db)
        return true;
    char deps[CLAIM_LIMIT * (ID_LIMIT + 1) + 1] = {0};
    size_t used = 0;
    for (uint64_t ids = c->needs; ids;) {
        const char *id = b->items[take_first(&ids)].id;
        if (used)
            deps[used++] = ',';
        size_t len = strlen(id);
        memcpy(deps + used, id, len);
        used += len;
    }
    sqlite3_stmt *st = NULL;
    bool ok = sqlite3_prepare_v2(b->db, "INSERT INTO hv_claims VALUES(?,?,?,?,?,?,?)", -1, &st,
                                 NULL) == SQLITE_OK &&
              bind_text(st, 1, b->run) && bind_text(st, 2, c->id) && bind_text(st, 3, e->policy) &&
              bind_text(st, 4, e->trust) && bind_text(st, 5, deps) &&
              bind_text(st, 6, e->verdict) && bind_text(st, 7, e->certificate) &&
              sqlite3_step(st) == SQLITE_DONE;
    sqlite3_finalize(st);
    return ok;
}

/* Only count accepted final results. Failed replay attempts are tracked
 * separately and never inflate the verdict or status totals. Copy the
 * key into the batch document, since verifier responses are short-lived. */
static bool tally(batch *b, yyjson_mut_val *map, const char *name) {
    if (!name || !*name || strlen(name) > ID_LIMIT)
        return false;
    yyjson_mut_val *value = yyjson_mut_obj_get(map, name);
    if (value)
        return yyjson_mut_set_uint(value, yyjson_mut_get_uint(value) + 1);
    return yyjson_mut_obj_add(map, yyjson_mut_strcpy(b->out, name), yyjson_mut_uint(b->out, 1));
}

static bool record_result(batch *b, const evaluation *e, yyjson_val *o) {
    scorecard *s = &b->score;
    const char *subject = str(o, "subject");
    s->proven += eq(e->verdict, "PROVEN");
    s->refuted += eq(e->verdict, "DISPROVEN");
    s->unknown += eq(e->verdict, "UNKNOWN");
    s->unreported_subjects += !subject;
    s->policy_drift += eq(e->change, "policy_drift");
    s->assumption_drift += eq(e->change, "assumption_drift");
    return tally(b, s->changes, e->change) && tally(b, s->statuses, e->status) &&
           (!subject || tally(b, s->subjects, subject)) &&
           (!eq(e->verdict, "UNKNOWN") || tally(b, s->unknown_by_status, e->status));
}

/* A decisive row must carry the limits of its claim. An eligible proof over a
 * graph with recorded gaps must not read like a statement about the source. */
static bool row_limits(batch *b, yyjson_mut_val *row, yyjson_val *o) {
    static const char *const keys[] = {"subject", "scope", "assumption"};
    for (size_t i = 0; i < sizeof(keys) / sizeof(*keys); i++) {
        const char *value = str(o, keys[i]);
        if (value && !yyjson_mut_obj_add_strcpy(b->out, row, keys[i], value))
            return false;
    }
    yyjson_val *coverage = yyjson_obj_get(o, "coverage");
    if (!coverage)
        return true;
    yyjson_mut_val *copy = yyjson_val_mut_copy(b->out, coverage);
    return copy && yyjson_mut_obj_add_val(b->out, row, "coverage", copy);
}

static bool report(batch *b, claim *c, evaluation *e, yyjson_val *o) {
    bool proven = eq(e->verdict, "PROVEN"), refuted = eq(e->verdict, "DISPROVEN");
    if (e->drift)
        e->change = "policy_drift";
    else if (e->old_trust && *e->old_trust && e->trust[0] && !eq(e->old_trust, e->trust)) {
        e->drift = true;
        e->change = "assumption_drift";
    } else if (e->blocked)
        e->change = "dependency_blocked";
    else if (!e->before)
        e->change = "added";
    else if (eq(e->before, "PROVEN"))
        e->change = proven ? "preserved" : refuted ? "regressed" : "lost_proof";
    else
        e->change = proven ? "recovered" : refuted ? "refuted" : "open";

    c->eligible = proven && !e->drift && !e->blocked;
    c->dirty = !e->replayed || !c->eligible;
    if (!c->eligible && !b->exit_code)
        b->exit_code = 2;
    if (refuted)
        b->exit_code = 1;
    b->proven += c->eligible;
    b->replayed += e->replayed;
    b->blocked += e->blocked;
    yyjson_mut_val *row = yyjson_mut_obj(b->out);
    const char *reason = str(o, "reason");
    return row && record_result(b, e, o) && yyjson_mut_arr_add_val(b->rows, row) &&
           yyjson_mut_obj_add_str(b->out, row, "id", c->id) &&
           yyjson_mut_obj_add_strcpy(b->out, row, "verdict", e->verdict) &&
           yyjson_mut_obj_add_strcpy(b->out, row, "status", e->status) &&
           yyjson_mut_obj_add_str(b->out, row, "change", e->change) &&
           (!e->before || !b->ephemeral ||
            yyjson_mut_obj_add_strcpy(b->out, row, "before", e->before)) &&
           yyjson_mut_obj_add_bool(b->out, row, "replayed", e->replayed) &&
           yyjson_mut_obj_add_bool(b->out, row, "eligible", c->eligible) &&
           (!c->blocked_by ||
            (yyjson_mut_obj_add_str(b->out, row, "blocked_by", c->blocked_by) &&
             yyjson_mut_obj_add_str(b->out, row, "root_blocker", c->root_blocker))) &&
           (!reason || yyjson_mut_obj_add_strcpy(b->out, row, "reason", reason)) &&
           (!str(o, "binding") ||
            yyjson_mut_obj_add_strcpy(b->out, row, "binding", str(o, "binding"))) &&
           (eq(e->verdict, "UNKNOWN") || row_limits(b, row, o));
}

/* A projection of live evaluations only. Never infer proof authority from a
 * stored verdict. IDs are local to the run and ':' is outside valid_id(). */
static bool overlay_node(batch *b, const claim *c, const char *role, const char *kind,
                         const char *value) {
    char id[ID_LIMIT + 32];
    snprintf(id, sizeof(id), "%s:%s", c->id, role);
    yyjson_mut_doc *d = b->out;
    yyjson_mut_val *node = yyjson_mut_arr_add_obj(d, b->nodes);
    return node && yyjson_mut_obj_add_strcpy(d, node, "id", id) &&
           yyjson_mut_obj_add_str(d, node, "kind", kind) &&
           yyjson_mut_obj_add_str(d, node, "statement", c->id) &&
           (!eq(role, "goal") || yyjson_mut_obj_add_bool(d, node, "eligible", c->eligible)) &&
           (!value || yyjson_mut_obj_add_strcpy(d, node, "value", value));
}

static bool overlay_edge(batch *b, const claim *c, const char *from, const char *type,
                         const claim *target, const char *to) {
    char src[ID_LIMIT + 32], dst[ID_LIMIT + 32];
    snprintf(src, sizeof(src), "%s:%s", c->id, from);
    snprintf(dst, sizeof(dst), "%s:%s", target->id, to);
    yyjson_mut_doc *d = b->out;
    yyjson_mut_val *edge = yyjson_mut_arr_add_obj(d, b->edges);
    return edge && yyjson_mut_obj_add_str(d, edge, "run", b->run) &&
           yyjson_mut_obj_add_str(d, edge, "statement", c->id) &&
           yyjson_mut_obj_add_strcpy(d, edge, "from", src) &&
           yyjson_mut_obj_add_str(d, edge, "type", type) &&
           yyjson_mut_obj_add_strcpy(d, edge, "to", dst);
}

static bool overlay_claim(batch *b, claim *c, const evaluation *e, yyjson_val *o) {
    if (!overlay_node(b, c, "contract", "Contract", e->policy) ||
        !overlay_node(b, c, "goal", "Obligation", e->verdict) ||
        !overlay_edge(b, c, "contract", "ENSURES", c, "goal"))
        return false;
    for (uint64_t ids = c->needs; ids;) {
        size_t i = take_first(&ids);
        if (!overlay_edge(b, c, "goal", "DEPENDS_ON", &b->items[i], "goal"))
            return false;
        if (e->invalidated && b->items[i].dirty &&
            !overlay_edge(b, c, "goal", "INVALIDATED_BY", &b->items[i], "goal"))
            return false;
    }
    if (eq(e->verdict, "UNKNOWN"))
        return true;
    const char *pre = str(c->request, "requires"), *inv = str(c->request, "invariant");
    const char *assumption = str(o, "assumption");
    if (pre && (!overlay_node(b, c, "pre", "Assumption", pre) ||
                !overlay_edge(b, c, "contract", "REQUIRES", c, "pre")))
        return false;
    if (inv && (!overlay_node(b, c, "invariant", "Invariant", inv) ||
                !overlay_edge(b, c, "goal", "REQUIRES", c, "invariant")))
        return false;
    if (assumption && (!overlay_node(b, c, "model", "Assumption", assumption) ||
                       !overlay_edge(b, c, "goal", "ASSUMES", c, "model")))
        return false;
    bool proof = eq(e->verdict, "PROVEN");
    return overlay_node(b, c, "evidence", proof ? "Proof" : "Counterexample", str(o, "binding")) &&
           overlay_edge(b, c, "goal", proof ? "PROVEN_BY" : "REFUTED_BY", c, "evidence");
}

/* The response document for each claim is freed after evaluation. Copy exactly
 * one selected result, including its original certificate or open reason. */
static bool selected_detail(batch *b, claim *c, yyjson_val *o) {
    if (!eq(c->id, b->claim_id))
        return true;
    yyjson_mut_val *detail =
        yyjson_mut_obj_add_obj(b->out, yyjson_mut_doc_get_root(b->out), "detail");
    yyjson_mut_val *result = yyjson_val_mut_copy(b->out, o);
    return detail && result && yyjson_mut_obj_add_str(b->out, detail, "id", c->id) &&
           yyjson_mut_obj_add_val(b->out, detail, "result", result);
}

static bool accept(batch *b, claim *c, evaluation *e, yyjson_val *o) {
    e->verdict = str(o, "verdict");
    e->status = str(o, "status");
    e->certificate = str(o, "certificate");
    if ((b->revision && eq(e->status, "stale")) || !e->status || eq(e->status, "input_error") ||
        eq(e->status, "checker_error") || eq(e->status, "invalid_evidence"))
        return false;
    if (eq(e->verdict, "PROVEN") || eq(e->verdict, "DISPROVEN")) {
        if (!eq(e->status, "current") || !e->certificate)
            return false;
        trust_hash(o, e->trust);
        const char *gen = str(o, "store_generation");
        if (!gen)
            gen = str(o, "generation");
        if (gen) {
            if (!b->generation)
                b->generation = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, gen);
            if (!eq(b->generation, gen))
                return false;
        }
    } else if (!eq(e->verdict, "UNKNOWN"))
        return false;
    return report(b, c, e, o) && selected_detail(b, c, o) &&
           (!b->overlay || overlay_claim(b, c, e, o)) && persist(b, c, e);
}

static bool evaluate(batch *b, claim *c, evaluation *e) {
    bool dirty = false;
    for (uint64_t ids = c->needs; ids;) {
        const claim *provider = &b->items[take_first(&ids)];
        if (!provider->eligible && !e->blocked) {
            e->blocked = true;
            c->blocked_by = provider->id;
            c->root_blocker = provider->root_blocker ? provider->root_blocker : provider->id;
        }
        dirty |= provider->dirty;
    }
    /* A stale binding or unusable cached artifact sends the candidate back
     * through ordinary verification, never through a cached verdict. */
    yyjson_doc *d = NULL;
    /* Dirty dependencies propagate through freshly checked descendants.
     * Count each skipped cache candidate once, excluding new claims, absent
     * certificates and policy edits that already preclude replay. */
    bool candidate = !b->revision && e->old_certificate && !e->drift;
    e->invalidated = candidate && dirty;
    if (e->invalidated)
        b->score.dependency_invalidations++;
    if (candidate && !dirty) {
        b->score.replay_attempts++;
        d = verify_request(b, c, e->old_certificate);
        yyjson_val *o = yyjson_doc_get_root(d);
        if (!eq(str(o, "status"), "current") || !yyjson_is_true(yyjson_obj_get(o, "replay"))) {
            yyjson_doc_free(d);
            d = NULL;
        } else
            e->replayed = true;
    }
    if (!d)
        d = verify_request(b, c, NULL);
    bool ok = d && accept(b, c, e, yyjson_doc_get_root(d));
    yyjson_doc_free(d);
    return ok;
}

static bool process(batch *b, claim *c) {
    evaluation e = {0};
    policy_hash(b, c, e.policy);
    if (!b->base)
        return evaluate(b, c, &e);
    sqlite3_stmt *st = NULL;
    const char *sql = "SELECT policy,trust,verdict,certificate FROM hv_claims WHERE run=? AND id=?";
    bool ok = sqlite3_prepare_v2(b->db, sql, -1, &st, NULL) == SQLITE_OK &&
              bind_text(st, 1, b->base) && bind_text(st, 2, c->id);
    int rc = ok ? sqlite3_step(st) : SQLITE_ERROR;
    if (rc == SQLITE_ROW) {
        e.drift = !eq(e.policy, column(st, 0));
        e.old_trust = column(st, 1);
        e.before = column(st, 2);
        e.old_certificate = column(st, 3);
        ok = e.old_trust && e.before;
    } else
        ok = rc == SQLITE_DONE;
    if (ok)
        ok = evaluate(b, c, &e);
    sqlite3_finalize(st);
    return ok;
}

/* Topological order, independent of manifest order. A cycle cannot create
 * its own evidence. Reject and roll back the entire run on no progress. */
static bool process_all(batch *b) {
    uint64_t ready = 0;
    for (size_t i = 0; i < b->count; i++) {
        b->items[i].pending = b->items[i].needs;
        if (!b->items[i].pending)
            ready |= UINT64_C(1) << i;
    }
    for (size_t n = 0; n < b->count; n++) {
        if (!ready) {
            b->error = "cyclic_dependency";
            return false;
        }
        size_t i = take_first(&ready);
        claim *provider = &b->items[i];
        if (!process(b, provider)) {
            b->error = "claim_rejected_or_storage_limit";
            return false;
        }
        for (uint64_t ids = provider->consumers; ids;) {
            size_t j = take_first(&ids);
            claim *consumer = &b->items[j];
            consumer->pending &= ~(UINT64_C(1) << i);
            if (!consumer->pending)
                ready |= UINT64_C(1) << j;
            if (consumer->depth <= provider->depth)
                consumer->depth = provider->depth + 1;
            if (consumer->depth > b->score.dependency_depth)
                b->score.dependency_depth = consumer->depth;
            b->score.dependency_visits++;
        }
    }
    return true;
}

/* Keep the legacy top-level proven count as the number of eligible proofs.
 * The scorecard separates raw verifier outcomes from gate eligibility. */
static bool publish_scorecard(batch *b, yyjson_mut_val *root) {
    const scorecard *s = &b->score;
    yyjson_mut_doc *d = b->out;
    yyjson_mut_val *o = yyjson_mut_obj_add_obj(d, root, "scorecard");
    return o && yyjson_mut_obj_add_uint(d, o, "requested", b->count) &&
           yyjson_mut_obj_add_int(d, o, "proven", s->proven) &&
           yyjson_mut_obj_add_int(d, o, "refuted", s->refuted) &&
           yyjson_mut_obj_add_int(d, o, "unknown", s->unknown) &&
           yyjson_mut_obj_add_val(d, o, "changes", s->changes) &&
           yyjson_mut_obj_add_val(d, o, "statuses", s->statuses) &&
           yyjson_mut_obj_add_val(d, o, "unknown_by_status", s->unknown_by_status) &&
           yyjson_mut_obj_add_val(d, o, "subjects", s->subjects) &&
           yyjson_mut_obj_add_int(d, o, "unreported_subjects", s->unreported_subjects) &&
           yyjson_mut_obj_add_uint(d, o, "evidence_bytes", b->bytes) &&
           yyjson_mut_obj_add_uint(d, o, "projection_loads", b->projections.loads) &&
           yyjson_mut_obj_add_uint(d, o, "projection_reuses", b->projections.reuses) &&
           yyjson_mut_obj_add_int(d, o, "replay_attempts", s->replay_attempts) &&
           yyjson_mut_obj_add_int(d, o, "replay_successes", b->replayed) &&
           yyjson_mut_obj_add_int(d, o, "dependency_invalidations", s->dependency_invalidations) &&
           yyjson_mut_obj_add_uint(d, o, "dependency_visits", s->dependency_visits) &&
           yyjson_mut_obj_add_uint(d, o, "dependency_depth", s->dependency_depth) &&
           yyjson_mut_obj_add_int(d, o, "policy_drift", s->policy_drift) &&
           yyjson_mut_obj_add_int(d, o, "assumption_drift", s->assumption_drift) &&
           yyjson_mut_obj_add_uint(d, o, "removed", yyjson_mut_arr_size(b->removed)) &&
           yyjson_mut_obj_add_int(d, o, "eligible", b->proven) &&
           yyjson_mut_obj_add_int(d, o, "ineligible", (int)b->count - b->proven) &&
           yyjson_mut_obj_add_int(d, o, "blocked", b->blocked);
}

static char *execute(batch *b, const char *path) {
    yyjson_mut_val *root = yyjson_mut_obj(b->out);
    yyjson_mut_doc_set_root(b->out, root);
    yyjson_mut_val *graph = NULL;
    if (b->overlay) {
        graph = yyjson_mut_obj_add_obj(b->out, root, "overlay");
        if (!graph || !yyjson_mut_obj_add_str(b->out, graph, "run", b->run))
            return NULL;
        b->nodes = yyjson_mut_obj_add_arr(b->out, graph, "nodes");
        b->edges = yyjson_mut_obj_add_arr(b->out, graph, "edges");
        if (!b->nodes || !b->edges)
            return NULL;
    }
    b->rows = yyjson_mut_obj_add_arr(b->out, root, "claims");
    b->removed = yyjson_mut_obj_add_arr(b->out, root, "removed");
    b->score.changes = yyjson_mut_obj(b->out);
    b->score.statuses = yyjson_mut_obj(b->out);
    b->score.unknown_by_status = yyjson_mut_obj(b->out);
    b->score.subjects = yyjson_mut_obj(b->out);
    b->error = "ledger_unavailable_or_incompatible";
    if (!b->rows || !b->removed || !b->score.changes || !b->score.statuses ||
        !b->score.unknown_by_status || !b->score.subjects ||
        (!b->ephemeral && !open_ledger(b, path, false)))
        return NULL;
    b->error = "missing_or_incomplete_base";
    if (!baseline(b))
        return NULL;
    b->error = "run_exists_or_write_failed";
    bool complete = (!b->db || begin_run(b)) && process_all(b);
    if (!hv_graph_release(&b->projections) || !complete)
        return NULL;
    b->error = "publication_failed";
    if (b->base_project &&
        (!yyjson_mut_obj_add_str(b->out, root, "base_project", b->base_project) ||
         !yyjson_mut_obj_add_str(b->out, root, "project", b->project) ||
         !yyjson_mut_obj_add_str(b->out, root, "base_generation", b->base_generation)))
        return NULL;
    if (b->ephemeral && !yyjson_mut_obj_add_bool(b->out, root, "ephemeral", true))
        return NULL;
    if (graph && b->base && !yyjson_mut_obj_add_str(b->out, graph, "base", b->base))
        return NULL;
    if (graph && b->project && !yyjson_mut_obj_add_str(b->out, graph, "project", b->project))
        return NULL;
    if (graph && b->generation &&
        !yyjson_mut_obj_add_str(b->out, graph, "generation", b->generation))
        return NULL;
    if (!yyjson_mut_obj_add_str(b->out, root, "run", b->run) ||
        (b->base && !yyjson_mut_obj_add_str(b->out, root, "base", b->base)) ||
        (b->generation && !yyjson_mut_obj_add_str(b->out, root, "generation", b->generation)) ||
        !yyjson_mut_obj_add_int(b->out, root, "proven", b->proven) ||
        !yyjson_mut_obj_add_int(b->out, root, "blocked", b->blocked) ||
        !yyjson_mut_obj_add_int(b->out, root, "replayed", b->replayed) ||
        !yyjson_mut_obj_add_int(b->out, root, "exit_code", b->exit_code) ||
        !publish_scorecard(b, root))
        return NULL;
    char *out = yyjson_mut_write_opts(b->out, 0, cbm_json_writer_allocator(), NULL, NULL);
    if (out && !b->ephemeral && !exec_fixed(b->db, "COMMIT")) {
        cbm_free(CBM_MEM_CLASS_OTHER, out);
        return NULL;
    }
    return out;
}

/* A comparison has one private connection for the duration of this call.
 * No filename or database identifier is derived from either manifest. */
static bool pin_revision(batch *b) {
    char gen[64];
    if (cbm_store_generation(b->store, gen, sizeof(gen)) != CBM_STORE_OK || eq(gen, "legacy"))
        return false;
    for (size_t i = 0; i < b->count; i++) {
        yyjson_val *request = b->items[i].request;
        if (!eq(str(request, "expected_generation"), gen) ||
            (!str(request, "rule") && !str(request, "file")))
            return false;
    }
    b->generation = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, gen);
    return b->generation != NULL;
}

static bool live_baseline(batch *b, yyjson_val *root, cbm_store_t *store, const char *project) {
    batch prior = {.store = store,
                   .project = project,
                   .revision = b->revision,
                   .ephemeral = true,
                   .error = "invalid_baseline"};
    if (!parse(&prior, root) || eq(prior.run, b->run)) {
        b->error = prior.error;
        return false;
    }
    b->error = "baseline_unavailable";
    if (!connect_db(&b->db,
                    ":memory:", SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MEMORY) ||
        !exec_fixed(b->db, "PRAGMA temp_store=MEMORY;" RUN_TABLE ";" CLAIM_TABLE))
        return false;
    prior.db = b->db;
    prior.overlay = false;
    prior.out = yyjson_mut_doc_new(NULL);
    char *result =
        prior.out && (!prior.revision || pin_revision(&prior)) ? execute(&prior, NULL) : NULL;
    bool ok = result != NULL;
    cbm_free(CBM_MEM_CLASS_OTHER, result);
    yyjson_mut_doc_free(prior.out);
    if (ok) {
        b->base = prior.run;
        if (b->revision) {
            b->base_project = project;
            b->base_generation = prior.generation;
        } else
            b->generation = prior.generation;
    } else {
        b->error = prior.error;
        cbm_free(CBM_MEM_CLASS_OTHER, prior.generation);
    }
    return ok;
}

char *hv_live_batch(cbm_store_t *store, const char *project, const char *manifest, const char *base,
                    const char *claim_id, const char **error) {
    batch b = {.store = store,
               .project = project,
               .claim_id = claim_id,
               .ephemeral = true,
               .error = "invalid_manifest_or_dependency"};
    size_t n = manifest ? strlen(manifest) : 0;
    yyjson_doc *input = n && n <= MANIFEST_LIMIT ? yyjson_read(manifest, n, 0) : NULL;
    yyjson_doc *prior = base ? yyjson_read(base, strlen(base), 0) : NULL;
    b.out = yyjson_mut_doc_new(NULL);
    char *out = NULL;
    if (input && b.out && parse(&b, yyjson_doc_get_root(input)) &&
        (!claim_id || (valid_id(claim_id) && lookup(&b, claim_id))) &&
        (!base || (prior && live_baseline(&b, yyjson_doc_get_root(prior), store, project))))
        out = execute(&b, NULL);
    *error = b.error;
    sqlite3_close(b.db);
    yyjson_mut_doc_free(b.out);
    yyjson_doc_free(input);
    yyjson_doc_free(prior);
    cbm_free(CBM_MEM_CLASS_OTHER, b.generation);
    return out;
}

char *hv_compare_revisions(cbm_store_t *base_store, const char *base_project, const char *base,
                           cbm_store_t *store, const char *project, const char *manifest,
                           int *exit_code) {
    *exit_code = 3;
    if (!base_store || !store || !base_project || !project || eq(base_project, project) || !base ||
        !manifest || strlen(base) > MANIFEST_LIMIT || strlen(manifest) > MANIFEST_LIMIT)
        return NULL;
    batch b = {.store = store, .project = project, .ephemeral = true, .revision = true};
    yyjson_doc *input = yyjson_read(manifest, strlen(manifest), 0);
    yyjson_doc *prior = yyjson_read(base, strlen(base), 0);
    b.out = yyjson_mut_doc_new(NULL);
    char *out = NULL;
    if (input && prior && b.out && parse(&b, yyjson_doc_get_root(input)) && pin_revision(&b) &&
        live_baseline(&b, yyjson_doc_get_root(prior), base_store, base_project))
        out = execute(&b, NULL);
    if (out)
        *exit_code = b.exit_code;
    sqlite3_close(b.db);
    yyjson_mut_doc_free(b.out);
    yyjson_doc_free(input);
    yyjson_doc_free(prior);
    cbm_free(CBM_MEM_CLASS_OTHER, b.generation);
    cbm_free(CBM_MEM_CLASS_OTHER, (void *)b.base_generation);
    return out;
}

char *hv_ledger_run(const char *path, const char *manifest, cbm_store_t *store, const char *project,
                    int *exit_code) {
    batch b = {.store = store, .project = project, .error = "invalid_manifest_or_dependency"};
    size_t n = manifest ? strlen(manifest) : 0;
    yyjson_doc *input = n && n <= MANIFEST_LIMIT ? yyjson_read(manifest, n, 0) : NULL;
    b.out = yyjson_mut_doc_new(NULL);
    char *out = NULL;
    if (input && b.out && yyjson_obj_get(yyjson_doc_get_root(input), "export"))
        out = export_page(&b, path, yyjson_doc_get_root(input));
    else if (input && b.out && parse(&b, yyjson_doc_get_root(input)))
        out = execute(&b, path);
    if (b.db && !sqlite3_get_autocommit(b.db))
        exec_fixed(b.db, "ROLLBACK");
    sqlite3_close(b.db);
    yyjson_mut_doc_free(b.out);
    yyjson_doc_free(input);
    cbm_free(CBM_MEM_CLASS_OTHER, b.generation);
    if (exit_code)
        *exit_code = out ? b.exit_code : 3;
    if (!out) {
        char error[128];
        snprintf(error, sizeof(error), "{\"error\":\"%s\",\"exit_code\":3}", b.error);
        out = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, error);
    }
    return out;
}
