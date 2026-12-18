/*
 * test_ts_typed_calls.c — TypeScript CALLS and OVERRIDE edges across files through
 * the whole pipeline (definitions -> cross-file LSP -> calls pass -> semantic
 * passes) at members declared without a body (an interface method signature,
 * an abstract method): they get a Method node under their container, so a call
 * through a receiver of that type has its declared member to bind to, while the
 * same call on the implementing class still binds the class's own method, and
 * the implementing member OVERRIDEs the declaration.
 * Every target has a same-named method in an unrelated class (Decoy), so a
 * name-only guess shows up as an edge to Decoy.
 *
 * The fixture runs on the sequential passes (one worker) and, padded past the
 * parallel threshold, on the parallel ones (four workers); both must agree on
 * every edge. A full index and an incremental one after an edit that only adds
 * such a signature must agree too.
 */
#include "../src/foundation/compat.h"
#include "test_framework.h"
#include "test_helpers.h"
#include "pipeline/pipeline.h"
#include "pipeline/pipeline_internal.h"
#include "pipeline/pass_lsp_cross.h"
#include "store/store.h"
#include "sqlite3.h"

#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* ── Fixture ─────────────────────────────────────────────────────── */

/* run() has an overload signature before its implementation (line 3). */
static const char *const TT_SVC = "export class Svc {\n"
                                  "  run(): number;\n"
                                  "  run(n?: number): number { return n ?? 1; }\n"
                                  "  stop(): void {}\n"
                                  "}\n";

/* Probe.probeOnly: a name no other definition carries. */
static const char *const TT_PORT = "export interface Port {\n"
                                   "  send(m: string): void;\n"
                                   "}\n"
                                   "export abstract class Shape {\n"
                                   "  abstract area(): number;\n"
                                   "  describe(): string { return ''; }\n"
                                   "}\n"
                                   "export interface Probe { probeOnly(): void; }\n";

/* The same file after an edit that only adds one member signature. */
static const char *const TT_PORT_WITH_CLOSE = "export interface Port {\n"
                                              "  send(m: string): void;\n"
                                              "  close(): void;\n"
                                              "}\n"
                                              "export abstract class Shape {\n"
                                              "  abstract area(): number;\n"
                                              "  describe(): string { return ''; }\n"
                                              "}\n"
                                              "export interface Probe { probeOnly(): void; }\n";

static const char *const TT_IMPL = "import { Port, Shape } from './port';\n"
                                   "export class Adapter implements Port {\n"
                                   "  send(m: string): void {}\n"
                                   "  onDone = (ok: boolean): void => {};\n"
                                   "  close(): void {}\n"
                                   "}\n"
                                   "export class Square extends Shape {\n"
                                   "  area(): number { return 1; }\n"
                                   "}\n"
                                   "export class Relay extends Adapter implements Port {}\n";

/* Every method name of the fixture, on a class nothing is typed as. */
static const char *const TT_DECOY = "export class Decoy {\n"
                                    "  run(): number { return 0; }\n"
                                    "  stop(): void {}\n"
                                    "  send(m: string): void {}\n"
                                    "  onDone(ok: boolean): void {}\n"
                                    "  close(): void {}\n"
                                    "  area(): number { return 0; }\n"
                                    "  handle(x: number): void {}\n"
                                    "}\n";

/* probeOnly() names nothing in scope; the only definition with that name is an
 * interface member, which a call without a receiver cannot reach. */
static const char *const TT_USE = "import { Port, Shape } from './port';\n"
                                  "import { Adapter, Square, Relay } from './impl';\n"
                                  "\n"
                                  "export function viaPort(p: Port): void { p.send('x'); }\n"
                                  "export function viaClose(p: Port): void { p.close(); }\n"
                                  "export function viaAdapter(a: Adapter): void { a.send('x'); }\n"
                                  "export function viaShape(s: Shape): void { s.area(); }\n"
                                  "export function viaSquare(q: Square): void { q.area(); }\n"
                                  "export function viaRelay(r: Relay): void { r.send('x'); }\n"
                                  "export function bareProbe(): void { probeOnly(); }\n";

/* A static method with overload signatures, called from a subclass's
 * constructor through an import spelled with `.js`, which only the name
 * resolver binds (HttpError.makeBody). The overload signatures
 * share the implementation's qualified name, which must stay in the
 * short-name index. */
static const char *const TT_EXC_HTTP = "export class HttpError {\n"
                                       "  constructor(body: string) {}\n"
                                       "  static makeBody(a: string): string;\n"
                                       "  static makeBody(a: number): string;\n"
                                       "  static makeBody(a: any): string { return ''; }\n"
                                       "}\n";
static const char *const TT_EXC_USE = "import { HttpError } from './http.error.js';\n"
                                      "export class GatewayError extends HttpError {\n"
                                      "  constructor() {\n"
                                      "    super(HttpError.makeBody('x'));\n"
                                      "  }\n"
                                      "}\n";

static void tt_write_fixture(const char *repo, int filler) {
    th_write_file(TH_PATH(repo, "src/svc.ts"), TT_SVC);
    th_write_file(TH_PATH(repo, "src/exc/http.error.ts"), TT_EXC_HTTP);
    th_write_file(TH_PATH(repo, "src/exc/bad.error.ts"), TT_EXC_USE);
    th_write_file(TH_PATH(repo, "src/port.ts"), TT_PORT_WITH_CLOSE);
    th_write_file(TH_PATH(repo, "src/impl.ts"), TT_IMPL);
    th_write_file(TH_PATH(repo, "src/decoy.ts"), TT_DECOY);
    th_write_file(TH_PATH(repo, "src/use.ts"), TT_USE);
    for (int i = 0; i < filler; i++) {
        char rel[64];
        char body[160];
        snprintf(rel, sizeof(rel), "src/fill/fill%02d.ts", i);
        snprintf(body, sizeof(body), "export function value%02d(): number { return %d; }\n", i, i);
        th_write_file(TH_PATH(repo, rel), body);
    }
}

/* ── Index and read back ─────────────────────────────────────────── */

/* Index `repo` into `db` with `workers` workers (CBM_WORKERS, restored after).
 * A second call on the same database takes the incremental route. When
 * `migrated` is not NULL it is set to whether that run rebuilt the database in
 * full because an older semantic index version wrote it
 * (CBM_SEMANTIC_INDEX_VERSION: the forced full route). */
static int tt_index_ex(const char *repo, const char *db, const char *workers, bool *migrated) {
    const char *saved = getenv("CBM_WORKERS");
    char *saved_copy = saved ? strdup(saved) : NULL;
    if (workers) {
        cbm_setenv("CBM_WORKERS", workers, 1);
    }
    cbm_pipeline_t *p = cbm_pipeline_new(repo, db, CBM_MODE_FULL);
    int rc = p ? cbm_pipeline_run(p) : -1;
    if (migrated) {
        *migrated =
            p && cbm_pipeline_incremental_test_last_route() == CBM_INCREMENTAL_ROUTE_FORCED_FULL;
    }
    if (p) {
        cbm_pipeline_free(p);
    }
    if (saved_copy) {
        cbm_setenv("CBM_WORKERS", saved_copy, 1);
        free(saved_copy);
    } else {
        cbm_unsetenv("CBM_WORKERS");
    }
    return rc;
}

static int tt_index(const char *repo, const char *db, const char *workers) {
    return tt_index_ex(repo, db, workers, NULL);
}

static void tt_unlink_db(const char *db) {
    char side[600];
    unlink(db);
    snprintf(side, sizeof(side), "%s-wal", db);
    unlink(side);
    snprintf(side, sizeof(side), "%s-shm", db);
    unlink(side);
}

/* Lines a query returns (first column), each followed by '\n'. Caller frees.
 * `bind` is bound to ?1 when not NULL. */
static char *tt_lines(const char *db, const char *sql, const char *bind) {
    sqlite3 *h = NULL;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) {
        sqlite3_close(h);
        return NULL;
    }
    size_t cap = 4096;
    size_t len = 0;
    char *buf = malloc(cap);
    if (!buf) {
        sqlite3_close(h);
        return NULL;
    }
    buf[0] = '\0';
    sqlite3_stmt *st = NULL;
    if (sqlite3_prepare_v2(h, sql, -1, &st, NULL) == SQLITE_OK) {
        if (bind) {
            sqlite3_bind_text(st, 1, bind, -1, SQLITE_TRANSIENT);
        }
        while (sqlite3_step(st) == SQLITE_ROW) {
            const char *line = (const char *)sqlite3_column_text(st, 0);
            size_t l = line ? strlen(line) : 0;
            if (len + l + 2 > cap) {
                cap = (len + l + 2) * 2;
                char *grown = realloc(buf, cap);
                if (!grown) {
                    break;
                }
                buf = grown;
            }
            if (l) {
                memcpy(buf + len, line, l);
            }
            len += l;
            buf[len++] = '\n';
            buf[len] = '\0';
        }
    }
    sqlite3_finalize(st);
    sqlite3_close(h);
    return buf;
}

/* Targets (qualified name past the `src.` module root, and strategy) of the
 * CALLS edges whose source is `source` — a function's name, or
 * `module:<rel>` for the Module node of a file — and whose callee text ends
 * in `.leaf` or is `leaf`. */
static char *tt_targets(const char *db, const char *source, const char *leaf) {
    char sql[1024];
    const bool module = strncmp(source, "module:", 7) == 0;
    const bool file = strncmp(source, "file:", 5) == 0;
    snprintf(sql, sizeof(sql),
             "SELECT substr(t.qualified_name, instr(t.qualified_name, '.src.') + 1) || '|' || "
             "coalesce(json_extract(e.properties,'$.strategy'),'') FROM edges e "
             "JOIN nodes s ON s.id = e.source_id JOIN nodes t ON t.id = e.target_id "
             "WHERE e.type = 'CALLS' AND %s AND (json_extract(e.properties,'$.callee') = '%s' "
             "OR json_extract(e.properties,'$.callee') LIKE '%%.%s') ORDER BY 1",
             module ? "s.label = 'Module' AND s.file_path = ?1"
             : file ? "s.label = 'File' AND s.file_path = ?1"
                    : "s.name = ?1",
             leaf, leaf);
    return tt_lines(db, sql, module ? source + 7 : file ? source + 5 : source);
}

/* Exactly one CALLS edge from `source` for `leaf`, to `want` (a qualified name
 * past the module root, e.g. "src.port.Port.send"), bound by a strategy that
 * starts with `strategy` ("lsp_" for any type-aware one). */
static int tt_expect_by(const char *db, const char *source, const char *leaf, const char *want,
                        const char *strategy) {
    char *got = tt_targets(db, source, leaf);
    int ok = 0;
    if (got) {
        size_t wlen = strlen(want);
        const char *nl = strchr(got, '\n');
        ok = nl && nl[1] == '\0' && strncmp(got, want, wlen) == 0 && got[wlen] == '|' &&
             strncmp(got + wlen + 1, strategy, strlen(strategy)) == 0;
    }
    if (!ok) {
        printf("\n  %s -> %s: want one edge to %s by %s*, have:\n%s", source, leaf, want, strategy,
               got && got[0] ? got : "(none)\n");
    }
    free(got);
    return ok;
}

/* The same, bound by the type-aware resolver: a name guess that happens to
 * land on the right target does not count. */
static int tt_expect(const char *db, const char *source, const char *leaf, const char *want) {
    return tt_expect_by(db, source, leaf, want, "lsp_");
}

/* No CALLS edge at all from `source` for `leaf`. */
static int tt_expect_none(const char *db, const char *source, const char *leaf) {
    char *got = tt_targets(db, source, leaf);
    int ok = got && got[0] == '\0';
    if (!ok) {
        printf("\n  %s -> %s: want no edge, have:\n%s", source, leaf, got ? got : "(null)\n");
    }
    free(got);
    return ok;
}

/* One node labelled `label` with this qualified name (past the module root),
 * and one `edge` from `from` to it (both past the module root). */
static int tt_expect_member(const char *db, const char *qn, const char *label, const char *edge,
                            const char *from) {
    char sql[1024];
    snprintf(sql, sizeof(sql),
             "SELECT n.label || '|' || (SELECT count(*) FROM edges e JOIN nodes s ON "
             "s.id = e.source_id WHERE e.target_id = n.id AND e.type = '%s' AND "
             "s.qualified_name LIKE '%%.' || '%s') FROM nodes n WHERE n.qualified_name LIKE "
             "'%%.' || ?1",
             edge, from);
    char *got = tt_lines(db, sql, qn);
    char want[128];
    snprintf(want, sizeof(want), "%s|1\n", label);
    int ok = got && strcmp(got, want) == 0;
    if (!ok) {
        printf("\n  node %s: want one %s with a %s from %s, have:\n%s", qn, label, edge, from,
               got && got[0] ? got : "(none)\n");
    }
    free(got);
    return ok;
}

/* The graph state two indexes of one tree must agree on: definitions with
 * their spans, CALLS edges with callee text, strategy and line, and the
 * member and override edges. Project prefixes are dropped. Caller frees. */
static char *tt_state(const char *db) {
    return tt_lines(
        db,
        "SELECT x FROM (SELECT 'N ' || label || ' ' || substr(qualified_name, "
        "instr(qualified_name, '.src.') + 1) || ' ' || file_path || ':' || start_line || '-' || "
        "end_line AS x FROM nodes WHERE label IN ('Function','Method','Class','Interface','Type') "
        "AND file_path NOT LIKE 'src/fill/%' "
        "UNION ALL SELECT 'E ' || e.type || ' ' || "
        "CASE WHEN s.label IN ('File','Module') THEN lower(s.label) || ':' || s.file_path ELSE "
        "substr(s.qualified_name, instr(s.qualified_name, '.src.') + 1) END || ' -> ' || "
        "substr(t.qualified_name, instr(t.qualified_name, '.src.') + 1) || ' ' || "
        "CASE WHEN e.type = 'CALLS' THEN coalesce(json_extract(e.properties,'$.callee'),'') || "
        "' ' || coalesce(json_extract(e.properties,'$.strategy'),'') || ' ' || "
        "coalesce(json_extract(e.properties,'$.line'),'') ELSE '' END AS x FROM edges e "
        "JOIN nodes s ON s.id = e.source_id JOIN nodes t ON t.id = e.target_id "
        "WHERE e.type IN ('CALLS','DEFINES_METHOD','OVERRIDE','IMPLEMENTS','INHERITS') "
        "AND s.file_path NOT LIKE 'src/fill/%') ORDER BY 1",
        NULL);
}

/* ── Checks ──────────────────────────────────────────────────────── */

/* Exactly one node with this qualified name (past the module root), and it has
 * this label. */
static int tt_expect_label(const char *db, const char *qn, const char *label) {
    char *got = tt_lines(db, "SELECT label FROM nodes WHERE qualified_name LIKE '%.' || ?1", qn);
    char want[64];
    snprintf(want, sizeof(want), "%s\n", label);
    int ok = got && strcmp(got, want) == 0;
    if (!ok) {
        printf("\n  node %s: want one %s, have:\n%s", qn, label, got && got[0] ? got : "(none)\n");
    }
    free(got);
    return ok;
}

static int tt_expect_unresolved(const char *db, const char *rel, const char *source,
                                const char *leaf);

static int tt_check(const char *db) {
    int ok = 1;
    /* A receiver typed by an interface or an abstract class binds the declared
     * member... */
    ok &= tt_expect(db, "viaPort", "send", "src.port.Port.send");
    ok &= tt_expect(db, "viaClose", "close", "src.port.Port.close");
    ok &= tt_expect(db, "viaShape", "area", "src.port.Shape.area");
    /* ...and one typed by the implementing class keeps the class's method. */
    ok &= tt_expect(db, "viaAdapter", "send", "src.impl.Adapter.send");
    ok &= tt_expect(db, "viaSquare", "area", "src.impl.Square.area");
    /* A class that inherits the implementation and also names the interface
     * binds the inherited implementation, not the declaration. */
    ok &= tt_expect(db, "viaRelay", "send", "src.impl.Adapter.send");
    /* A member without a body is reached through its owner's type only: a
     * bare call of its name is no call to it. */
    ok &= tt_expect_none(db, "bareProbe", "probeOnly");
    ok &= tt_expect_unresolved(db, "src/use.ts", "bareProbe", "probeOnly");
    /* A class's overload signatures share their implementation's node and leave
     * it findable: the call through the named import (spelled with `.js`) keeps
     * its one edge to the static method. */
    ok &= tt_expect_by(db, "constructor", "makeBody", "src.exc.http.error.HttpError.makeBody", "");
    /* The declared members are methods of their container, and the
     * implementations override them, as for any declared method. */
    ok &= tt_expect_member(db, "src.port.Port.send", "Method", "DEFINES_METHOD", "src.port.Port");
    ok &= tt_expect_member(db, "src.port.Shape.area", "Method", "DEFINES_METHOD", "src.port.Shape");
    ok &= tt_expect_member(db, "src.port.Port.send", "Method", "OVERRIDE", "src.impl.Adapter.send");
    ok &= tt_expect_member(db, "src.port.Shape.area", "Method", "OVERRIDE", "src.impl.Square.area");
    /* An overload signature before the implementation leaves the method's
     * node, and with it every call inside the body, on the implementation. */
    char *span = tt_lines(db,
                          "SELECT start_line || '-' || end_line FROM nodes WHERE label = 'Method' "
                          "AND qualified_name LIKE '%.src.svc.Svc.run'",
                          NULL);
    if (!span || strcmp(span, "3-3\n") != 0) {
        printf("\n  node src.svc.Svc.run: want one Method on 3-3, have:\n%s",
               span && span[0] ? span : "(none)\n");
        ok = 0;
    }
    free(span);
    return ok;
}

typedef struct {
    char tmp[256];
    char repo[512];
    char db[512];
} tt_dirs_t;

static int tt_dirs(tt_dirs_t *d, const char *db_name) {
    memset(d, 0, sizeof(*d));
    snprintf(d->tmp, sizeof(d->tmp), "/tmp/cbm_tstyped_XXXXXX");
    if (!cbm_mkdtemp(d->tmp)) {
        return -1;
    }
    snprintf(d->repo, sizeof(d->repo), "%s/repo", d->tmp);
    snprintf(d->db, sizeof(d->db), "%s/%s", d->tmp, db_name);
    return 0;
}

static int tt_run(int filler, const char *workers) {
    tt_dirs_t d;
    if (tt_dirs(&d, "g.db") != 0) {
        return 0;
    }
    tt_write_fixture(d.repo, filler);
    int ok = tt_index(d.repo, d.db, workers) == 0;
    if (!ok) {
        printf("\n  indexing the fixture failed\n");
    }
    ok = ok && tt_check(d.db);
    th_cleanup(d.tmp);
    return ok;
}

/* ── Tests ───────────────────────────────────────────────────────── */

TEST(ts_typed_calls_sequential) {
    ASSERT_TRUE(tt_run(0, "1"));
    PASS();
}

TEST(ts_typed_calls_parallel) {
    ASSERT_TRUE(tt_run(60, "4"));
    PASS();
}

/* One worker and four workers over the same padded tree agree on every
 * definition and edge of the fixture. */
TEST(ts_typed_calls_paths_agree) {
    tt_dirs_t d;
    ASSERT_EQ(tt_dirs(&d, "par.db"), 0);
    char seq_db[600];
    snprintf(seq_db, sizeof(seq_db), "%s/seq.db", d.tmp);
    tt_write_fixture(d.repo, 60);
    int par_rc = tt_index(d.repo, d.db, "4");
    int seq_rc = tt_index(d.repo, seq_db, "1");
    char *par = par_rc == 0 ? tt_state(d.db) : NULL;
    char *seq = seq_rc == 0 ? tt_state(seq_db) : NULL;
    int same = par && seq && strcmp(par, seq) == 0;
    if (!same) {
        printf("\n  parallel:\n%s\n  sequential:\n%s\n", par ? par : "(none)",
               seq ? seq : "(none)");
    }
    free(par);
    free(seq);
    th_cleanup(d.tmp);
    ASSERT_TRUE(same);
    PASS();
}

/* After an edit, an incremental index of `repo` into `inc_db` and a full one
 * into a fresh `full_db` hold the same state, and the incremental run took
 * `want_route`. */
static int tt_step(const char *repo, const char *inc_db, const char *full_db, const char *what,
                   cbm_incremental_route_t want_route) {
    cbm_pipeline_incremental_test_reset_faults();
    if (tt_index(repo, inc_db, "1") != 0) {
        printf("\n  %s: incremental index failed\n", what);
        return 0;
    }
    cbm_incremental_route_t route = cbm_pipeline_incremental_test_last_route();
    tt_unlink_db(full_db);
    if (tt_index(repo, full_db, "1") != 0) {
        printf("\n  %s: full index failed\n", what);
        return 0;
    }
    char *inc = tt_state(inc_db);
    char *full = tt_state(full_db);
    int ok = inc && full && strcmp(inc, full) == 0;
    if (!ok) {
        printf("\n  %s: incremental != full\n--- incremental (route %d)\n%s--- full\n%s", what,
               (int)route, inc ? inc : "(null)", full ? full : "(null)");
    } else if ((int)want_route < 0) {
        printf("\n  %s: route %d\n", what, (int)route); /* any route: the state decides */
    } else if (route != want_route) {
        printf("\n  %s: route %d, expected %d\n", what, (int)route, (int)want_route);
        ok = 0;
    }
    free(inc);
    free(full);
    return ok;
}

TEST(ts_typed_calls_incremental_equals_full) {
    tt_dirs_t d;
    ASSERT_EQ(tt_dirs(&d, "inc.db"), 0);
    char full_db[600];
    snprintf(full_db, sizeof(full_db), "%s/full.db", d.tmp);
    tt_write_fixture(d.repo, 0);
    /* Start without Port.close. */
    th_write_file(TH_PATH(d.repo, "src/port.ts"), TT_PORT);
    ASSERT_EQ(tt_index(d.repo, d.db, "1"), 0);

    /* The file's only change is one interface member signature: a new
     * definition changes the file's surface, which takes the full route. */
    th_write_file(TH_PATH(d.repo, "src/port.ts"), TT_PORT_WITH_CLOSE);
    int sig_ok =
        tt_step(d.repo, d.db, full_db, "member signature added", CBM_INCREMENTAL_ROUTE_FORCED_FULL);
    sig_ok = sig_ok && tt_expect(d.db, "viaClose", "close", "src.port.Port.close");

    /* The file's only change is the return type of an interface member, which a
     * chain call in another file depends on: the repair route re-resolves that
     * file, through the stored signature member, to the new type's method. */
#define TT_CHAN_CLASSES                      \
    "export class ConnA { go(): void {} }\n" \
    "export class ConnB { go(): void {} }\n"
    th_write_file(TH_PATH(d.repo, "src/chan.ts"),
                  TT_CHAN_CLASSES "export interface Chan { open(): ConnA; }\n");
    th_write_file(TH_PATH(d.repo, "src/chain.ts"),
                  "import { Chan } from './chan';\n"
                  "export function viaChain(c: Chan): void { c.open().go(); }\n");
    int chain_ok =
        tt_step(d.repo, d.db, full_db, "chain files added", CBM_INCREMENTAL_ROUTE_FORCED_FULL);
    chain_ok = chain_ok && tt_expect(d.db, "viaChain", "go", "src.chan.ConnA.go");
    th_write_file(TH_PATH(d.repo, "src/chan.ts"),
                  TT_CHAN_CLASSES "export interface Chan { open(): ConnB; }\n");
#undef TT_CHAN_CLASSES
    chain_ok = chain_ok && tt_step(d.repo, d.db, full_db, "signature return type changed",
                                   CBM_INCREMENTAL_ROUTE_CLOSURE_REPAIR);
    chain_ok = chain_ok && tt_expect(d.db, "viaChain", "go", "src.chan.ConnB.go");

    th_cleanup(d.tmp);
    ASSERT_TRUE(sig_ok);
    ASSERT_TRUE(chain_ok);
    PASS();
}

/* An index written at the semantic index version below this extraction's
 * (TT_TS_SEMANTIC_VERSION - 1) has no Method node for an interface member. An
 * incremental run seeds its registry from the stored nodes of the files it does
 * not re-extract, so refreshing such an index in place would leave every
 * unchanged file without those nodes until each one is touched. The version
 * boundary (CBM_SEMANTIC_INDEX_VERSION) rebuilds it once, in full. */
enum { TT_TS_SEMANTIC_VERSION = 29 };
static const char *const TT_UPGRADE_PORT =
    "export interface Port { close(): void; send(): void; }\n"
    "export class Real implements Port { close(): void {} send(): void {} }\n";
static const char *const TT_UPGRADE_USE =
    "import { Port } from './port';\n"
    "export function viaIface(p: Port): void { p.close(); }\n";
static const char *const TT_UPGRADE_USE_EDITED =
    "import { Port } from './port';\n"
    "export function viaIface(p: Port): void { p.close(); p.send(); }\n";

static int tt_expect_no_node(const char *db, const char *qn);

/* Turn a database this build wrote into the shape the version below writes for
 * the same tree: no signature nodes (nor edges at them), and the semantic index
 * version below this extraction's. */
static int tt_rewrite_as_before(const char *db) {
    sqlite3 *h = NULL;
    if (sqlite3_open_v2(db, &h, SQLITE_OPEN_READWRITE, NULL) != SQLITE_OK) {
        sqlite3_close(h);
        return 0;
    }
    char version[96];
    snprintf(version, sizeof(version), "UPDATE index_coverage_meta SET coverage_version = %d;",
             TT_TS_SEMANTIC_VERSION - 1);
#define TT_NEW_NODES                                         \
    "SELECT id FROM nodes WHERE json_valid(properties) AND " \
    "json_extract(properties, '$.generated') = 'signature'"
    int ok = sqlite3_exec(h,
                          "DELETE FROM edges WHERE source_id IN (" TT_NEW_NODES
                          ") OR target_id IN (" TT_NEW_NODES ");"
                          "DELETE FROM nodes WHERE id IN (" TT_NEW_NODES ");",
                          NULL, NULL, NULL) == SQLITE_OK &&
             sqlite3_exec(h, version, NULL, NULL, NULL) == SQLITE_OK;
#undef TT_NEW_NODES
    sqlite3_close(h);
    return ok;
}

TEST(ts_typed_calls_index_from_before_rebuilds_once) {
    tt_dirs_t d;
    ASSERT_EQ(tt_dirs(&d, "inc.db"), 0);
    char full_db[600];
    snprintf(full_db, sizeof(full_db), "%s/full.db", d.tmp);
    th_write_file(TH_PATH(d.repo, "src/port.ts"), TT_UPGRADE_PORT);
    th_write_file(TH_PATH(d.repo, "src/use.ts"), TT_UPGRADE_USE);
    ASSERT_EQ(tt_index(d.repo, d.db, "1"), 0);
    ASSERT_TRUE(tt_expect_label(d.db, "src.port.Port.close", "Method"));
    ASSERT_TRUE(tt_rewrite_as_before(d.db));
    ASSERT_TRUE(tt_expect_no_node(d.db, "src.port.Port.close"));

    /* The first run after the upgrade touches use.ts only. */
    th_write_file(TH_PATH(d.repo, "src/use.ts"), TT_UPGRADE_USE_EDITED);
    bool migrated = false;
    ASSERT_EQ(tt_index_ex(d.repo, d.db, "1", &migrated), 0);
    ASSERT_EQ(tt_index(d.repo, full_db, "1"), 0);
    char *upgraded = tt_state(d.db);
    char *fresh = tt_state(full_db);
    int same = upgraded && fresh && strcmp(upgraded, fresh) == 0;
    if (!same) {
        printf("\n  upgraded (migration %s):\n%s--- fresh\n%s",
               migrated ? "reported" : "not reported", upgraded ? upgraded : "(null)",
               fresh ? fresh : "(null)");
    }
    free(upgraded);
    free(fresh);
    int typed = tt_expect(d.db, "viaIface", "send", "src.port.Port.send");
    char *version = tt_lines(d.db, "SELECT coverage_version FROM index_coverage_meta", NULL);
    char want_version[32];
    snprintf(want_version, sizeof(want_version), "%d\n", CBM_SEMANTIC_INDEX_VERSION);
    int stamped = version && strcmp(version, want_version) == 0;
    free(version);

    /* The rebuilt index is current: the next unchanged run migrates nothing. */
    bool again = true;
    int rerun = tt_index_ex(d.repo, d.db, "1", &again) == 0;
    th_cleanup(d.tmp);
    ASSERT_TRUE(same);
    ASSERT_TRUE(migrated);
    ASSERT_TRUE(typed);
    ASSERT_TRUE(stamped);
    ASSERT_TRUE(rerun);
    ASSERT_FALSE(again);
    PASS();
}

/* -- Scope and shadowing fixtures --
 * Each runs on the sequential route and, padded past the parallel threshold,
 * on the parallel one. */

typedef struct {
    const char *path;
    const char *body;
} tt_file_t;

typedef int (*tt_check_fn)(const char *db);

static int tt_run_files(const tt_file_t *files, size_t n, tt_check_fn check) {
    int ok = 1;
    for (int route = 0; route < 2; route++) {
        tt_dirs_t d;
        if (tt_dirs(&d, "f.db") != 0) {
            return 0;
        }
        for (size_t i = 0; i < n; i++) {
            th_write_file(TH_PATH(d.repo, files[i].path), files[i].body);
        }
        for (int i = 0; route && i < 60; i++) {
            char rel[64];
            char body[96];
            snprintf(rel, sizeof(rel), "src/fill/fill%02d.ts", i);
            snprintf(body, sizeof(body), "export function value%02d(): number { return %d; }\n", i,
                     i);
            th_write_file(TH_PATH(d.repo, rel), body);
        }
        const char *workers = route ? "4" : "1";
        int indexed = tt_index(d.repo, d.db, workers) == 0;
        int good = indexed && check(d.db);
        if (!good) {
            printf("\n  ^ %s with %s workers\n", indexed ? "check failed" : "index failed",
                   workers);
        }
        ok &= good;
        th_cleanup(d.tmp);
    }
    return ok;
}

/* The node with this qualified name (past the module root) has property `key`
 * equal to `want`. */
static int tt_expect_prop(const char *db, const char *qn, const char *key, const char *want) {
    char sql[256];
    snprintf(sql, sizeof(sql),
             "SELECT coalesce(json_extract(properties, '$.%s'), '(none)') FROM nodes "
             "WHERE qualified_name LIKE '%%.' || ?1",
             key);
    char *got = tt_lines(db, sql, qn);
    char expect[128];
    snprintf(expect, sizeof(expect), "%s\n", want);
    int ok = got && strcmp(got, expect) == 0;
    if (!ok) {
        printf("\n  node %s: want %s = %s, have:\n%s", qn, key, want,
               got && got[0] ? got : "(no node)\n");
    }
    free(got);
    return ok;
}

/* No node with this qualified name (past the module root). */
static int tt_expect_no_node(const char *db, const char *qn) {
    char *got = tt_lines(db, "SELECT label FROM nodes WHERE qualified_name LIKE '%.' || ?1", qn);
    int ok = got && got[0] == '\0';
    if (!ok) {
        printf("\n  node %s: want none, have:\n%s", qn, got ? got : "(null)\n");
    }
    free(got);
    return ok;
}

/* The positive partner of a "no edge" check: the call of `leaf` in `source` (a
 * function's name) in file `rel` was reached and recorded as an unresolved site
 * (index_coverage, kind unresolved_calls), in either stored form of the row: one
 * object per site with its caller and leaf, or a header naming callers and
 * leaves, then one [caller, leaf, start, end, ...] tuple per site. */
static int tt_expect_unresolved(const char *db, const char *rel, const char *source,
                                const char *leaf) {
    char sql[1536];
    snprintf(
        sql, sizeof(sql),
        "SELECT (SELECT count(*) FROM index_coverage c, json_each(c.detail) s "
        "WHERE c.kind = 'unresolved_calls' AND c.rel_path = ?1 AND "
        "json_extract(s.value, '$.caller') LIKE '%%.%s' AND "
        "json_extract(s.value, '$.leaf') = '%s') + "
        "(SELECT count(*) FROM index_coverage c, json_each(c.detail) s "
        "WHERE c.kind = 'unresolved_calls' AND c.rel_path = ?1 AND s.key > 0 AND "
        "json_type(c.detail, '$[0].callers') = 'array' AND "
        "json_extract(c.detail, '$[0].callers[' || json_extract(s.value, '$[0]') || ']') "
        "LIKE '%%.%s' AND "
        "json_extract(c.detail, '$[0].leaves[' || json_extract(s.value, '$[1]') || ']') = '%s')",
        source, leaf, source, leaf);
    char *got = tt_lines(db, sql, rel);
    int ok = got && strcmp(got, "0\n") != 0 && got[0] != '\0';
    if (!ok) {
        printf("\n  %s -> %s in %s: want a recorded unresolved site, have %s", source, leaf, rel,
               got && got[0] ? got : "none\n");
    }
    free(got);
    return ok;
}

/* A member declared without a body is a node only typed rules reach: no name
 * strategy answers with it, from another file or another language (the Ruby
 * call of foo_sig binds Ruby's own method by its unique name), and a member
 * call on a namespace import's interface name is no call to it. */
static const tt_file_t TT_NAME_EXCLUSION[] = {
    {"src/app/caller.rb", "class Caller\n  def go\n    foo_sig(1)\n  end\nend\n"},
    {"src/app/other.rb", "class Other\n  def foo_sig(x)\n  end\nend\n"},
    {"src/web/sig.ts", "export interface Sig { foo_sig(): void; }\n"},
    {"src/web/port.ts", "export interface Port { send(m: string): void; }\n"},
    {"src/web/ns.ts", "import * as m from './port';\n"
                      "export function viaNs(): void { m.Port.send('x'); }\n"},
};

static int tt_check_name_exclusion(const char *db) {
    int ok = 1;
    ok &= tt_expect_by(db, "go", "foo_sig", "src.app.other.Other.foo_sig", "unique_name");
    ok &= tt_expect_none(db, "viaNs", "send");
    ok &= tt_expect_prop(db, "src.web.sig.Sig.foo_sig", "generated", "signature");
    ok &= tt_expect_prop(db, "src.web.sig.Sig.foo_sig", "typed_only", "true");
    /* Partner: the namespace member call is a recorded unresolved site. */
    ok &= tt_expect_unresolved(db, "src/web/ns.ts", "viaNs", "send");
    return ok;
}

TEST(ts_typed_calls_added_nodes_answer_no_name_strategy) {
    ASSERT_TRUE(tt_run_files(TT_NAME_EXCLUSION,
                             sizeof(TT_NAME_EXCLUSION) / sizeof(TT_NAME_EXCLUSION[0]),
                             tt_check_name_exclusion));
    PASS();
}

/* Edges of `type` whose source's qualified name ends in `.source` and whose
 * target's ends in `.target`. -1 when the query fails. */
static int tt_count_edges(const char *db, const char *type, const char *source,
                          const char *target) {
    char sql[512];
    snprintf(sql, sizeof(sql),
             "SELECT count(*) FROM edges e JOIN nodes s ON s.id = e.source_id "
             "JOIN nodes t ON t.id = e.target_id WHERE e.type = ?1 AND "
             "s.qualified_name LIKE '%%.%s' AND t.qualified_name LIKE '%%.%s'",
             source, target);
    char *got = tt_lines(db, sql, type);
    int n = got && got[0] ? atoi(got) : -1;
    free(got);
    return n;
}

static int tt_expect_edges(const char *db, const char *type, const char *source, const char *target,
                           int want) {
    int n = tt_count_edges(db, type, source, target);
    if (n != want) {
        printf("\n  %s %s -> %s: want %d, have %d", type, source, target, want, n);
    }
    return n == want;
}

/* A member access on a name in value position resolves among values. An
 * interface is a type only, so `Status.close()` beside `interface Status` and
 * `const Status = {...}` is the const's member (the textual answer, the
 * object's `close`), never the interface's signature, in the file and through
 * `import { Status }`; an interface alone names no value. The neighbour: a
 * class merged with an interface keeps its static member. */
static const tt_file_t TT_VALUE_NAME[] = {
    {"src/status.ts", "export interface Status { close(): number; open(): number; }\n"
                      "export const Status = {\n  close() { return 1; },\n};\n"
                      "export function local() { return Status.close(); }\n"},
    {"src/use.ts", "import { Status } from './status';\n"
                   "export function remote() { return Status.close(); }\n"
                   "export function remoteOpen() { return Status.open(); }\n"},
    {"src/merged.ts", "export interface Box { area(): number; }\n"
                      "export class Box {\n  area() { return 1; }\n"
                      "  static make() { return new Box(); }\n}\n"
                      "export function useBox() { return Box.make(); }\n"},
    {"src/only.ts", "export interface Only { run(): void; }\n"
                    "export function useOnly() { return Only.run(); }\n"},
    {"src/use2.ts", "import { Only } from './only';\n"
                    "export function remoteOnly() { return Only.run(); }\n"},
};

static int tt_check_value_name(const char *db) {
    int ok = 1;
    /* Both calls land on the object's `close` (by its name in the file, by the
     * import's namespace lookup across files), never on the interface's
     * signature. */
    ok &= tt_expect_by(db, "local", "close", "src.status.close", "same_module");
    ok &= tt_expect_by(db, "remote", "close", "src.status.close", "");
    ok &= tt_expect_none(db, "remoteOpen", "open");
    ok &= tt_expect_unresolved(db, "src/use.ts", "remoteOpen", "open");
    ok &= tt_expect_by(db, "useBox", "make", "src.merged.Box.make", "lsp_ts_namespace");
    ok &= tt_expect_none(db, "useOnly", "run");
    ok &= tt_expect_unresolved(db, "src/only.ts", "useOnly", "run");
    ok &= tt_expect_none(db, "remoteOnly", "run");
    ok &= tt_expect_unresolved(db, "src/use2.ts", "remoteOnly", "run");
    return ok;
}

TEST(ts_typed_calls_value_name_is_never_the_interface) {
    ASSERT_TRUE(tt_run_files(TT_VALUE_NAME, sizeof(TT_VALUE_NAME) / sizeof(TT_VALUE_NAME[0]),
                             tt_check_value_name));
    PASS();
}

/* An abstract member is declared without a body, like an interface's member:
 * it is reached through a receiver whose declared
 * type is its class, never through the class's name. A class's overload
 * signatures share their implementation's node and stay findable by
 * name. Untyped calls of either name get no edge. */
static const tt_file_t TT_ABSTRACT[] = {
    {"src/shape.ts", "export abstract class Shape {\n  abstract area(): number;\n"
                     "  describe(): string { return 'shape'; }\n"
                     "  static make(a: string): number;\n  static make(a: number): number;\n"
                     "  static make(a: any): number { return 1; }\n}\n"},
    {"src/use.ts", "import { Shape } from './shape';\n"
                   "export function go(x: any): number {\n  x.describe();\n  return x.area();\n}\n"
                   "export function viaName(): number { return Shape.area(); }\n"
                   "export function viaType(s: Shape): number { return s.area(); }\n"
                   "export function viaOverload(): number { return Shape.make('x'); }\n"},
};

static int tt_check_abstract(const char *db) {
    int ok = 1;
    ok &= tt_expect_prop(db, "src.shape.Shape.area", "typed_only", "true");
    ok &= tt_expect_none(db, "viaName", "area");
    ok &= tt_expect_unresolved(db, "src/use.ts", "viaName", "area");
    ok &= tt_expect_by(db, "viaType", "area", "src.shape.Shape.area", "lsp_ts_method");
    ok &= tt_expect_by(db, "viaOverload", "make", "src.shape.Shape.make", "");
    ok &= tt_expect_none(db, "go", "area");
    ok &= tt_expect_none(db, "go", "describe");
    return ok;
}

TEST(ts_typed_calls_abstract_member_is_never_reached_by_name) {
    ASSERT_TRUE(
        tt_run_files(TT_ABSTRACT, sizeof(TT_ABSTRACT) / sizeof(TT_ABSTRACT[0]), tt_check_abstract));
    PASS();
}

/* A by-name lookup never lands on a member signature: a Markdown mention or a
 * doc comment's {@link} that spells one draws no edge, as if the signature
 * had no node; a member with an ordinary node keeps its edge. */
static const tt_file_t TT_AS_IF_ABSENT[] = {
    {"README.md", "# Notes\n\n"
                  "The member `src/port.ts::close` closes; the owner form "
                  "`src/port.ts::Port::close`.\n"
                  "The abstract one `src/port.ts::area`.\n"
                  "The interface's lines [here](src/port.ts#L3) and [range](src/port.ts#L2-L4).\n"
                  "The abstract line [area](src/port.ts#L10).\n"},
    {"src/port.ts", "export interface Port {\n  open(): void;\n  close(): void;\n}\n"
                    "export class Real implements Port {\n  open(): void { return; }\n"
                    "  close(): void { return; }\n}\n"
                    "export abstract class Shape {\n  abstract area(): number;\n}\n"
                    "/** Measures with {@link Shape.area}; see {@link Real.close} and "
                    "{@link Port.close}. */\n"
                    "export function info(): number { return 1; }\n"},
};

static int tt_check_as_if_absent(const char *db) {
    int ok = 1;
    ok &= tt_expect_edges(db, "MENTIONS", "README.Notes", "src.port.Real.close", 1);
    ok &= tt_expect_edges(db, "MENTIONS", "README.Notes", "src.port.Port", 1);
    ok &= tt_expect_edges(db, "MENTIONS", "README.Notes", "src.port.Shape", 1);
    ok &= tt_expect_edges(db, "MENTIONS", "README.Notes", "src.port.Port.close", 0);
    ok &= tt_expect_edges(db, "MENTIONS", "README.Notes", "src.port.Shape.area", 0);
    ok &= tt_expect_edges(db, "MENTIONS", "info", "src.port.Real.close", 1);
    ok &= tt_expect_edges(db, "MENTIONS", "info", "src.port.Shape.area", 0);
    ok &= tt_expect_edges(db, "MENTIONS", "info", "src.port.Port.close", 0);
    return ok;
}

TEST(ts_typed_calls_dropped_answers_are_as_if_the_node_were_absent) {
    ASSERT_TRUE(tt_run_files(TT_AS_IF_ABSENT, sizeof(TT_AS_IF_ABSENT) / sizeof(TT_AS_IF_ABSENT[0]),
                             tt_check_as_if_absent));
    PASS();
}

/* A class's overload signatures share their implementation's qualified name:
 * they are no signatures of their own (ts_implemented_qns in the file,
 * pxc_mark_signatures across files), so a call through the class's name still
 * binds the static method. */
static const tt_file_t TT_OVERLOAD_NAME[] = {
    {"src/kit.ts", "export class Kit {\n  static make(a: string): number;\n"
                   "  static make(a: number): number;\n"
                   "  static make(a: any): number { return 1; }\n}\n"
                   "export function useKit(): number { return Kit.make('x'); }\n"},
};

static int tt_check_overload_name(const char *db) {
    return tt_expect(db, "useKit", "make", "src.kit.Kit.make");
}

TEST(ts_typed_calls_overload_signatures_leave_the_class_name_its_member) {
    ASSERT_TRUE(tt_run_files(TT_OVERLOAD_NAME,
                             sizeof(TT_OVERLOAD_NAME) / sizeof(TT_OVERLOAD_NAME[0]),
                             tt_check_overload_name));
    PASS();
}

/* The typed OVERRIDE to a member signature (pass_semantic.c) only adds edges:
 * with the abstract Mid.run (a marked signature) nearer and Base.run farther,
 * Impl.run keeps the matcher's edge to Base.run and gains one to Mid.run. The rule's
 * limits: a signature is no source; no edge goes past a nearer unmarked method
 * (Impl.stop binds Mid.stop only, the matcher's); a member's overload
 * signatures are one node, so one edge. The typed-only mark alone, on a
 * Mid.run without the signature mark, is test_registry.c
 * typed_only_mark_blinds_override_matching. */
static const tt_file_t TT_SIGNATURE_OVERRIDE[] = {
    {"src/base.ts", "export class Base {\n  run(): number { return 1; }\n"
                    "  stop(): number { return 2; }\n}\n"},
    {"src/mid.ts", "import { Base } from './base';\n"
                   "export abstract class Mid extends Base {\n  abstract run(): number;\n"
                   "  stop(): number { return 4; }\n"
                   "  abstract area(): number;\n  abstract area(x: number): number;\n}\n"},
    {"src/impl.ts", "import { Mid } from './mid';\n"
                    "export class Impl extends Mid {\n  run(): number { return 3; }\n"
                    "  stop(): number { return 6; }\n"
                    "  area(x?: number): number { return x ?? 0; }\n}\n"},
};

static int tt_expect_override(const char *db, const char *from, const char *to, int want) {
    int n = tt_count_edges(db, "OVERRIDE", from, to);
    if (n != want) {
        printf("\n  OVERRIDE %s -> %s: want %d, have %d", from, to, want, n);
    }
    return n == want;
}

static int tt_check_signature_override(const char *db) {
    int ok = 1;
    ok &= tt_expect_prop(db, "src.mid.Mid.run", "generated", "signature");
    ok &= tt_expect_prop(db, "src.mid.Mid.run", "typed_only", "true");
    ok &= tt_expect_override(db, "src.impl.Impl.run", "src.base.Base.run", 1); /* the matcher's */
    ok &= tt_expect_override(db, "src.impl.Impl.run", "src.mid.Mid.run", 1);   /* added */
    ok &= tt_expect_override(db, "src.mid.Mid.run", "src.base.Base.run", 0);
    ok &= tt_expect_override(db, "src.impl.Impl.stop", "src.mid.Mid.stop", 1);
    ok &= tt_expect_override(db, "src.impl.Impl.stop", "src.base.Base.stop", 0);
    ok &= tt_expect_override(db, "src.impl.Impl.area", "src.mid.Mid.area", 1);
    return ok;
}

TEST(ts_typed_calls_signature_override_is_added_beside_the_matchers) {
    ASSERT_TRUE(tt_run_files(TT_SIGNATURE_OVERRIDE,
                             sizeof(TT_SIGNATURE_OVERRIDE) / sizeof(TT_SIGNATURE_OVERRIDE[0]),
                             tt_check_signature_override));
    PASS();
}

/* The nearest declaration decides, signature or not. Impl.stop's nearest is
 * the ordinary Mid.stop (the matcher's edge), so the farther Port.stop gets none from
 * it; Mid.stop's nearest is the signature. Impl2 keeps the walk going past
 * Mid2 (its start is abstract there, a signature the matcher does not bind),
 * and still Impl2.stop gets no edge from Port2.stop: the matcher binds it at the
 * nearer Mid2. Impl2.start binds its nearest signature, Mid2.start, only.
 * Both.run has Base.run and the signature Runner.run on one level: both
 * edges. */
static const tt_file_t TT_SIGNATURE_NEAREST[] = {
    {"src/shapes.ts", "export interface Port { stop(): void; }\n"
                      "export class Mid implements Port { stop(): void {} }\n"
                      "export class Impl extends Mid { stop(): void {} }\n"
                      "export interface Port2 { stop(): void; start(): void; }\n"
                      "export abstract class Mid2 implements Port2 {\n"
                      "  stop(): void {}\n  abstract start(): void;\n}\n"
                      "export class Impl2 extends Mid2 { stop(): void {} start(): void {} }\n"
                      "export class Base { run(): void {} }\n"
                      "export interface Runner { run(): void; }\n"
                      "export class Both extends Base implements Runner { run(): void {} }\n"},
};

static int tt_check_signature_nearest(const char *db) {
    int ok = 1;
    ok &= tt_expect_override(db, "src.shapes.Impl.stop", "src.shapes.Mid.stop", 1);
    ok &= tt_expect_override(db, "src.shapes.Impl.stop", "src.shapes.Port.stop", 0);
    ok &= tt_expect_override(db, "src.shapes.Mid.stop", "src.shapes.Port.stop", 1);
    ok &= tt_expect_override(db, "src.shapes.Impl2.stop", "src.shapes.Mid2.stop", 1);
    ok &= tt_expect_override(db, "src.shapes.Impl2.stop", "src.shapes.Port2.stop", 0);
    ok &= tt_expect_override(db, "src.shapes.Impl2.start", "src.shapes.Mid2.start", 1);
    ok &= tt_expect_override(db, "src.shapes.Impl2.start", "src.shapes.Port2.start", 0);
    ok &= tt_expect_override(db, "src.shapes.Mid2.stop", "src.shapes.Port2.stop", 1);
    ok &= tt_expect_override(db, "src.shapes.Both.run", "src.shapes.Base.run", 1);
    ok &= tt_expect_override(db, "src.shapes.Both.run", "src.shapes.Runner.run", 1);
    return ok;
}

TEST(ts_typed_calls_signature_override_nearest_declaration_wins) {
    ASSERT_TRUE(tt_run_files(TT_SIGNATURE_NEAREST,
                             sizeof(TT_SIGNATURE_NEAREST) / sizeof(TT_SIGNATURE_NEAREST[0]),
                             tt_check_signature_nearest));
    PASS();
}

/* A class and its instances have separate method namespaces. */
static const tt_file_t TT_SIGNATURE_STATIC[] = {
    {"src/st.ts", "export abstract class SA { abstract ping(): void; }\n"
                  "export abstract class SB extends SA { static ping(): void {} }\n"
                  "export declare class SC { static pong(): void; }\n"
                  "export class SD extends SC { pong(): void {} }\n"
                  "export class SE extends SC { static pong(): void {} }\n"
                  "export class SF extends SA { ping(): void {} }\n"},
};

static int tt_check_signature_static(const char *db) {
    int ok = 1;
    ok &= tt_expect_override(db, "src.st.SB.ping", "src.st.SA.ping", 0);
    ok &= tt_expect_override(db, "src.st.SD.pong", "src.st.SC.pong", 0);
    ok &= tt_expect_override(db, "src.st.SE.pong", "src.st.SC.pong", 1);
    ok &= tt_expect_override(db, "src.st.SF.ping", "src.st.SA.ping", 1);
    return ok;
}

TEST(ts_typed_calls_signature_override_respects_static) {
    ASSERT_TRUE(tt_run_files(TT_SIGNATURE_STATIC,
                             sizeof(TT_SIGNATURE_STATIC) / sizeof(TT_SIGNATURE_STATIC[0]),
                             tt_check_signature_static));
    PASS();
}

/* An interface merged into a class after it does not move the class
 * method's node onto the signature's line, and neither does one merged
 * before it. */
static const tt_file_t TT_MERGE[] = {
    {"src/merge.ts", "function g(): void {}\n"
                     "export class Q {\n"
                     "  m(): void {\n"
                     "    g();\n"
                     "  }\n"
                     "}\n"
                     "export interface Q {\n"
                     "  m(): void;\n"
                     "  n(): void;\n"
                     "}\n"},
    {"src/merge2.ts", "function g2(): void {}\n"
                      "export interface R {\n"
                      "  m(): void;\n"
                      "}\n"
                      "export class R {\n"
                      "  m(): void {\n"
                      "    g2();\n"
                      "  }\n"
                      "}\n"},
};

static int tt_expect_span(const char *db, const char *qn, const char *want) {
    char *got = tt_lines(db,
                         "SELECT start_line || '-' || end_line FROM nodes WHERE label = 'Method' "
                         "AND qualified_name LIKE '%.' || ?1",
                         qn);
    char expect[64];
    snprintf(expect, sizeof(expect), "%s\n", want);
    int ok = got && strcmp(got, expect) == 0;
    if (!ok) {
        printf("\n  node %s: want one Method on %s, have:\n%s", qn, want,
               got && got[0] ? got : "(none)\n");
    }
    free(got);
    return ok;
}

static int tt_check_merge(const char *db) {
    int ok = 1;
    ok &= tt_expect_span(db, "src.merge.Q.m", "3-5");
    ok &= tt_expect_span(db, "src.merge2.R.m", "6-8");
    ok &= tt_expect(db, "m", "g", "src.merge.g");
    ok &= tt_expect(db, "m", "g2", "src.merge2.g2");
    return ok;
}

TEST(ts_typed_calls_signature_does_not_displace_an_implementation) {
    ASSERT_TRUE(tt_run_files(TT_MERGE, sizeof(TT_MERGE) / sizeof(TT_MERGE[0]), tt_check_merge));
    PASS();
}

SUITE(ts_typed_calls) {
    RUN_TEST(ts_typed_calls_sequential);
    RUN_TEST(ts_typed_calls_parallel);
    RUN_TEST(ts_typed_calls_paths_agree);
    RUN_TEST(ts_typed_calls_incremental_equals_full);
    RUN_TEST(ts_typed_calls_index_from_before_rebuilds_once);
    RUN_TEST(ts_typed_calls_added_nodes_answer_no_name_strategy);
    RUN_TEST(ts_typed_calls_value_name_is_never_the_interface);
    RUN_TEST(ts_typed_calls_dropped_answers_are_as_if_the_node_were_absent);
    RUN_TEST(ts_typed_calls_signature_override_is_added_beside_the_matchers);
    RUN_TEST(ts_typed_calls_signature_override_nearest_declaration_wins);
    RUN_TEST(ts_typed_calls_signature_override_respects_static);
    RUN_TEST(ts_typed_calls_abstract_member_is_never_reached_by_name);
    RUN_TEST(ts_typed_calls_signature_does_not_displace_an_implementation);
    RUN_TEST(ts_typed_calls_overload_signatures_leave_the_class_name_its_member);
}
