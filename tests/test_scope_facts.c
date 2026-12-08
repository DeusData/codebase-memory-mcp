/*
 * test_scope_facts.c -- the per-file scope facts of the shared cross-file layer
 * (cbm.h CBMScopeEvent, internal/cbm/extract_scope.c) and their stored form
 * (the "is" key of the LSP surface, src/pipeline/lsp_surface.c).
 *
 * Protobuf is the one language with a scope row: definitions with their full
 * names, includes with `import public` as a re-export, qualified type
 * references, parse errors as opaque. Every other language records nothing,
 * and its stored surface is unchanged.
 */
#include "test_framework.h"
#include "../src/pipeline/lsp_surface.h"
#include "../src/store/store.h"
#include "../src/foundation/arena.h"
#include "../src/foundation/compat.h" /* cbm_setenv */
#include "cbm.h"
#include "lang_specs.h" /* cbm_ts_language */
#include "tree_sitter/api.h"

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static const char SF_PROTO[] = "syntax = \"proto3\";\n"
                               "package a.b;\n"
                               "\n"
                               "import \"x/common.proto\";\n"
                               "import public \"x/shared.proto\";\n"
                               "import /* public */ \"x/plain.proto\";\n"
                               "\n"
                               "message Outer {\n"
                               "  message Inner { string s = 1; }\n"
                               "  Inner inner = 1;\n"
                               "  common.Status status = 2;\n"
                               "  .a.b.Outer.Inner abs = 3;\n"
                               "}\n"
                               "\n"
                               "enum Kind { KIND_UNSPECIFIED = 0; }\n";

static CBMFileResult *sf_extract(const char *source, CBMLanguage lang, const char *rel) {
    return cbm_extract_file(source, (int)strlen(source), lang, "p", rel, 0, NULL, NULL);
}

/* The event of `kind` named `name` (NULL: the n-th of that kind), or NULL. */
static const CBMScopeEvent *sf_find(const CBMFileResult *r, uint8_t kind, const char *name,
                                    int nth) {
    for (int i = 0; i < r->scope.count; i++) {
        const CBMScopeEvent *e = &r->scope.items[i];
        if (e->kind != kind) {
            continue;
        }
        if (name ? (e->name && strcmp(e->name, name) == 0) : nth-- == 0) {
            return e;
        }
    }
    return NULL;
}

static int sf_count(const CBMFileResult *r, uint8_t kind) {
    int n = 0;
    for (int i = 0; i < r->scope.count; i++) {
        n += r->scope.items[i].kind == kind;
    }
    return n;
}

static const char *sf_module(const CBMFileResult *r, const CBMScopeEvent *e) {
    return e && e->index >= 0 && e->index < r->imports.count
               ? r->imports.items[e->index].module_path
               : NULL;
}

TEST(scope_facts_proto_definitions_includes_references) {
    CBMFileResult *r = sf_extract(SF_PROTO, CBM_LANG_PROTOBUF, "proto/a.proto");
    ASSERT_NOT_NULL(r);
    ASSERT_TRUE(cbm_extract_scope_has_row(CBM_LANG_PROTOBUF));

    /* includes: one per import statement, the importing package as qual,
     * `import public` re-exports, a comment holding the word does not */
    ASSERT_EQ(sf_count(r, CBM_SCOPE_INCLUDE), 3);
    const CBMScopeEvent *i0 = sf_find(r, CBM_SCOPE_INCLUDE, NULL, 0);
    const CBMScopeEvent *i1 = sf_find(r, CBM_SCOPE_INCLUDE, NULL, 1);
    const CBMScopeEvent *i2 = sf_find(r, CBM_SCOPE_INCLUDE, NULL, 2);
    ASSERT_STR_EQ(sf_module(r, i0), "x/common.proto");
    ASSERT_STR_EQ(sf_module(r, i1), "x/shared.proto");
    ASSERT_STR_EQ(sf_module(r, i2), "x/plain.proto");
    ASSERT_EQ(i0->flags & CBM_SCOPE_REEXPORT, 0);
    ASSERT_EQ(i1->flags & CBM_SCOPE_REEXPORT, CBM_SCOPE_REEXPORT);
    ASSERT_EQ(i2->flags & CBM_SCOPE_REEXPORT, 0);
    ASSERT_STR_EQ(i0->qual, "a.b");
    ASSERT_NULL(i0->name);

    /* definitions: the extractor's own definition, with its full name */
    const CBMScopeEvent *outer = sf_find(r, CBM_SCOPE_DEF, "Outer", 0);
    const CBMScopeEvent *inner = sf_find(r, CBM_SCOPE_DEF, "Inner", 0);
    const CBMScopeEvent *kind = sf_find(r, CBM_SCOPE_DEF, "Kind", 0);
    ASSERT_NOT_NULL(outer);
    ASSERT_NOT_NULL(inner);
    ASSERT_NOT_NULL(kind);
    ASSERT_STR_EQ(outer->qual, "a.b.Outer");
    ASSERT_STR_EQ(inner->qual, "a.b.Outer.Inner");
    ASSERT_STR_EQ(kind->qual, "a.b.Kind");
    ASSERT_TRUE(outer->index >= 0 && outer->index < r->defs.count);
    ASSERT_STR_EQ(r->defs.items[outer->index].name, "Outer");
    ASSERT_STR_EQ(r->defs.items[inner->index].name, "Inner");
    ASSERT_EQ(sf_count(r, CBM_SCOPE_ASSIGN), 0);

    /* references as written, qualifier included; index is their start byte */
    const CBMScopeEvent *status = sf_find(r, CBM_SCOPE_QREF, "common.Status", 0);
    const CBMScopeEvent *abs = sf_find(r, CBM_SCOPE_QREF, ".a.b.Outer.Inner", 0);
    ASSERT_NOT_NULL(status);
    ASSERT_NOT_NULL(abs);
    ASSERT_NOT_NULL(sf_find(r, CBM_SCOPE_QREF, "Inner", 0));
    ASSERT_EQ(status->index, (int32_t)(strstr(SF_PROTO, "common.Status") - SF_PROTO));
    ASSERT_EQ(sf_count(r, CBM_SCOPE_OPAQUE), 0);

    /* source order: an inner definition before its outer one */
    for (int i = 1; i < r->scope.count; i++) {
        ASSERT_TRUE(r->scope.items[i - 1].pos <= r->scope.items[i].pos);
    }
    ASSERT_TRUE(inner->pos < outer->pos);
    ASSERT_TRUE(outer->pos < kind->pos);
    cbm_free_result(r);
    PASS();
}

TEST(scope_facts_language_without_row_records_nothing) {
    ASSERT_FALSE(cbm_extract_scope_has_row(CBM_LANG_GO));
    CBMFileResult *r =
        sf_extract("package main\n\nimport \"fmt\"\n\nfunc main() { fmt.Println() }\n", CBM_LANG_GO,
                   "main.go");
    ASSERT_NOT_NULL(r);
    ASSERT_GT(r->imports.count, 0);
    ASSERT_EQ(r->scope.count, 0);
    cbm_free_result(r);
    PASS();
}

TEST(scope_facts_parse_error_is_opaque) {
    static const char src[] = "syntax = \"proto3\";\n"
                              "package p;\n"
                              "message A { string s = 1; !!! }\n"
                              "message B { string t = 1; }\n";
    CBMFileResult *r = sf_extract(src, CBM_LANG_PROTOBUF, "e.proto");
    ASSERT_NOT_NULL(r);
    const CBMScopeEvent *opaque = sf_find(r, CBM_SCOPE_OPAQUE, NULL, 0);
    ASSERT_NOT_NULL(opaque);
    ASSERT_EQ(opaque->flags & CBM_SCOPE_CONDITIONAL, CBM_SCOPE_CONDITIONAL);
    ASSERT_NOT_NULL(sf_find(r, CBM_SCOPE_DEF, "B", 0));
    cbm_free_result(r);
    PASS();
}

TEST(scope_facts_survive_compaction) {
    CBMFileResult *r = sf_extract(SF_PROTO, CBM_LANG_PROTOBUF, "proto/a.proto");
    ASSERT_NOT_NULL(r);
    int n = r->scope.count;
    ASSERT_GT(n, 0);
    char before[4096];
    size_t off = 0;
    for (int i = 0; i < n; i++) {
        const CBMScopeEvent *e = &r->scope.items[i];
        off += (size_t)snprintf(before + off, sizeof(before) - off, "%u|%d|%u|%u|%s|%s\n", e->kind,
                                e->index, e->pos, e->flags, e->name ? e->name : "-",
                                e->qual ? e->qual : "-");
    }
    cbm_result_compact(r);
    ASSERT_EQ(r->scope.count, n);
    char after[4096];
    off = 0;
    for (int i = 0; i < n; i++) {
        const CBMScopeEvent *e = &r->scope.items[i];
        off += (size_t)snprintf(after + off, sizeof(after) - off, "%u|%d|%u|%u|%s|%s\n", e->kind,
                                e->index, e->pos, e->flags, e->name ? e->name : "-",
                                e->qual ? e->qual : "-");
    }
    ASSERT_STR_EQ(after, before);
    cbm_free_result(r);
    PASS();
}

/* Compaction leaves every array at its exact count in one exact-size block,
 * so an event appended afterwards must grow the array into new memory. With a
 * capacity left at its extraction value, the append would write in place,
 * over whatever the block holds next. */
TEST(scope_facts_append_after_compaction_grows_the_array) {
    CBMFileResult *r = sf_extract(SF_PROTO, CBM_LANG_PROTOBUF, "proto/a.proto");
    ASSERT_NOT_NULL(r);
    cbm_result_compact(r);
    int n = r->scope.count;
    ASSERT_GT(n, 0);
    ASSERT_EQ(r->scope.cap, n); /* exactly sized: no headroom to append into */
    char before[4096];
    size_t off = 0;
    for (int i = 0; i < n; i++) {
        const CBMScopeEvent *e = &r->scope.items[i];
        off += (size_t)snprintf(before + off, sizeof(before) - off, "%u|%d|%u|%s|%s\n", e->kind,
                                e->index, e->pos, e->name ? e->name : "-", e->qual ? e->qual : "-");
    }
    const CBMScopeEvent *old = r->scope.items;
    CBMScopeEvent ev = {.pos = UINT32_MAX, .index = -1, .kind = CBM_SCOPE_OPAQUE};
    cbm_scope_events_push(&r->scope, &r->arena, ev);
    ASSERT_EQ(r->scope.count, n + 1);
    ASSERT_TRUE(r->scope.items != old); /* grown, not written in place */
    char after[4096];
    off = 0;
    for (int i = 0; i < n; i++) {
        const CBMScopeEvent *e = &r->scope.items[i];
        off += (size_t)snprintf(after + off, sizeof(after) - off, "%u|%d|%u|%s|%s\n", e->kind,
                                e->index, e->pos, e->name ? e->name : "-", e->qual ? e->qual : "-");
    }
    ASSERT_STR_EQ(after, before);
    ASSERT_EQ(r->scope.items[n].kind, CBM_SCOPE_OPAQUE);
    cbm_free_result(r);
    PASS();
}

/* One file's stored surface row (cbm_lsp_surface_build_rows, no LSP defs). */
static bool sf_row(CBMFileResult *r, const char *rel, CBMLanguage lang, char **json, char **sha) {
    cbm_file_info_t file = {.rel_path = (char *)rel, .language = lang};
    cbm_lsp_surface_row_t *rows = NULL;
    int count = 0;
    int rc = cbm_lsp_surface_build_rows(NULL, "p", &r, &file, 1, NULL, NULL, &rows, &count);
    bool ok = rc == 0 && count == 1 && rows[0].defs_json && rows[0].surface_sha;
    if (ok) {
        *json = strdup(rows[0].defs_json);
        *sha = strdup(rows[0].surface_sha);
    }
    cbm_store_free_lsp_surfaces(rows, count);
    return ok;
}

TEST(scope_facts_surface_round_trip) {
    CBMFileResult *r = sf_extract(SF_PROTO, CBM_LANG_PROTOBUF, "proto/a.proto");
    ASSERT_NOT_NULL(r);
    char *json = NULL;
    char *sha = NULL;
    ASSERT_TRUE(sf_row(r, "proto/a.proto", CBM_LANG_PROTOBUF, &json, &sha));
    CBMArena arena;
    cbm_arena_init(&arena);
    cbm_lsp_scope_facts_t facts;
    ASSERT_EQ(cbm_lsp_surface_scope_from_json(&arena, json, &facts), 1);

    /* every stored event comes back: all but the references, in order */
    int stored = 0;
    int rank = -1;
    uint32_t last = 0;
    for (int i = 0; i < r->scope.count; i++) {
        const CBMScopeEvent *e = &r->scope.items[i];
        if (e->kind == CBM_SCOPE_QREF) {
            continue;
        }
        if (rank < 0 || e->pos != last) {
            rank++;
            last = e->pos;
        }
        ASSERT_TRUE(stored < facts.event_count);
        const CBMScopeEvent *g = &facts.events[stored++];
        ASSERT_EQ(g->kind, e->kind);
        ASSERT_EQ(g->flags, e->flags);
        ASSERT_EQ(g->pos, (uint32_t)rank);
        if (e->kind == CBM_SCOPE_DEF) {
            ASSERT_STR_EQ(g->name, e->name);
            ASSERT_STR_EQ(g->qual, e->qual);
            ASSERT_STR_EQ(facts.defs[g->index].qualified_name,
                          r->defs.items[e->index].qualified_name);
        }
        if (e->kind == CBM_SCOPE_INCLUDE) {
            ASSERT_STR_EQ(facts.modules[g->index], sf_module(r, e));
        }
    }
    ASSERT_EQ(stored, facts.event_count);
    ASSERT_EQ(facts.def_count, sf_count(r, CBM_SCOPE_DEF));
    ASSERT_EQ(facts.module_count, 3);

    /* a language without a row stores no "is" and reads back as none */
    CBMFileResult *go = sf_extract("package main\n\nfunc main() {}\n", CBM_LANG_GO, "main.go");
    char *go_json = NULL;
    char *go_sha = NULL;
    ASSERT_TRUE(sf_row(go, "main.go", CBM_LANG_GO, &go_json, &go_sha));
    ASSERT_NULL(strstr(go_json, "\"is\""));
    ASSERT_EQ(cbm_lsp_surface_scope_from_json(&arena, go_json, &facts), 0);
    ASSERT_EQ(
        cbm_lsp_surface_scope_from_json(&arena, "{\"is\":{\"v\":99,\"ev\":[],\"im\":[]}}", &facts),
        -1);
    cbm_arena_destroy(&arena);
    free(json);
    free(sha);
    free(go_json);
    free(go_sha);
    cbm_free_result(go);
    cbm_free_result(r);
    PASS();
}

/* Bytes that move keep the stored facts and so the surface hash; a new
 * import changes both. */
TEST(scope_facts_surface_hash_follows_facts_not_bytes) {
    char moved[sizeof(SF_PROTO) + 64];
    snprintf(moved, sizeof(moved), "// a comment that moves every byte\n\n%s", SF_PROTO);
    char added[sizeof(SF_PROTO) + 64];
    snprintf(added, sizeof(added), "%simport \"x/more.proto\";\n", SF_PROTO);
    const char *srcs[] = {SF_PROTO, moved, added};
    char *json[3] = {NULL, NULL, NULL};
    char *sha[3] = {NULL, NULL, NULL};
    for (int i = 0; i < 3; i++) {
        CBMFileResult *r = sf_extract(srcs[i], CBM_LANG_PROTOBUF, "proto/a.proto");
        ASSERT_NOT_NULL(r);
        ASSERT_TRUE(sf_row(r, "proto/a.proto", CBM_LANG_PROTOBUF, &json[i], &sha[i]));
        cbm_free_result(r);
    }
    ASSERT_STR_EQ(sha[1], sha[0]);
    ASSERT_STR_NEQ(sha[2], sha[0]);
    for (int i = 0; i < 3; i++) {
        free(json[i]);
        free(sha[i]);
    }
    PASS();
}

/* Counted work (nodes visited plus index probes) of one file with n
 * messages, n imports and n references. */
static uint64_t sf_work(int n) {
    size_t cap = (size_t)n * 96 + 64;
    char *src = malloc(cap);
    if (!src) {
        return 0;
    }
    size_t off = (size_t)snprintf(src, cap, "syntax = \"proto3\";\npackage g;\n");
    for (int i = 0; i < n; i++) {
        off += (size_t)snprintf(src + off, cap - off, "import \"d/f%d.proto\";\n", i);
    }
    for (int i = 0; i < n; i++) {
        off += (size_t)snprintf(src + off, cap - off, "message M%d { other.T%d f = 1; }\n", i, i);
    }
    uint64_t before = cbm_extract_scope_nodes_visited();
    CBMFileResult *r = sf_extract(src, CBM_LANG_PROTOBUF, "g.proto");
    uint64_t work = cbm_extract_scope_nodes_visited() - before;
    bool complete = r && sf_count(r, CBM_SCOPE_DEF) == n && sf_count(r, CBM_SCOPE_INCLUDE) == n &&
                    sf_count(r, CBM_SCOPE_QREF) == n;
    if (r) {
        cbm_free_result(r);
    }
    free(src);
    return complete ? work : 0;
}

TEST(scope_facts_work_grows_linearly) {
    uint64_t w1 = sf_work(100);
    uint64_t w4 = sf_work(400);
    uint64_t w16 = sf_work(1600);
    ASSERT_GT(w1, 0);
    ASSERT_GT(w4, 0);
    ASSERT_GT(w16, 0);
    /* linear up to the index probes' logarithm: at most 4.5 times per 4 times */
    ASSERT_TRUE(w4 * 2 <= w1 * 9);
    ASSERT_TRUE(w16 * 2 <= w4 * 9);
    PASS();
}

/* ── One traversal: the scope walk steps on the unified walk's cursor ───
 *
 * cbm.c runs the scope walk as one step per node of the unified walk.
 * CBM_TEST_SCOPE_SOLO runs it on its own after the unified walk instead, from
 * the root (cbm_scope_walk_tree); CBM_TEST_SCOPE_UNSORTED leaves the
 * events in the order the walk emitted them. Both routes must emit the same
 * events in the same order and visit the same nodes (a step below a reference
 * the walk does not descend into would count); only the walk on its own
 * counts steps of its own. */

typedef struct {
    char events[8192]; /* one line per event, in array order */
    uint64_t visited;  /* the scope walk's nodes visited and index probes */
    uint64_t solo;     /* steps of the walk on its own, on this thread */
    int opaque;
    int opaque_unconditional;
    bool truncated;
    bool ok;
} sf_route_t;

static void sf_route(const char *src, CBMLanguage lang, const char *rel, bool solo, bool unsorted,
                     sf_route_t *out) {
    memset(out, 0, sizeof(*out));
    if (solo) {
        cbm_setenv("CBM_TEST_SCOPE_SOLO", "1", 1);
    }
    if (unsorted) {
        cbm_setenv("CBM_TEST_SCOPE_UNSORTED", "1", 1);
    }
    uint64_t visited = cbm_extract_scope_nodes_visited();
    uint64_t steps = cbm_extract_scope_solo_steps();
    CBMFileResult *r = sf_extract(src, lang, rel);
    out->visited = cbm_extract_scope_nodes_visited() - visited;
    out->solo = cbm_extract_scope_solo_steps() - steps;
    cbm_unsetenv("CBM_TEST_SCOPE_SOLO");
    cbm_unsetenv("CBM_TEST_SCOPE_UNSORTED");
    if (!r) {
        return;
    }
    out->ok = true;
    out->truncated = r->walk_truncated;
    size_t off = 0;
    for (int i = 0; i < r->scope.count && out->ok; i++) {
        const CBMScopeEvent *e = &r->scope.items[i];
        int n = snprintf(out->events + off, sizeof(out->events) - off, "%u|%u|%u|%d|%s|%s\n",
                         e->kind, e->flags, e->pos, e->index, e->name ? e->name : "(null)",
                         e->qual ? e->qual : "(null)");
        out->ok = n > 0 && (size_t)n < sizeof(out->events) - off;
        off += out->ok ? (size_t)n : 0;
        if (e->kind == CBM_SCOPE_OPAQUE) {
            out->opaque++;
            out->opaque_unconditional += (e->flags & CBM_SCOPE_CONDITIONAL) == 0;
        }
    }
    cbm_free_result(r);
}

/* `src` through both routes, sorted and as emitted: the same events and the
 * same nodes visited, steps of its own only for the walk alone. 0 when so. */
static int sf_same_both_ways(const char *src, CBMLanguage lang, const char *rel) {
    for (int unsorted = 0; unsorted < 2; unsorted++) {
        sf_route_t folded;
        sf_route_t alone;
        sf_route(src, lang, rel, false, unsorted == 1, &folded);
        sf_route(src, lang, rel, true, unsorted == 1, &alone);
        ASSERT_TRUE(folded.ok);
        ASSERT_TRUE(alone.ok);
        ASSERT_STR_EQ(folded.events, alone.events);
        ASSERT_EQ(folded.visited, alone.visited);
        ASSERT_GT(folded.visited, 0);
        ASSERT_EQ(folded.solo, 0);
        ASSERT_GT(alone.solo, 0);
    }
    return 0;
}

/* The parse of a fixture, so that a grammar change cannot quietly turn it
 * into one that no longer has the shape it is here for. */
static TSTree *sf_parse(const char *src, CBMLanguage lang) {
    TSParser *p = ts_parser_new();
    TSTree *t = NULL;
    if (p && ts_parser_set_language(p, cbm_ts_language(lang))) {
        t = ts_parser_parse_string(p, NULL, src, (uint32_t)strlen(src));
    }
    if (p) {
        ts_parser_delete(p);
    }
    return t;
}

/* Whether an ERROR node lies below a node of `kind` (`inside`: one is above). */
static bool sf_error_under(TSNode n, const char *kind, bool inside) {
    if (inside && ts_node_is_error(n)) {
        return true;
    }
    bool in = inside || strcmp(ts_node_type(n), kind) == 0;
    uint32_t c = ts_node_child_count(n);
    for (uint32_t i = 0; i < c; i++) {
        if (sf_error_under(ts_node_child(n, i), kind, in)) {
            return true;
        }
    }
    return false;
}

/* Whether the last node in depth-first order lies inside an ERROR node. */
static bool sf_ends_in_error(TSNode n) {
    bool in = false;
    for (;;) {
        in = in || ts_node_is_error(n);
        uint32_t c = ts_node_child_count(n);
        if (c == 0) {
            return in;
        }
        n = ts_node_child(n, c - 1);
    }
}

/* A parse error inside a qualified reference: the walk does not descend into
 * the reference, so neither route meets the error as a node; the tree's
 * trailing OPAQUE is its one opaque event. */
static const char SF_ERROR_IN_REF[] = "syntax = \"proto3\";\n"
                                      "service S { rpc G(a.b!.C) returns (D); }\n";
/* The only error is a MISSING token: no ERROR node, one trailing OPAQUE. */
static const char SF_MISSING[] = "syntax = \"proto3\";\nmessage A { string s = 1 }\n";
/* The file ends inside an ERROR: the trailing OPAQUE is emitted with the
 * errors still open around the walk's last node, so it is CONDITIONAL. */
static const char SF_ENDS_IN_ERROR[] = "syntax = \"proto3\";\n"
                                       "message A { string s = 1; }\n"
                                       "message B { int32 x = 2; !!!";
/* Comments everywhere (extras), a service naming one declared after it, three
 * levels of nesting, a comment inside a reference. */
static const char SF_SHAPES[] = "// before everything\n"
                                "syntax = \"proto3\";\n"
                                "package p.q; // after the package\n"
                                "import \"r/s.proto\"; /* between */ import public \"r/t.proto\";\n"
                                "service Early { rpc Get(Late.Req) returns (.p.q.Out.Mid.In); }\n"
                                "message Out {\n"
                                "  // nested three deep\n"
                                "  message Mid { message In { Out back = 1; Mid.In self = 2; } }\n"
                                "  Mid.In deep = 2;\n"
                                "  a/*inside*/.b.C commented = 3;\n"
                                "  enum E { E_ZERO = 0; }\n"
                                "}\n"
                                "service Late { rpc Put(Out) returns (Out.Mid); }\n";

TEST(scope_facts_one_traversal_matches_the_walk_alone) {
    static const char parse_error[] = "syntax = \"proto3\";\n"
                                      "package p;\n"
                                      "message A { string s = 1; !!! }\n"
                                      "message B { string t = 1; }\n";
    const char *const fixtures[] = {SF_PROTO,         parse_error, SF_SHAPES, SF_ERROR_IN_REF,
                                    SF_ENDS_IN_ERROR, SF_MISSING};
    for (size_t i = 0; i < sizeof(fixtures) / sizeof(fixtures[0]); i++) {
        ASSERT_EQ(sf_same_both_ways(fixtures[i], CBM_LANG_PROTOBUF, "f.proto"), 0);
    }
    /* the unsorted seam takes effect: Outer's definition is emitted before
     * the Inner one it holds, and the sort puts Inner first */
    sf_route_t sorted;
    sf_route_t emitted;
    sf_route(SF_PROTO, CBM_LANG_PROTOBUF, "f.proto", false, false, &sorted);
    sf_route(SF_PROTO, CBM_LANG_PROTOBUF, "f.proto", false, true, &emitted);
    ASSERT_STR_NEQ(sorted.events, emitted.events);

    TSTree *t = sf_parse(SF_ERROR_IN_REF, CBM_LANG_PROTOBUF);
    ASSERT_NOT_NULL(t);
    bool error_in_ref = sf_error_under(ts_tree_root_node(t), "message_or_enum_type", false);
    ts_tree_delete(t);
    ASSERT_TRUE(error_in_ref);
    sf_route_t run;
    sf_route(SF_ERROR_IN_REF, CBM_LANG_PROTOBUF, "f.proto", false, false, &run);
    ASSERT_EQ(run.opaque, 1);

    t = sf_parse(SF_MISSING, CBM_LANG_PROTOBUF);
    ASSERT_NOT_NULL(t);
    bool missing_only = ts_node_has_error(ts_tree_root_node(t)) &&
                        !sf_error_under(ts_tree_root_node(t), "source_file", false);
    ts_tree_delete(t);
    ASSERT_TRUE(missing_only);
    sf_route(SF_MISSING, CBM_LANG_PROTOBUF, "f.proto", false, false, &run);
    ASSERT_EQ(run.opaque, 1);

    t = sf_parse(SF_ENDS_IN_ERROR, CBM_LANG_PROTOBUF);
    ASSERT_NOT_NULL(t);
    bool ends_in_error = sf_ends_in_error(ts_tree_root_node(t));
    ts_tree_delete(t);
    ASSERT_TRUE(ends_in_error);
    sf_route(SF_ENDS_IN_ERROR, CBM_LANG_PROTOBUF, "f.proto", false, false, &run);
    ASSERT_GT(run.opaque, 1);
    ASSERT_EQ(run.opaque_unconditional, 0);
    PASS();
}

/* The file ends inside an ERROR that holds qualified references: what the
 * walk emits for them is CONDITIONAL only through that error. */
static const char SF_REFS_IN_ERROR[] = "syntax = \"proto3\";\n"
                                       "message A { string s = 1; }\n"
                                       "message B { c.D x = 2; e.F y = 3; !!!";

/* The 1-based depth-first index of the first node whose parent is of `kind`
 * (0: none); `*seen` counts the nodes passed so far. The unified walk visits
 * every node of a Protobuf tree in this order. */
static uint32_t sf_first_child_of(TSNode n, const char *kind, bool parent_is, uint32_t *seen) {
    (*seen)++;
    if (parent_is) {
        return *seen;
    }
    bool is = strcmp(ts_node_type(n), kind) == 0;
    uint32_t c = ts_node_child_count(n);
    for (uint32_t i = 0; i < c; i++) {
        uint32_t at = sf_first_child_of(ts_node_child(n, i), kind, is, seen);
        if (at) {
            return at;
        }
    }
    return 0;
}

/* The node budget whose cut falls on the first node below a `kind` node of
 * `src`'s own parse (the walk breaks at the node past its budget); 0: none. */
static uint32_t sf_cut_below(const char *src, const char *kind) {
    TSTree *t = sf_parse(src, CBM_LANG_PROTOBUF);
    uint32_t seen = 0;
    uint32_t at = t ? sf_first_child_of(ts_tree_root_node(t), kind, false, &seen) : 0;
    if (t) {
        ts_tree_delete(t);
    }
    return at > 1 ? at - 1 : 0;
}

/* `src` cut by a node budget: the walk is cut, goes on alone and emits, in
 * both orders, what it emits uncut, with the same nodes visited. 0 when so. */
static int sf_cut_matches_whole(const char *src, uint32_t budget) {
    sf_route_t whole[2];
    sf_route(src, CBM_LANG_PROTOBUF, "f.proto", false, false, &whole[0]);
    sf_route(src, CBM_LANG_PROTOBUF, "f.proto", false, true, &whole[1]);
    ASSERT_FALSE(whole[0].truncated);
    ASSERT_EQ(whole[0].solo, 0);
    char text[16];
    snprintf(text, sizeof(text), "%u", budget);
    for (int unsorted = 0; unsorted < 2; unsorted++) {
        cbm_setenv("CBM_TEST_WALK_BUDGET_NODES", text, 1);
        sf_route_t cut;
        sf_route(src, CBM_LANG_PROTOBUF, "f.proto", false, unsorted == 1, &cut);
        cbm_unsetenv("CBM_TEST_WALK_BUDGET_NODES");
        ASSERT_TRUE(cut.ok);
        ASSERT_TRUE(cut.truncated);
        ASSERT_GT(cut.solo, 0);
        ASSERT_STR_EQ(cut.events, whole[unsorted].events);
        ASSERT_EQ(cut.visited, whole[unsorted].visited);
    }
    return 0;
}

/* A node budget stops the unified walk; the scope walk goes on alone from
 * that node to the end and emits what it emits without a budget. Besides
 * early cuts: one on the first node below a reference the walk does not
 * descend into (the walk alone must stay out of it), and in a file ending
 * inside an error, one on the first node inside the error and one below a
 * reference inside it (the walk alone must keep the error open). */
TEST(scope_facts_budget_cut_walk_finishes_alone) {
    const uint32_t early[] = {1, 2, 20, 60};
    for (size_t b = 0; b < sizeof(early) / sizeof(early[0]); b++) {
        ASSERT_EQ(sf_cut_matches_whole(SF_SHAPES, early[b]), 0);
    }
    uint32_t below_ref = sf_cut_below(SF_SHAPES, "message_or_enum_type");
    ASSERT_GT(below_ref, 0);
    ASSERT_EQ(sf_cut_matches_whole(SF_SHAPES, below_ref), 0);

    ASSERT_EQ(sf_same_both_ways(SF_REFS_IN_ERROR, CBM_LANG_PROTOBUF, "f.proto"), 0);
    uint32_t in_error = sf_cut_below(SF_REFS_IN_ERROR, "ERROR");
    uint32_t ref_in_error = sf_cut_below(SF_REFS_IN_ERROR, "message_or_enum_type");
    ASSERT_GT(in_error, 0);
    ASSERT_GT(ref_in_error, in_error);
    ASSERT_EQ(sf_cut_matches_whole(SF_REFS_IN_ERROR, in_error), 0);
    ASSERT_EQ(sf_cut_matches_whole(SF_REFS_IN_ERROR, ref_in_error), 0);
    CBMFileResult *r = sf_extract(SF_REFS_IN_ERROR, CBM_LANG_PROTOBUF, "f.proto");
    ASSERT_NOT_NULL(r);
    const CBMScopeEvent *ref = sf_find(r, CBM_SCOPE_QREF, "e.F", 0);
    ASSERT_NOT_NULL(ref);
    ASSERT_EQ(ref->flags & CBM_SCOPE_CONDITIONAL, CBM_SCOPE_CONDITIONAL);
    cbm_free_result(r);
    PASS();
}

/* The unified walk carries the scope walk, and a language without a spec has
 * no unified walk: every language with a scope row needs a spec. */
TEST(scope_facts_every_row_language_has_a_spec) {
    int rows = 0;
    for (int l = 0; l < CBM_LANG_COUNT; l++) {
        if (cbm_extract_scope_has_row((CBMLanguage)l)) {
            rows++;
            ASSERT_NOT_NULL(cbm_lang_spec((CBMLanguage)l));
        }
    }
    ASSERT_GT(rows, 0);
    PASS();
}

/* No row: nothing begins, so no step, no event, no count on either route. */
TEST(scope_facts_language_without_row_walks_nothing) {
    static const char go[] = "package main\n\nimport \"fmt\"\n\nfunc main() { fmt.Println() }\n";
    for (int solo = 0; solo < 2; solo++) {
        sf_route_t run;
        sf_route(go, CBM_LANG_GO, "main.go", solo == 1, false, &run);
        ASSERT_TRUE(run.ok);
        ASSERT_STR_EQ(run.events, "");
        ASSERT_EQ(run.visited, 0);
        ASSERT_EQ(run.solo, 0);
    }
    PASS();
}

SUITE(scope_facts) {
    RUN_TEST(scope_facts_proto_definitions_includes_references);
    RUN_TEST(scope_facts_language_without_row_records_nothing);
    RUN_TEST(scope_facts_parse_error_is_opaque);
    RUN_TEST(scope_facts_survive_compaction);
    RUN_TEST(scope_facts_append_after_compaction_grows_the_array);
    RUN_TEST(scope_facts_surface_round_trip);
    RUN_TEST(scope_facts_surface_hash_follows_facts_not_bytes);
    RUN_TEST(scope_facts_work_grows_linearly);
    RUN_TEST(scope_facts_one_traversal_matches_the_walk_alone);
    RUN_TEST(scope_facts_budget_cut_walk_finishes_alone);
    RUN_TEST(scope_facts_language_without_row_walks_nothing);
    RUN_TEST(scope_facts_every_row_language_has_a_spec);
}
