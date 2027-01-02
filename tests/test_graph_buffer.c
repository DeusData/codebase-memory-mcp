/*
 * test_graph_buffer.c — Tests for in-memory graph buffer.
 *
 * RED phase: Tests define expected behavior for node/edge insertion,
 * lookup, dedup, delete, and dump to SQLite.
 */
#include "test_framework.h"
#include "graph_buffer/graph_buffer.h"
#include "foundation/mem_core.h"
#include <stdatomic.h>
#include "store/store.h"
#include "../src/foundation/compat.h"
#include "foundation/compat_fs.h"
#include "foundation/log.h"
#include <stdio.h>
#include <string.h>

/* ── Node operations ───────────────────────────────────────────── */

TEST(gbuf_create_free) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test-proj", "/tmp/repo");
    ASSERT_NOT_NULL(gb);
    ASSERT_EQ(cbm_gbuf_node_count(gb), 0);
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 0);
    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_free_null) {
    cbm_gbuf_free(NULL); /* should not crash */
    PASS();
}

TEST(gbuf_upsert_node) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t id = cbm_gbuf_upsert_node(gb, "Function", "main", "pkg.main", "main.go", 1, 10, "{}");
    ASSERT_GT(id, 0);
    ASSERT_EQ(cbm_gbuf_node_count(gb), 1);

    const cbm_gbuf_node_t *n = cbm_gbuf_find_by_qn(gb, "pkg.main");
    ASSERT_NOT_NULL(n);
    ASSERT_STR_EQ(n->label, "Function");
    ASSERT_STR_EQ(n->name, "main");
    ASSERT_STR_EQ(n->qualified_name, "pkg.main");
    ASSERT_STR_EQ(n->file_path, "main.go");
    ASSERT_EQ(n->start_line, 1);
    ASSERT_EQ(n->end_line, 10);
    ASSERT_EQ(n->id, id);

    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_upsert_updates) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t id1 = cbm_gbuf_upsert_node(gb, "Function", "main", "pkg.main", "main.go", 1, 10, "{}");
    /* Upsert same QN with different fields */
    int64_t id2 = cbm_gbuf_upsert_node(gb, "Method", "main", "pkg.main", "main.go", 5, 20,
                                       "{\"key\":\"val\"}");
    ASSERT_EQ(id1, id2);                   /* same temp ID */
    ASSERT_EQ(cbm_gbuf_node_count(gb), 1); /* still one node */

    const cbm_gbuf_node_t *n = cbm_gbuf_find_by_qn(gb, "pkg.main");
    ASSERT_NOT_NULL(n);
    ASSERT_STR_EQ(n->label, "Method"); /* updated */
    ASSERT_EQ(n->end_line, 20);        /* updated */

    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_swift_declaration_and_extension_keep_both_markers) {
    const char *declaration = "{\"swift_type_path\":\"Service\",\"swift_extension\":null,"
                              "\"base_classes\":[\"Base\"],\"docstring\":\"Nominal type\"}";
    const char *extension =
        "{\"swift_extension\":\"Service\",\"swift_type_path\":null,\"base_classes\":[]}";
    for (int merge = 0; merge < 2; merge++) {
        for (int reverse = 0; reverse < 2; reverse++) {
            for (int extension_first = 0; extension_first < 2; extension_first++) {
                cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
                cbm_gbuf_t *worker = merge ? cbm_gbuf_new("test", "/tmp") : NULL;
                ASSERT_NOT_NULL(gb);
                for (int i = 0; i < 2; i++) {
                    bool is_extension = (i == reverse);
                    int line = (is_extension == (extension_first != 0)) ? 1 : 10;
                    cbm_gbuf_t *target = merge && i ? worker : gb;
                    ASSERT_GT(cbm_gbuf_upsert_node(target, "Class", "Service", "test.Types.Service",
                                                   "Types.swift", line, line + 2,
                                                   is_extension ? extension : declaration),
                              0);
                }
                if (merge) {
                    cbm_gbuf_merge(gb, worker);
                }
                const cbm_gbuf_node_t *node = cbm_gbuf_find_by_qn(gb, "test.Types.Service");
                ASSERT_NOT_NULL(node);
                ASSERT_NOT_NULL(strstr(node->properties_json, "\"swift_type_path\":\"Service\""));
                ASSERT_NOT_NULL(strstr(node->properties_json, "\"swift_extension\":\"Service\""));
                ASSERT_NOT_NULL(strstr(node->properties_json, "\"base_classes\":[\"Base\"]"));
                ASSERT_NOT_NULL(strstr(node->properties_json, "\"docstring\":\"Nominal type\""));
                cbm_gbuf_free(worker);
                cbm_gbuf_free(gb);
            }
        }
    }
    PASS();
}

TEST(gbuf_partial_class_keeps_losing_partial_base_classes) {
    /* VB.NET partial classes: the same-file collision rule keeps the LAST
     * partial's span/props; the Inherits clause usually sits in an earlier
     * partial. Its base_classes must survive on the winning node. */
    const char *with_bases = "{\"base_classes\":[\"RMHomeConstBase\"],\"partial\":\"true\"}";
    const char *empty_partial = "{\"variants\":[],\"partial\":\"true\"}";
    const char *with_other = "{\"base_classes\":[\"ICloneable\"],\"partial\":\"true\"}";
    /* 1. bases in the losing (earlier) partial → unioned into the winner */
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    cbm_gbuf_upsert_node(gb, "Class", "RMHomeConst", "test.Mod.RMHomeConst", "RMHomeConst.vb", 34,
                         41, with_bases);
    cbm_gbuf_upsert_node(gb, "Class", "RMHomeConst", "test.Mod.RMHomeConst", "RMHomeConst.vb", 45,
                         54, empty_partial);
    const cbm_gbuf_node_t *n = cbm_gbuf_find_by_qn(gb, "test.Mod.RMHomeConst");
    ASSERT_NOT_NULL(n);
    ASSERT_EQ(n->start_line, 45); /* last partial wins the span */
    ASSERT_NOT_NULL(strstr(n->properties_json, "\"base_classes\":[\"RMHomeConstBase\"]"));
    cbm_gbuf_free(gb);
    /* 2. both partials carry bases → union without duplicates */
    gb = cbm_gbuf_new("test", "/tmp");
    cbm_gbuf_upsert_node(gb, "Class", "C", "test.Mod.C", "C.vb", 10, 20, with_bases);
    cbm_gbuf_upsert_node(gb, "Class", "C", "test.Mod.C", "C.vb", 30, 40, with_other);
    cbm_gbuf_upsert_node(gb, "Class", "C", "test.Mod.C", "C.vb", 50, 60, with_bases);
    n = cbm_gbuf_find_by_qn(gb, "test.Mod.C");
    ASSERT_NOT_NULL(n);
    ASSERT_NOT_NULL(strstr(n->properties_json, "\"RMHomeConstBase\""));
    ASSERT_NOT_NULL(strstr(n->properties_json, "\"ICloneable\""));
    ASSERT_NULL(strstr(n->properties_json, "\"RMHomeConstBase\",\"RMHomeConstBase\""));
    cbm_gbuf_free(gb);
    /* 3. winner already has the only bases → props unchanged in content */
    gb = cbm_gbuf_new("test", "/tmp");
    cbm_gbuf_upsert_node(gb, "Class", "C", "test.Mod.C", "C.vb", 10, 20, empty_partial);
    cbm_gbuf_upsert_node(gb, "Class", "C", "test.Mod.C", "C.vb", 30, 40, with_bases);
    n = cbm_gbuf_find_by_qn(gb, "test.Mod.C");
    ASSERT_NOT_NULL(n);
    ASSERT_NOT_NULL(strstr(n->properties_json, "\"base_classes\":[\"RMHomeConstBase\"]"));
    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_non_partial_collision_keeps_one_base) {
    /* Two same-named classes in one file that are NOT partial parts (Python
     * classes in try/except branches, C++ types under #if): the winner keeps
     * only its own base list; the loser's base must not leak onto it. */
    const char *first = "{\"base_classes\":[\"BaseA\"]}";
    const char *second = "{\"base_classes\":[\"BaseB\"]}";
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    cbm_gbuf_upsert_node(gb, "Class", "Dup", "test.mod.Dup", "dup.py", 10, 20, first);
    cbm_gbuf_upsert_node(gb, "Class", "Dup", "test.mod.Dup", "dup.py", 30, 40, second);
    const cbm_gbuf_node_t *n = cbm_gbuf_find_by_qn(gb, "test.mod.Dup");
    ASSERT_NOT_NULL(n);
    ASSERT_EQ(n->start_line, 30);
    ASSERT_NOT_NULL(strstr(n->properties_json, "\"base_classes\":[\"BaseB\"]"));
    ASSERT_NULL(strstr(n->properties_json, "BaseA"));
    cbm_gbuf_free(gb);
    /* One part marked partial, the other not: still no union. */
    gb = cbm_gbuf_new("test", "/tmp");
    cbm_gbuf_upsert_node(gb, "Class", "Dup", "test.mod.Dup", "dup.vb", 10, 20,
                         "{\"base_classes\":[\"BaseA\"],\"partial\":\"true\"}");
    cbm_gbuf_upsert_node(gb, "Class", "Dup", "test.mod.Dup", "dup.vb", 30, 40, second);
    n = cbm_gbuf_find_by_qn(gb, "test.mod.Dup");
    ASSERT_NOT_NULL(n);
    ASSERT_NOT_NULL(strstr(n->properties_json, "\"base_classes\":[\"BaseB\"]"));
    ASSERT_NULL(strstr(n->properties_json, "BaseA"));
    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_partial_class_merge_stress) {
    /* Scale repro for the 3E crash: many same-QN collisions with and
     * without base_classes, mixed spans and labels, one buffer. ASan
     * catches a heap slip the happy-path test cannot see. */
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    ASSERT_NOT_NULL(gb);
    char props[256];
    for (int i = 0; i < 20000; i++) {
        int qn = i % 97; /* ~206 collisions per QN */
        char name[32];
        snprintf(name, sizeof(name), "test.Mod.C%d", qn);
        switch (i % 4) {
        case 0:
            snprintf(props, sizeof(props), "{\"base_classes\":[\"Base%d\"],\"partial\":\"true\"}",
                     qn % 5);
            break;
        case 1:
            snprintf(
                props, sizeof(props),
                "{\"base_classes\":[\"Base%d\",\"IFoo\"],\"variants\":[],\"partial\":\"true\"}",
                qn % 5);
            break;
        case 2:
            snprintf(props, sizeof(props), "{\"lines\":%d,\"partial\":\"true\"}", i);
            break;
        default:
            snprintf(props, sizeof(props), "{\"partial\":\"true\"}");
            break;
        }
        ASSERT_GT(cbm_gbuf_upsert_node(gb, "Class", name, name, "C.vb", i + 1, i + 2, props), 0);
    }
    for (int qn = 0; qn < 97; qn++) {
        char name[32];
        snprintf(name, sizeof(name), "test.Mod.C%d", qn);
        const cbm_gbuf_node_t *n = cbm_gbuf_find_by_qn(gb, name);
        ASSERT_NOT_NULL(n);
        ASSERT_NOT_NULL(strstr(n->properties_json, "\"base_classes\""));
    }
    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_find_by_id) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t id = cbm_gbuf_upsert_node(gb, "Function", "foo", "pkg.foo", "foo.go", 1, 5, "{}");

    const cbm_gbuf_node_t *n = cbm_gbuf_find_by_id(gb, id);
    ASSERT_NOT_NULL(n);
    ASSERT_STR_EQ(n->name, "foo");

    /* Not found */
    ASSERT_NULL(cbm_gbuf_find_by_id(gb, 999));

    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_find_by_label) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    cbm_gbuf_upsert_node(gb, "Function", "foo", "pkg.foo", "f.go", 1, 5, "{}");
    cbm_gbuf_upsert_node(gb, "Function", "bar", "pkg.bar", "f.go", 6, 10, "{}");
    cbm_gbuf_upsert_node(gb, "Class", "Baz", "pkg.Baz", "f.go", 11, 20, "{}");

    const cbm_gbuf_node_t **nodes = NULL;
    int count = 0;
    int rc = cbm_gbuf_find_by_label(gb, "Function", &nodes, &count);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(count, 2);

    rc = cbm_gbuf_find_by_label(gb, "Class", &nodes, &count);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(count, 1);

    rc = cbm_gbuf_find_by_label(gb, "Module", &nodes, &count);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(count, 0);

    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_find_by_name) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    cbm_gbuf_upsert_node(gb, "Function", "main", "a.main", "a.go", 1, 5, "{}");
    cbm_gbuf_upsert_node(gb, "Function", "main", "b.main", "b.go", 1, 5, "{}");

    const cbm_gbuf_node_t **nodes = NULL;
    int count = 0;
    int rc = cbm_gbuf_find_by_name(gb, "main", &nodes, &count);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(count, 2);

    cbm_gbuf_free(gb);
    PASS();
}

/* How many nodes cbm_gbuf_find_by_name lists for `name`. */
static int gbuf_named(const cbm_gbuf_t *gb, const char *name) {
    const cbm_gbuf_node_t **nodes = NULL;
    int count = -1;
    return cbm_gbuf_find_by_name(gb, name, &nodes, &count) == 0 ? count : -1;
}

/* Two files define one qualified name, one of them as a member signature: the other
 * keeps the node, whichever comes first, on an upsert and on a merge. */
TEST(gbuf_named_definition_keeps_the_node_from_a_typed_only_one) {
    static const char *const marked = "{\"generated\":\"signature\",\"typed_only\":\"true\"}";
    static const char *const paths[] = {"Port.ts", "Port.tsx"};
    static const int lines[] = {9, 2};
    for (int run = 0; run < 4; run++) {
        int first = run % 2;
        bool merge = run >= 2;
        cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
        cbm_gbuf_t *worker = cbm_gbuf_new("test", "/tmp");
        ASSERT_NOT_NULL(gb);
        ASSERT_NOT_NULL(worker);
        for (int k = 0; k < 2; k++) {
            int i = k ? !first : first;
            ASSERT_GT(cbm_gbuf_upsert_node(k && merge ? worker : gb, "Method", "stop",
                                           "m.Port.stop", paths[i], lines[i], lines[i] + i,
                                           i ? "{}" : marked),
                      0);
        }
        if (merge) {
            ASSERT_EQ(cbm_gbuf_merge(gb, worker), 0);
        }
        const cbm_gbuf_node_t *node = cbm_gbuf_find_by_qn(gb, "m.Port.stop");
        ASSERT_NOT_NULL(node);
        ASSERT_STR_EQ(node->file_path, "Port.tsx");
        ASSERT_EQ(node->start_line, 2);
        ASSERT_EQ(gbuf_named(gb, "stop"), 1);
        cbm_gbuf_free(worker);
        cbm_gbuf_free(gb);
    }
    PASS();
}

/* Three definitions of one qualified name, two of them in one file, and one of these
 * reached by typed rules only (a constructor's option callback): the same one keeps
 * the node in all six orders of arrival. */
TEST(gbuf_node_of_a_shared_name_does_not_depend_on_the_order) {
    static const struct {
        const char *path;
        int line;
        const char *props;
    } defs[] = {{"foo.js", 3, "{}"},
                {"foo.js", 9, "{\"typed_only\":\"true\"}"},
                {"foo.ts", 1, "{}"}};
    static const int orders[6][3] = {{0, 1, 2}, {0, 2, 1}, {1, 0, 2},
                                     {1, 2, 0}, {2, 0, 1}, {2, 1, 0}};
    for (int run = 0; run < 12; run++) {
        const int *order = orders[run % 6];
        bool merge = run >= 6;
        cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
        ASSERT_NOT_NULL(gb);
        for (int k = 0; k < 3; k++) {
            int i = order[k];
            cbm_gbuf_t *worker = merge ? cbm_gbuf_new("test", "/tmp") : gb;
            ASSERT_NOT_NULL(worker);
            ASSERT_GT(cbm_gbuf_upsert_node(worker, "Function", "stop", "m.foo.stop", defs[i].path,
                                           defs[i].line, defs[i].line, defs[i].props),
                      0);
            if (merge) {
                ASSERT_EQ(cbm_gbuf_merge(gb, worker), 0);
                cbm_gbuf_free(worker);
            }
        }
        const cbm_gbuf_node_t *node = cbm_gbuf_find_by_qn(gb, "m.foo.stop");
        ASSERT_NOT_NULL(node);
        ASSERT_STR_EQ(node->file_path, "foo.js");
        ASSERT_EQ(node->start_line, 9);
        cbm_gbuf_free(gb);
    }
    PASS();
}

TEST(gbuf_typed_only_node_not_found_by_name) {
    /* Name-strategy exclusion (cbm.h CBM_PROP_TYPED_ONLY): a node only typed
     * rules reach is found by qualified name and by label, never by name, so a
     * resolver that looks names up in the buffer answers as it does without
     * the node. The mark is followed through insertion, an upsert that clears
     * or sets it, and a merge that clears or sets it or adds a marked node. */
    const char *marked = "{\"generated\":\"local\",\"typed_only\":\"true\"}";
    const char *const in_text[] = {"{\"docstring\":\"typed_only true\"}",
                                   "{\"note\":\"\\\"typed_only\\\":\\\"true\\\"\"}"};
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    ASSERT_GT(cbm_gbuf_upsert_node(gb, "Method", "close", "m.Real.close", "m.ts", 1, 3, "{}"), 0);
    ASSERT_GT(cbm_gbuf_upsert_node(gb, "Method", "close", "m.close", "m.ts", 5, 6, marked), 0);
    ASSERT_EQ(gbuf_named(gb, "close"), 1);
    const cbm_gbuf_node_t **nodes = NULL;
    int count = 0;
    ASSERT_EQ(cbm_gbuf_find_by_name(gb, "close", &nodes, &count), 0);
    ASSERT_STR_EQ(nodes[0]->qualified_name, "m.Real.close");
    ASSERT_TRUE(cbm_gbuf_node_name_lookup(nodes[0]));
    const cbm_gbuf_node_t *local = cbm_gbuf_find_by_qn(gb, "m.close");
    ASSERT_NOT_NULL(local);
    ASSERT_FALSE(cbm_gbuf_node_name_lookup(local));
    ASSERT_FALSE(cbm_gbuf_node_name_lookup(NULL));
    ASSERT_EQ(cbm_gbuf_find_by_label(gb, "Method", &nodes, &count), 0);
    ASSERT_EQ(count, 2);
    /* The mark is a property, not text inside one. */
    for (int i = 0; i < 2; i++) {
        char qn[32];
        snprintf(qn, sizeof(qn), "m.text%d.close", i);
        ASSERT_GT(cbm_gbuf_upsert_node(gb, "Method", "close", qn, "m.ts", 10 + i, 10 + i,
                                       in_text[i]),
                  0);
    }
    ASSERT_EQ(gbuf_named(gb, "close"), 3);
    /* A generated member (a record's accessor, qn-only in the registry)
     * stays listed by name. */
    ASSERT_GT(cbm_gbuf_upsert_node(gb, "Method", "close", "m.Rec.close", "m.ts", 12, 12,
                                   "{\"generated\":\"record\"}"),
              0);
    ASSERT_EQ(gbuf_named(gb, "close"), 4);
    ASSERT_TRUE(cbm_gbuf_node_name_lookup(cbm_gbuf_find_by_qn(gb, "m.Rec.close")));
    /* Upsert: clearing the mark lists the node, setting it again unlists it. */
    ASSERT_GT(cbm_gbuf_upsert_node(gb, "Method", "close", "m.close", "m.ts", 5, 6, "{}"), 0);
    ASSERT_EQ(gbuf_named(gb, "close"), 5);
    ASSERT_GT(cbm_gbuf_upsert_node(gb, "Method", "close", "m.close", "m.ts", 5, 6, marked), 0);
    ASSERT_EQ(gbuf_named(gb, "close"), 4);
    /* Merge: the same, and a marked node the worker adds stays unlisted. */
    const char *const arrivals[] = {"{}", NULL, NULL};
    const char *const qns[] = {"m.close", "m.close", "m.Box.close"};
    const int want[] = {5, 4, 4};
    for (int i = 0; i < 3; i++) {
        cbm_gbuf_t *worker = cbm_gbuf_new("test", "/tmp");
        ASSERT_NOT_NULL(worker);
        ASSERT_GT(cbm_gbuf_upsert_node(worker, "Method", "close", qns[i], "m.ts", 5, 6,
                                       arrivals[i] ? arrivals[i] : marked),
                  0);
        ASSERT_EQ(cbm_gbuf_merge(gb, worker), 0);
        cbm_gbuf_free(worker);
        ASSERT_EQ(gbuf_named(gb, "close"), want[i]);
    }
    ASSERT_NOT_NULL(cbm_gbuf_find_by_qn(gb, "m.Box.close"));
    cbm_gbuf_free(gb);
    PASS();
}

/* A Swift declaration and its extension share one QN, and the survivor keeps
 * the declaration's properties whichever wins the span
 * (gb_swift_type_props), so the declaration's typed-only mark is the
 * survivor's mark. The name index follows it in every arrival order, on
 * upsert and on merge, also when the existing node wins and its properties
 * are replaced in place: a marked declaration leaves the node unlisted by
 * name, a marked extension beside an unmarked declaration leaves it listed. */
TEST(gbuf_swift_merge_keeps_the_name_index_on_the_mark) {
    const char *const declarations[] = {
        "{\"swift_type_path\":\"Service\",\"swift_extension\":null,\"typed_only\":\"true\"}",
        "{\"swift_type_path\":\"Service\",\"swift_extension\":null}"};
    const char *const extensions[] = {
        "{\"swift_extension\":\"Service\",\"swift_type_path\":null}",
        "{\"swift_extension\":\"Service\",\"swift_type_path\":null,\"typed_only\":\"true\"}"};
    const int want[] = {0, 1};
    for (int marked = 0; marked < 2; marked++) {
        for (int merge = 0; merge < 2; merge++) {
            for (int reverse = 0; reverse < 2; reverse++) {
                for (int extension_first = 0; extension_first < 2; extension_first++) {
                    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
                    cbm_gbuf_t *worker = merge ? cbm_gbuf_new("test", "/tmp") : NULL;
                    ASSERT_NOT_NULL(gb);
                    for (int i = 0; i < 2; i++) {
                        bool is_extension = (i == reverse);
                        int line = (is_extension == (extension_first != 0)) ? 1 : 10;
                        cbm_gbuf_t *target = merge && i ? worker : gb;
                        ASSERT_GT(cbm_gbuf_upsert_node(
                                      target, "Class", "Service", "test.Types.Service",
                                      "Types.swift", line, line + 2,
                                      is_extension ? extensions[marked] : declarations[marked]),
                                  0);
                    }
                    if (merge) {
                        ASSERT_EQ(cbm_gbuf_merge(gb, worker), 0);
                    }
                    const cbm_gbuf_node_t *node = cbm_gbuf_find_by_qn(gb, "test.Types.Service");
                    ASSERT_NOT_NULL(node);
                    ASSERT_EQ(cbm_gbuf_node_name_lookup(node) ? 1 : 0, want[marked]);
                    ASSERT_EQ(gbuf_named(gb, "Service"), want[marked]);
                    cbm_gbuf_free(worker);
                    cbm_gbuf_free(gb);
                }
            }
        }
    }
    PASS();
}

/* The typed-only mark is kept as the node's flag, set with its properties
 * text: the property setter moves the node out of the name index when the
 * mark appears and back when it goes, and a worker buffer's flag survives the
 * merge (copied, not searched again). */
TEST(gbuf_property_setter_keeps_the_name_index_on_the_mark) {
    const char *marked = "{\"generated\":\"local\",\"typed_only\":\"true\"}";
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    ASSERT_NOT_NULL(gb);
    int64_t id = cbm_gbuf_upsert_node(gb, "Function", "relay", "m.relay", "m.ts", 1, 2, "{}");
    ASSERT_GT(id, 0);
    cbm_gbuf_node_t *n = (cbm_gbuf_node_t *)cbm_gbuf_find_by_id(gb, id);
    ASSERT_NOT_NULL(n);
    ASSERT_EQ(gbuf_named(gb, "relay"), 1);
    ASSERT_EQ(cbm_gbuf_node_set_properties_json(gb, n, marked), 0);
    ASSERT_TRUE(n->typed_only);
    ASSERT_FALSE(cbm_gbuf_node_name_lookup(n));
    ASSERT_EQ(gbuf_named(gb, "relay"), 0);
    ASSERT_EQ(cbm_gbuf_node_set_properties_json(gb, n, "{\"importance\":0.5}"), 0);
    ASSERT_FALSE(n->typed_only);
    ASSERT_TRUE(cbm_gbuf_node_name_lookup(n));
    ASSERT_EQ(gbuf_named(gb, "relay"), 1);
    /* The same text again changes nothing: one entry, not two. */
    ASSERT_EQ(cbm_gbuf_node_set_properties_json(gb, n, "{\"importance\":0.6}"), 0);
    ASSERT_EQ(gbuf_named(gb, "relay"), 1);
    /* A worker buffer (no name index) flags its node; the merge copies it. */
    _Atomic int64_t ids;
    atomic_init(&ids, (int64_t)1000);
    cbm_gbuf_t *w = cbm_gbuf_new_worker("test", "/tmp", &ids);
    ASSERT_NOT_NULL(w);
    ASSERT_GT(cbm_gbuf_upsert_node(w, "Function", "relay", "m.other.relay", "m.ts", 5, 6, marked),
              0);
    ASSERT_EQ(cbm_gbuf_merge(gb, w), 0);
    cbm_gbuf_free(w);
    const cbm_gbuf_node_t *merged = cbm_gbuf_find_by_qn(gb, "m.other.relay");
    ASSERT_NOT_NULL(merged);
    ASSERT_TRUE(merged->typed_only);
    ASSERT_EQ(gbuf_named(gb, "relay"), 1);
    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_delete_by_label) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t f1 = cbm_gbuf_upsert_node(gb, "Function", "foo", "pkg.foo", "f.go", 1, 5, "{}");
    int64_t f2 = cbm_gbuf_upsert_node(gb, "Function", "bar", "pkg.bar", "f.go", 6, 10, "{}");
    cbm_gbuf_upsert_node(gb, "Class", "Baz", "pkg.Baz", "f.go", 11, 20, "{}");

    /* Add edge between functions */
    cbm_gbuf_insert_edge(gb, f1, f2, "CALLS", "{}");
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 1);

    /* Delete all functions — should cascade-delete the CALLS edge */
    cbm_gbuf_delete_by_label(gb, "Function");
    ASSERT_EQ(cbm_gbuf_node_count(gb), 1); /* only Class remains */
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 0); /* edge cascade-deleted */

    ASSERT_NULL(cbm_gbuf_find_by_qn(gb, "pkg.foo"));
    ASSERT_NULL(cbm_gbuf_find_by_qn(gb, "pkg.bar"));
    ASSERT_NOT_NULL(cbm_gbuf_find_by_qn(gb, "pkg.Baz"));

    cbm_gbuf_free(gb);
    PASS();
}

/* ── Edge operations ───────────────────────────────────────────── */

TEST(gbuf_insert_edge) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t n1 = cbm_gbuf_upsert_node(gb, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    int64_t n2 = cbm_gbuf_upsert_node(gb, "Function", "b", "pkg.b", "f.go", 6, 10, "{}");

    int64_t eid = cbm_gbuf_insert_edge(gb, n1, n2, "CALLS", "{}");
    ASSERT_GT(eid, 0);
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 1);

    cbm_gbuf_free(gb);
    PASS();
}

#if defined(CBM_MEM_TEST_API) && CBM_MEM_TEST_API
TEST(gbuf_edge_append_oom_is_not_success) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    ASSERT_NOT_NULL(gb);
    int64_t source = cbm_gbuf_upsert_node(gb, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    int64_t target = cbm_gbuf_upsert_node(gb, "Function", "b", "pkg.b", "f.go", 6, 10, "{}");
    ASSERT_GT(source, 0);
    ASSERT_GT(target, 0);
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 0);

    /* A fresh graph has no edge-array storage. Its first edge insertion must
     * grow that primary array before registering any secondary edge indexes. */
    cbm_mem_test_fail_next_realloc(CBM_MEM_CLASS_DYN_ARRAY);
    int64_t failed = cbm_gbuf_insert_edge(gb, source, target, "CALLS", "{}");
    bool injected = cbm_mem_test_reset_realloc_failure();
    int after_failure = cbm_gbuf_edge_count(gb);

    /* A failed append must not leave a dedup entry that makes retry appear to
     * succeed while the array used by dump still contains no edge. */
    int64_t retry = cbm_gbuf_insert_edge(gb, source, target, "CALLS", "{}");
    int after_retry = cbm_gbuf_edge_count(gb);
    cbm_gbuf_free(gb);

    ASSERT(injected);
    ASSERT_EQ(failed, 0);
    ASSERT_EQ(after_failure, 0);
    ASSERT_GT(retry, 0);
    ASSERT_EQ(after_retry, 1);
    PASS();
}
#endif

TEST(gbuf_edge_dedup) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t n1 = cbm_gbuf_upsert_node(gb, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    int64_t n2 = cbm_gbuf_upsert_node(gb, "Function", "b", "pkg.b", "f.go", 6, 10, "{}");

    int64_t eid1 = cbm_gbuf_insert_edge(gb, n1, n2, "CALLS", "{}");
    int64_t eid2 = cbm_gbuf_insert_edge(gb, n1, n2, "CALLS", "{\"weight\":5}");
    ASSERT_EQ(eid1, eid2); /* same edge, deduped */
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 1);

    /* Different type = different edge */
    int64_t eid3 = cbm_gbuf_insert_edge(gb, n1, n2, "IMPORTS", "{}");
    ASSERT_NEQ(eid1, eid3);
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 2);

    cbm_gbuf_free(gb);
    PASS();
}

/* Properties on a deduped edge must not depend on arrival order.
 *
 * confidence/strategy/via are not part of the edge key, and the same logical
 * CALLS edge is legitimately minted by two strategies (LSP resolution and
 * registry-textual matching) carrying different values. Per-worker edge buffers
 * merge in worker-slot order, so an arrival-order-dependent merge makes the
 * stored attributes a function of thread scheduling. Insert the same pair of
 * blobs in both orders; the stored properties must match. */
TEST(gbuf_edge_props_merge_is_order_independent) {
    const char *lsp = "{\"callee\":\"f\",\"confidence\":0.95,\"strategy\":\"lsp\"}";
    const char *txt = "{\"callee\":\"f\",\"confidence\":0.40,\"strategy\":\"registry\"}";

    cbm_gbuf_t *fwd = cbm_gbuf_new("test", "/tmp");
    int64_t a1 = cbm_gbuf_upsert_node(fwd, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    int64_t b1 = cbm_gbuf_upsert_node(fwd, "Function", "b", "pkg.b", "f.go", 6, 10, "{}");
    cbm_gbuf_insert_edge(fwd, a1, b1, "CALLS", lsp);
    cbm_gbuf_insert_edge(fwd, a1, b1, "CALLS", txt);

    cbm_gbuf_t *rev = cbm_gbuf_new("test", "/tmp");
    int64_t a2 = cbm_gbuf_upsert_node(rev, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    int64_t b2 = cbm_gbuf_upsert_node(rev, "Function", "b", "pkg.b", "f.go", 6, 10, "{}");
    cbm_gbuf_insert_edge(rev, a2, b2, "CALLS", txt);
    cbm_gbuf_insert_edge(rev, a2, b2, "CALLS", lsp);

    const cbm_gbuf_edge_t **fe = NULL;
    const cbm_gbuf_edge_t **re = NULL;
    int fc = 0;
    int rc = 0;
    cbm_gbuf_find_edges_by_type(fwd, "CALLS", &fe, &fc);
    cbm_gbuf_find_edges_by_type(rev, "CALLS", &re, &rc);
    ASSERT_EQ(fc, 1);
    ASSERT_EQ(rc, 1);
    ASSERT_STR_EQ(fe[0]->properties_json, re[0]->properties_json);

    cbm_gbuf_free(fwd);
    cbm_gbuf_free(rev);
    PASS();
}

/* The order-independent winner is also the semantically right one: a
 * higher-confidence discovery outranks a lower-confidence one regardless of
 * which arrived first. */
TEST(gbuf_edge_props_merge_prefers_higher_confidence) {
    const char *lsp = "{\"callee\":\"f\",\"confidence\":0.95,\"strategy\":\"lsp\"}";
    const char *txt = "{\"callee\":\"f\",\"confidence\":0.40,\"strategy\":\"registry\"}";

    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t a = cbm_gbuf_upsert_node(gb, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    int64_t b = cbm_gbuf_upsert_node(gb, "Function", "b", "pkg.b", "f.go", 6, 10, "{}");
    cbm_gbuf_insert_edge(gb, a, b, "CALLS", lsp);
    cbm_gbuf_insert_edge(gb, a, b, "CALLS", txt); /* lower confidence, arrives last */

    const cbm_gbuf_edge_t **edges = NULL;
    int count = 0;
    cbm_gbuf_find_edges_by_type(gb, "CALLS", &edges, &count);
    ASSERT_EQ(count, 1);
    ASSERT_TRUE(strstr(edges[0]->properties_json, "\"strategy\":\"lsp\"") != NULL);

    cbm_gbuf_free(gb);
    PASS();
}

/* A confidence the code cannot read is not evidence of anything, so it must
 * not outrank an edge that simply carries no confidence at all.
 *
 * edge_props_confidence answers -1 for "absent" so that any real confidence
 * beats it. strtod answers 0.0 for text it cannot read, so an unreadable
 * value used to come back as a real confidence of zero -- which beats -1 and
 * displaced the stored blob. The function's own comment already promised
 * that "absent/unparseable reads as -1"; only the absent half was true. */
TEST(gbuf_edge_props_unreadable_confidence_does_not_displace_absent) {
    const char *no_conf = "{\"callee\":\"f\",\"strategy\":\"lsp\"}";
    const char *bad_conf = "{\"callee\":\"f\",\"confidence\":null,\"strategy\":\"registry\"}";

    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t a = cbm_gbuf_upsert_node(gb, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    int64_t b = cbm_gbuf_upsert_node(gb, "Function", "b", "pkg.b", "f.go", 6, 10, "{}");
    cbm_gbuf_insert_edge(gb, a, b, "CALLS", no_conf);
    cbm_gbuf_insert_edge(gb, a, b, "CALLS", bad_conf); /* unreadable, arrives last */

    const cbm_gbuf_edge_t **edges = NULL;
    int count = 0;
    cbm_gbuf_find_edges_by_type(gb, "CALLS", &edges, &count);
    ASSERT_EQ(count, 1);
    ASSERT_TRUE(strstr(edges[0]->properties_json, "\"strategy\":\"lsp\"") != NULL);

    cbm_gbuf_free(gb);
    PASS();
}

/* Repeat call sites of one callee collapse into one CALLS edge, and the kept
 * blob carries that site's "line" and "args". On equal confidence the
 * earliest call site must win, whatever the arrival order and whichever blob
 * layout wrote it: the sequential pass (pass_calls.c calls_emit_edge) puts
 * "line" before "args", the parallel pass (cbm_pipeline_close_call_props)
 * after. A plain string compare kept "line":20 over "line":10 in the first
 * layout and the call with the greater args in the second. */
TEST(gbuf_calls_edge_keeps_earliest_call_site) {
    const char *seq_10 = "{\"callee\":\"Helper\",\"confidence\":0.95,\"strategy\":\"same_module\","
                         "\"candidates\":1,\"line\":10,\"args\":[{\"i\":0,\"e\":\"a\"}]}";
    const char *seq_20 = "{\"callee\":\"Helper\",\"confidence\":0.95,\"strategy\":\"same_module\","
                         "\"candidates\":1,\"line\":20,\"args\":[{\"i\":0,\"e\":\"b\"}]}";
    const char *par_10 = "{\"callee\":\"Helper\",\"confidence\":0.95,\"strategy\":\"same_module\","
                         "\"candidates\":1,\"args\":[{\"i\":0,\"e\":\"a\"}],\"line\":10}";
    const char *par_20 = "{\"callee\":\"Helper\",\"confidence\":0.95,\"strategy\":\"same_module\","
                         "\"candidates\":1,\"args\":[{\"i\":0,\"e\":\"b\"}],\"line\":20}";
    const char *pairs[][2] = {
        {seq_10, seq_20}, {seq_20, seq_10}, {par_10, par_20}, {par_20, par_10}};
    const char *want[] = {seq_10, seq_10, par_10, par_10};

    for (int i = 0; i < 4; i++) {
        cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
        int64_t a = cbm_gbuf_upsert_node(gb, "Function", "Main", "pkg.Main", "f.go", 1, 30, "{}");
        int64_t b =
            cbm_gbuf_upsert_node(gb, "Function", "Helper", "pkg.Helper", "f.go", 31, 35, "{}");
        cbm_gbuf_insert_edge(gb, a, b, "CALLS", pairs[i][0]);
        cbm_gbuf_insert_edge(gb, a, b, "CALLS", pairs[i][1]);

        const cbm_gbuf_edge_t **edges = NULL;
        int count = 0;
        cbm_gbuf_find_edges_by_type(gb, "CALLS", &edges, &count);
        ASSERT_EQ(count, 1);
        ASSERT_STR_EQ(edges[0]->properties_json, want[i]);
        cbm_gbuf_free(gb);
    }
    PASS();
}

/* A higher confidence still outranks an earlier line. */
TEST(gbuf_calls_edge_confidence_outranks_line) {
    const char *early =
        "{\"callee\":\"f\",\"confidence\":0.40,\"strategy\":\"registry\",\"line\":3}";
    const char *late = "{\"callee\":\"f\",\"confidence\":0.95,\"strategy\":\"lsp\",\"line\":40}";

    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t a = cbm_gbuf_upsert_node(gb, "Function", "a", "pkg.a", "f.go", 1, 50, "{}");
    int64_t b = cbm_gbuf_upsert_node(gb, "Function", "b", "pkg.b", "f.go", 51, 60, "{}");
    cbm_gbuf_insert_edge(gb, a, b, "CALLS", late);
    cbm_gbuf_insert_edge(gb, a, b, "CALLS", early);

    const cbm_gbuf_edge_t **edges = NULL;
    int count = 0;
    cbm_gbuf_find_edges_by_type(gb, "CALLS", &edges, &count);
    ASSERT_EQ(count, 1);
    ASSERT_STR_EQ(edges[0]->properties_json, late);

    cbm_gbuf_free(gb);
    PASS();
}

/* An empty incoming blob must never displace real stored properties. */
TEST(gbuf_edge_props_merge_keeps_existing_on_empty) {
    const char *lsp = "{\"callee\":\"f\",\"confidence\":0.95,\"strategy\":\"lsp\"}";

    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t a = cbm_gbuf_upsert_node(gb, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    int64_t b = cbm_gbuf_upsert_node(gb, "Function", "b", "pkg.b", "f.go", 6, 10, "{}");
    cbm_gbuf_insert_edge(gb, a, b, "CALLS", lsp);
    cbm_gbuf_insert_edge(gb, a, b, "CALLS", "{}");

    const cbm_gbuf_edge_t **edges = NULL;
    int count = 0;
    cbm_gbuf_find_edges_by_type(gb, "CALLS", &edges, &count);
    ASSERT_EQ(count, 1);
    ASSERT_TRUE(strstr(edges[0]->properties_json, "\"strategy\":\"lsp\"") != NULL);

    cbm_gbuf_free(gb);
    PASS();
}

/* #768: two named imports from the same specifier (same source, same target
 * file) must produce two distinct IMPORTS edges, keyed apart by local_name --
 * not collapse into one edge that silently drops whichever import lost the
 * dedup race. Re-inserting the SAME local_name (e.g. an idempotent re-index)
 * must still dedup to one edge. */
TEST(gbuf_imports_multi_symbol_dedup) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t consumer =
        cbm_gbuf_upsert_node(gb, "File", "consumer.ts", "pkg.consumer", "consumer.ts", 1, 1, "{}");
    int64_t lib = cbm_gbuf_upsert_node(gb, "File", "lib.ts", "pkg.lib", "lib.ts", 1, 1, "{}");

    int64_t eid_a = cbm_gbuf_insert_edge(gb, consumer, lib, "IMPORTS", "{\"local_name\":\"A\"}");
    int64_t eid_b = cbm_gbuf_insert_edge(gb, consumer, lib, "IMPORTS", "{\"local_name\":\"B\"}");
    ASSERT_GT(eid_a, 0);
    ASSERT_GT(eid_b, 0);
    ASSERT_NEQ(eid_a, eid_b); /* distinct symbols -> distinct edges */
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 2);

    const cbm_gbuf_edge_t **edges = NULL;
    int count = 0;
    cbm_gbuf_find_edges_by_source_type(gb, consumer, "IMPORTS", &edges, &count);
    ASSERT_EQ(count, 2);
    ASSERT_TRUE(strstr(edges[0]->properties_json, "\"local_name\":\"A\"") != NULL ||
                strstr(edges[1]->properties_json, "\"local_name\":\"A\"") != NULL);
    ASSERT_TRUE(strstr(edges[0]->properties_json, "\"local_name\":\"B\"") != NULL ||
                strstr(edges[1]->properties_json, "\"local_name\":\"B\"") != NULL);

    /* Re-inserting the same symbol (idempotent re-index) still dedups. */
    int64_t eid_a_again =
        cbm_gbuf_insert_edge(gb, consumer, lib, "IMPORTS", "{\"local_name\":\"A\"}");
    ASSERT_EQ(eid_a_again, eid_a);
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 2);

    cbm_gbuf_free(gb);
    PASS();
}

/* #768 hardening: the dedup key lives in a fixed-size stack buffer. Two long
 * local_names sharing a prefix must NOT silently collide when the verbatim
 * key would be truncated — the key builder re-keys oversized local_names with
 * a hash of the FULL name. Determinism must hold: re-inserting the same long
 * name still dedups to the same edge. */
TEST(gbuf_imports_long_local_name_no_collision) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t consumer =
        cbm_gbuf_upsert_node(gb, "File", "consumer.ts", "pkg.consumer", "consumer.ts", 1, 1, "{}");
    int64_t lib = cbm_gbuf_upsert_node(gb, "File", "lib.ts", "pkg.lib", "lib.ts", 1, 1, "{}");

    /* 300-char shared prefix, distinct 4-char tails — a truncated verbatim
     * key keeps only the shared prefix and would merge the two edges. */
    enum { LONG_PREFIX = 300 };
    char name_a[LONG_PREFIX + 8];
    char name_b[LONG_PREFIX + 8];
    memset(name_a, 'x', LONG_PREFIX);
    memset(name_b, 'x', LONG_PREFIX);
    memcpy(name_a + LONG_PREFIX, "AAAA", 5);
    memcpy(name_b + LONG_PREFIX, "BBBB", 5);

    char props_a[512];
    char props_b[512];
    snprintf(props_a, sizeof(props_a), "{\"local_name\":\"%s\"}", name_a);
    snprintf(props_b, sizeof(props_b), "{\"local_name\":\"%s\"}", name_b);

    int64_t eid_a = cbm_gbuf_insert_edge(gb, consumer, lib, "IMPORTS", props_a);
    int64_t eid_b = cbm_gbuf_insert_edge(gb, consumer, lib, "IMPORTS", props_b);
    ASSERT_GT(eid_a, 0);
    ASSERT_GT(eid_b, 0);
    ASSERT_NEQ(eid_a, eid_b); /* prefix-sharing long names stay distinct */
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 2);

    /* Hash re-keying is deterministic: same long name dedups. */
    int64_t eid_a_again = cbm_gbuf_insert_edge(gb, consumer, lib, "IMPORTS", props_a);
    ASSERT_EQ(eid_a_again, eid_a);
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 2);

    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_find_edges_by_source_type) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t a = cbm_gbuf_upsert_node(gb, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    int64_t b = cbm_gbuf_upsert_node(gb, "Function", "b", "pkg.b", "f.go", 6, 10, "{}");
    int64_t c = cbm_gbuf_upsert_node(gb, "Function", "c", "pkg.c", "f.go", 11, 15, "{}");

    cbm_gbuf_insert_edge(gb, a, b, "CALLS", "{}");
    cbm_gbuf_insert_edge(gb, a, c, "CALLS", "{}");
    cbm_gbuf_insert_edge(gb, a, b, "IMPORTS", "{}");

    const cbm_gbuf_edge_t **edges = NULL;
    int count = 0;
    cbm_gbuf_find_edges_by_source_type(gb, a, "CALLS", &edges, &count);
    ASSERT_EQ(count, 2);

    cbm_gbuf_find_edges_by_source_type(gb, a, "IMPORTS", &edges, &count);
    ASSERT_EQ(count, 1);

    cbm_gbuf_find_edges_by_source_type(gb, b, "CALLS", &edges, &count);
    ASSERT_EQ(count, 0);

    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_find_edges_by_target_type) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t a = cbm_gbuf_upsert_node(gb, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    int64_t b = cbm_gbuf_upsert_node(gb, "Function", "b", "pkg.b", "f.go", 6, 10, "{}");

    cbm_gbuf_insert_edge(gb, a, b, "CALLS", "{}");

    const cbm_gbuf_edge_t **edges = NULL;
    int count = 0;
    cbm_gbuf_find_edges_by_target_type(gb, b, "CALLS", &edges, &count);
    ASSERT_EQ(count, 1);

    cbm_gbuf_find_edges_by_target_type(gb, a, "CALLS", &edges, &count);
    ASSERT_EQ(count, 0);

    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_find_edges_by_type) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t a = cbm_gbuf_upsert_node(gb, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    int64_t b = cbm_gbuf_upsert_node(gb, "Function", "b", "pkg.b", "f.go", 6, 10, "{}");

    cbm_gbuf_insert_edge(gb, a, b, "CALLS", "{}");
    cbm_gbuf_insert_edge(gb, b, a, "CALLS", "{}");

    const cbm_gbuf_edge_t **edges = NULL;
    int count = 0;
    cbm_gbuf_find_edges_by_type(gb, "CALLS", &edges, &count);
    ASSERT_EQ(count, 2);

    cbm_gbuf_find_edges_by_type(gb, "IMPORTS", &edges, &count);
    ASSERT_EQ(count, 0);

    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_delete_edges_by_type) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t a = cbm_gbuf_upsert_node(gb, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    int64_t b = cbm_gbuf_upsert_node(gb, "Function", "b", "pkg.b", "f.go", 6, 10, "{}");

    cbm_gbuf_insert_edge(gb, a, b, "CALLS", "{}");
    cbm_gbuf_insert_edge(gb, a, b, "IMPORTS", "{}");
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 2);

    cbm_gbuf_delete_edges_by_type(gb, "CALLS");
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 1);
    ASSERT_EQ(cbm_gbuf_edge_count_by_type(gb, "CALLS"), 0);
    ASSERT_EQ(cbm_gbuf_edge_count_by_type(gb, "IMPORTS"), 1);

    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_edge_count_by_type) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t a = cbm_gbuf_upsert_node(gb, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    int64_t b = cbm_gbuf_upsert_node(gb, "Function", "b", "pkg.b", "f.go", 6, 10, "{}");
    int64_t c = cbm_gbuf_upsert_node(gb, "Function", "c", "pkg.c", "f.go", 11, 15, "{}");

    cbm_gbuf_insert_edge(gb, a, b, "CALLS", "{}");
    cbm_gbuf_insert_edge(gb, a, c, "CALLS", "{}");
    cbm_gbuf_insert_edge(gb, b, c, "IMPORTS", "{}");

    ASSERT_EQ(cbm_gbuf_edge_count_by_type(gb, "CALLS"), 2);
    ASSERT_EQ(cbm_gbuf_edge_count_by_type(gb, "IMPORTS"), 1);
    ASSERT_EQ(cbm_gbuf_edge_count_by_type(gb, "HTTP_CALLS"), 0);

    cbm_gbuf_free(gb);
    PASS();
}

/* ── Dump to SQLite ────────────────────────────────────────────── */

TEST(gbuf_dump_empty) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");

    /* Dump empty buffer should succeed */
    int rc = cbm_gbuf_flush_to_store(gb, NULL);
    /* NULL store should be handled gracefully — we just skip */
    (void)rc;

    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_flush_to_store) {
    /* Create a buffer with some data */
    cbm_gbuf_t *gb = cbm_gbuf_new("test-proj", "/tmp/repo");
    int64_t n1 = cbm_gbuf_upsert_node(gb, "Function", "main", "test-proj::main.go::main", "main.go",
                                      1, 10, "{}");
    int64_t n2 = cbm_gbuf_upsert_node(gb, "Function", "helper", "test-proj::helper.go::helper",
                                      "helper.go", 1, 5, "{}");
    cbm_gbuf_insert_edge(gb, n1, n2, "CALLS", "{}");

    /* Open an in-memory store and flush */
    cbm_store_t *store = cbm_store_open_memory();
    ASSERT_NOT_NULL(store);

    int rc = cbm_gbuf_flush_to_store(gb, store);
    ASSERT_EQ(rc, 0);

    /* Verify data landed in store */
    int node_count = cbm_store_count_nodes(store, "test-proj");
    ASSERT_EQ(node_count, 2);

    int edge_count = cbm_store_count_edges(store, "test-proj");
    ASSERT_EQ(edge_count, 1);

    cbm_store_close(store);
    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_many_nodes) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");

    /* Insert 1000 nodes */
    for (int i = 0; i < 1000; i++) {
        char name[32], qn[64];
        snprintf(name, sizeof(name), "func_%d", i);
        snprintf(qn, sizeof(qn), "pkg.func_%d", i);
        int64_t id = cbm_gbuf_upsert_node(gb, "Function", name, qn, "f.go", i, i + 5, "{}");
        ASSERT_GT(id, 0);
    }
    ASSERT_EQ(cbm_gbuf_node_count(gb), 1000);

    /* Verify lookup */
    const cbm_gbuf_node_t *n = cbm_gbuf_find_by_qn(gb, "pkg.func_500");
    ASSERT_NOT_NULL(n);
    ASSERT_STR_EQ(n->name, "func_500");

    cbm_gbuf_free(gb);
    PASS();
}

/* ── Node edge cases ───────────────────────────────────────────── */

TEST(gbuf_upsert_null_qn) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    /* NULL qualified_name → returns 0 (error), no node inserted */
    int64_t id = cbm_gbuf_upsert_node(gb, "Function", "foo", NULL, "f.go", 1, 5, "{}");
    ASSERT_EQ(id, 0);
    ASSERT_EQ(cbm_gbuf_node_count(gb), 0);
    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_upsert_empty_qn) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    /* Empty string QN is valid — it's a non-NULL key */
    int64_t id = cbm_gbuf_upsert_node(gb, "Function", "anon", "", "f.go", 1, 5, "{}");
    ASSERT_GT(id, 0);
    ASSERT_EQ(cbm_gbuf_node_count(gb), 1);

    const cbm_gbuf_node_t *n = cbm_gbuf_find_by_qn(gb, "");
    ASSERT_NOT_NULL(n);
    ASSERT_STR_EQ(n->qualified_name, "");

    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_upsert_same_qn_updates_all_fields) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t id1 = cbm_gbuf_upsert_node(gb, "Function", "old_name", "pkg.fn", "old.go", 1, 10,
                                       "{\"k\":\"v1\"}");
    int64_t id2 = cbm_gbuf_upsert_node(gb, "Method", "new_name", "pkg.fn", "new.go", 20, 30,
                                       "{\"k\":\"v2\"}");
    ASSERT_EQ(id1, id2);
    ASSERT_EQ(cbm_gbuf_node_count(gb), 1);

    cbm_gbuf_settle_variants(gb);
    const cbm_gbuf_node_t *n = cbm_gbuf_find_by_qn(gb, "pkg.fn");
    ASSERT_NOT_NULL(n);
    ASSERT_STR_EQ(n->label, "Method");
    ASSERT_STR_EQ(n->name, "new_name");
    ASSERT_STR_EQ(n->file_path, "new.go");
    ASSERT_EQ(n->start_line, 20);
    ASSERT_EQ(n->end_line, 30);
    /* the winner's own properties, plus both definitions' spans: whichever
     * label survives, a change in either body lands on this node */
    ASSERT_STR_EQ(n->properties_json,
                  "{\"k\":\"v2\",\"variants\":[{\"file_path\":\"new.go\",\"start_line\":20,"
                  "\"end_line\":30},{\"file_path\":\"old.go\",\"start_line\":1,\"end_line\":10}]}");

    cbm_gbuf_free(gb);
    PASS();
}

/* PR C1: when a Macro and a definition share a QN, the definition owns it whichever
 * line comes first; before, the later line won. C-preprocessor macros no longer get
 * here (their QN ends in "#macro" and cannot equal a definition's). Chialisp does:
 * `defmacro` / `defmac` defs are labelled Macro under a plain QN, so a macro and a
 * `defun` of one name collide in one file or in a same-stem .clsp / .clib pair. */
TEST(gbuf_upsert_definition_beats_same_qn_macro_c1) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    /* macro AFTER the function */
    cbm_gbuf_upsert_node(gb, "Function", "assert", "p.cond.assert", "cond.clsp", 742, 779, "{}");
    cbm_gbuf_upsert_node(gb, "Macro", "assert", "p.cond.assert", "cond.clsp", 781, 782, "{}");
    /* macro BEFORE the definition */
    cbm_gbuf_upsert_node(gb, "Macro", "curry", "p.util.curry", "util.clib", 464, 465, "{}");
    cbm_gbuf_upsert_node(gb, "Function", "curry", "p.util.curry", "util.clib", 3193, 3209, "{}");
    /* a macro in the smaller path (.clib sorts before .clsp) still loses */
    cbm_gbuf_upsert_node(gb, "Constant", "limit", "p.x.limit", "x.clsp", 653, 653, "{}");
    cbm_gbuf_upsert_node(gb, "Macro", "limit", "p.x.limit", "x.clib", 9, 10, "{}");
    /* two macros: the classic contract (later line wins) is unchanged */
    cbm_gbuf_upsert_node(gb, "Macro", "M", "p.m.M", "m.clib", 1, 2, "{}");
    cbm_gbuf_upsert_node(gb, "Macro", "M", "p.m.M", "m.clib", 9, 10, "{}");

    const cbm_gbuf_node_t *n = cbm_gbuf_find_by_qn(gb, "p.cond.assert");
    ASSERT_NOT_NULL(n);
    ASSERT_STR_EQ(n->label, "Function");
    ASSERT_EQ(n->start_line, 742);
    n = cbm_gbuf_find_by_qn(gb, "p.util.curry");
    ASSERT_NOT_NULL(n);
    ASSERT_STR_EQ(n->label, "Function");
    ASSERT_EQ(n->start_line, 3193);
    n = cbm_gbuf_find_by_qn(gb, "p.x.limit");
    ASSERT_NOT_NULL(n);
    ASSERT_STR_EQ(n->label, "Constant");
    ASSERT_STR_EQ(n->file_path, "x.clsp");
    n = cbm_gbuf_find_by_qn(gb, "p.m.M");
    ASSERT_NOT_NULL(n);
    ASSERT_EQ(n->start_line, 9);
    /* the label index follows the survivor: only the macro-vs-macro QN keeps one */
    const cbm_gbuf_node_t **macros = NULL;
    int macro_count = -1;
    ASSERT_EQ(cbm_gbuf_find_by_label(gb, "Macro", &macros, &macro_count), 0);
    ASSERT_EQ(macro_count, 1);
    cbm_gbuf_free(gb);
    PASS();
}

/* The parallel merge (worker gbuf -> main gbuf) applies the same rule in both
 * directions, so the survivor never depends on worker merge order. */
TEST(gbuf_merge_definition_beats_same_qn_macro_c1) {
    for (int order = 0; order < 2; order++) {
        cbm_gbuf_t *dst = cbm_gbuf_new("test", "/tmp");
        cbm_gbuf_t *src = cbm_gbuf_new("test", "/tmp");
        cbm_gbuf_t *with_fn = order == 0 ? dst : src;
        cbm_gbuf_t *with_macro = order == 0 ? src : dst;
        cbm_gbuf_upsert_node(with_fn, "Function", "f", "p.a.f", "a.clsp", 10, 20, "{}");
        cbm_gbuf_upsert_node(with_macro, "Macro", "f", "p.a.f", "a.clsp", 30, 31, "{}");
        ASSERT_EQ(cbm_gbuf_merge(dst, src), 0);
        const cbm_gbuf_node_t *n = cbm_gbuf_find_by_qn(dst, "p.a.f");
        ASSERT_NOT_NULL(n);
        ASSERT_STR_EQ(n->label, "Function");
        ASSERT_EQ(n->start_line, 10);
        cbm_gbuf_free(dst);
        cbm_gbuf_free(src);
    }
    PASS();
}

/* deckhouse pkg/log: a package function and three methods share the QN
 * `pkg.log.Error` (Go method QNs carry no receiver). Every definition that
 * collapsed into the node is a span a change can land in, so `variants`
 * holds all four -- in every arrival order. A Function arriving between the
 * methods used to replace the node's list, and logger.go's span came and went
 * with worker scheduling. */
TEST(gbuf_variants_cross_label_order_independent) {
    static const struct {
        const char *label;
        const char *file;
        int start;
        int end;
    } defs[] = {{"Method", "pkg/log/logger.go", 227, 232},
                {"Function", "pkg/log/global.go", 83, 85},
                {"Method", "pkg/log/fields_test.go", 76, 78},
                {"Method", "pkg/log/fields_test.go", 85, 87}};
    static const int perms[][4] = {{0, 1, 2, 3}, {1, 0, 2, 3}, {0, 2, 1, 3}, {3, 2, 1, 0},
                                   {1, 3, 0, 2}, {2, 0, 3, 1}, {3, 1, 2, 0}, {0, 3, 1, 2}};
    char first[1024] = "";
    for (size_t p = 0; p < sizeof(perms) / sizeof(perms[0]); p++) {
        cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
        for (int i = 0; i < 4; i++) {
            int d = perms[p][i];
            cbm_gbuf_upsert_node(gb, defs[d].label, "Error", "p.pkg.log.Error", defs[d].file,
                                 defs[d].start, defs[d].end, "{}");
        }
        cbm_gbuf_settle_variants(gb);
        const cbm_gbuf_node_t *n = cbm_gbuf_find_by_qn(gb, "p.pkg.log.Error");
        ASSERT_NOT_NULL(n);
        ASSERT_NOT_NULL(n->properties_json);
        ASSERT_NOT_NULL(
            strstr(n->properties_json,
                   "{\"file_path\":\"pkg/log/logger.go\",\"start_line\":227,\"end_line\":232}"));
        ASSERT_NOT_NULL(
            strstr(n->properties_json,
                   "{\"file_path\":\"pkg/log/global.go\",\"start_line\":83,\"end_line\":85}"));
        if (p == 0) {
            snprintf(first, sizeof(first), "%s", n->properties_json);
        } else {
            ASSERT_STR_EQ(n->properties_json, first);
        }
        cbm_gbuf_free(gb);
    }
    PASS();
}

/* No count decides which spans a node keeps: 100 same-QN definitions (generated
 * protobuf `String()` methods) keep all 100, whichever order they arrive in. */
TEST(gbuf_variants_keep_every_span) {
    enum { N_DEFS = 100 };
    char *props[2] = {NULL, NULL};
    for (int order = 0; order < 2; order++) {
        cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
        for (int i = 0; i < N_DEFS; i++) {
            int k = order == 0 ? i : N_DEFS - 1 - i;
            char file[32];
            snprintf(file, sizeof(file), "pb/m%03d.pb.go", k);
            cbm_gbuf_upsert_node(gb, "Method", "String", "p.pb.String", file, 10, 12, "{}");
        }
        cbm_gbuf_settle_variants(gb);
        const cbm_gbuf_node_t *n = cbm_gbuf_find_by_qn(gb, "p.pb.String");
        ASSERT_NOT_NULL(n);
        ASSERT_NOT_NULL(n->properties_json);
        int spans = 0;
        for (const char *s = n->properties_json; (s = strstr(s, "\"file_path\"")) != NULL; s++) {
            spans++;
        }
        ASSERT_EQ(spans, N_DEFS);
        props[order] = strdup(n->properties_json);
        cbm_gbuf_free(gb);
    }
    ASSERT_STR_EQ(props[0], props[1]);
    free(props[0]);
    free(props[1]);
    PASS();
}

/* Spans gathered in worker buffers travel with their nodes into the main
 * buffer, whichever worker merges first. */
TEST(gbuf_variants_travel_through_worker_merge) {
    char first[512] = "";
    for (int order = 0; order < 2; order++) {
        cbm_gbuf_t *main_gb = cbm_gbuf_new("test", "/tmp");
        cbm_gbuf_t *w1 = cbm_gbuf_new("test", "/tmp");
        cbm_gbuf_t *w2 = cbm_gbuf_new("test", "/tmp");
        cbm_gbuf_upsert_node(w1, "Method", "X", "p.X", "a.go", 10, 12, "{}");
        cbm_gbuf_upsert_node(w1, "Method", "X", "p.X", "b.go", 5, 6, "{}");
        cbm_gbuf_upsert_node(w2, "Method", "X", "p.X", "c.go", 1, 2, "{}");
        cbm_gbuf_upsert_node(w2, "Function", "X", "p.X", "d.go", 3, 4, "{}");
        ASSERT_EQ(cbm_gbuf_merge(main_gb, order == 0 ? w1 : w2), 0);
        ASSERT_EQ(cbm_gbuf_merge(main_gb, order == 0 ? w2 : w1), 0);
        cbm_gbuf_settle_variants(main_gb);
        const cbm_gbuf_node_t *n = cbm_gbuf_find_by_qn(main_gb, "p.X");
        ASSERT_NOT_NULL(n);
        ASSERT_STR_EQ(n->properties_json,
                      "{\"variants\":[{\"file_path\":\"a.go\",\"start_line\":10,\"end_line\":12},"
                      "{\"file_path\":\"b.go\",\"start_line\":5,\"end_line\":6},"
                      "{\"file_path\":\"c.go\",\"start_line\":1,\"end_line\":2},"
                      "{\"file_path\":\"d.go\",\"start_line\":3,\"end_line\":4}]}");
        if (order == 0) {
            snprintf(first, sizeof(first), "%s", n->properties_json);
        } else {
            ASSERT_STR_EQ(n->properties_json, first);
        }
        cbm_gbuf_free(w1);
        cbm_gbuf_free(w2);
        cbm_gbuf_free(main_gb);
    }
    PASS();
}

/* The handlers a function registers for a Route travel with the merge of the
 * worker buffers too: the CALLS edge names all of them, each once, whichever
 * worker merges first. The rest of its properties keeps its bytes. */
TEST(gbuf_handlers_travel_through_worker_merge) {
    static const char call[] = "{\"callee\":\"a\\/b\",\"n\":0.50}";
    for (int order = 0; order < 2; order++) {
        cbm_gbuf_t *main_gb = cbm_gbuf_new("test", "/tmp");
        cbm_gbuf_t *workers[2];
        for (int w = 0; w < 2; w++) {
            cbm_gbuf_t *gb = workers[w] = cbm_gbuf_new("test", "/tmp");
            int64_t setup = cbm_gbuf_upsert_node(gb, "Function", "Setup", "p.Setup", "a.go", 1, 2,
                                                 "{}");
            int64_t route = cbm_gbuf_upsert_node(gb, "Route", "/x", "__route__GET__/x", "", 0, 0,
                                                 "{}");
            cbm_gbuf_insert_edge(gb, setup, route, "CALLS", call);
            cbm_gbuf_note_handler(gb, setup, route, 1, w ? "p.A" : "p.C\"");
            cbm_gbuf_note_handler(gb, setup, route, 1, "p.B");
        }
        ASSERT_EQ(cbm_gbuf_merge(main_gb, workers[order]), 0);
        ASSERT_EQ(cbm_gbuf_merge(main_gb, workers[1 - order]), 0);
        cbm_gbuf_settle_variants(main_gb);
        const cbm_gbuf_edge_t **edges = NULL;
        int count = 0;
        ASSERT_EQ(cbm_gbuf_find_edges_by_type(main_gb, "CALLS", &edges, &count), 0);
        ASSERT_EQ(count, 1);
        ASSERT_STR_EQ(edges[0]->properties_json,
                      "{\"callee\":\"a\\/b\",\"n\":0.50,\"handlers\":"
                      "[\"p.A\",\"p.B\",\"p.C\\\"\"]}");
        cbm_gbuf_free(workers[0]);
        cbm_gbuf_free(workers[1]);
        cbm_gbuf_free(main_gb);
    }
    PASS();
}

/* The files that depend on the handlers of h.php are those whose registration
 * names one. SQL takes no edge whose properties are no JSON, for the generated
 * columns read them; the page writer of a full index does. Such an edge names
 * nothing, and the query answers beside it. */
TEST(gbuf_dump_registered_handlers_make_dependent_files) {
    char path[256] = "/tmp/cbm_handlers_XXXXXX"; /* Windows writes a longer path */
    int fd = cbm_mkstemp(path);
    ASSERT_TRUE(fd >= 0);
    (void)close(fd);
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t route = cbm_gbuf_upsert_node(gb, "Route", "/x", "__route__GET__/x", "", 0, 0, "{}");
    int64_t show = cbm_gbuf_upsert_node(gb, "Function", "show", "test.show", "h.php", 1, 2, "{}");
    cbm_gbuf_insert_edge(gb, show, route, "HANDLES", "{\"handler\":\"test.show\"}");
    static const struct {
        const char *name;
        const char *file;
        const char *props;
        const char *handler;
    } registrars[] = {
        {"cut", "cut.php", "{\"via\":\"route_registration\",\"handlers\":[\"test.sh", NULL},
        {"cut_too", "cut_too.php", "{\"callee\":\"x", NULL},
        {"routes", "routes.php", "{\"via\":\"route_registration\"}", "test.show"},
        {"other", "other.php", "{\"via\":\"route_registration\"}", "test.other"}};
    for (int i = 0; i < 4; i++) {
        char qn[32];
        snprintf(qn, sizeof(qn), "test.%s", registrars[i].name);
        int64_t id = cbm_gbuf_upsert_node(gb, "Function", registrars[i].name, qn,
                                          registrars[i].file, 1, 2, "{}");
        cbm_gbuf_insert_edge(gb, id, route, "CALLS", registrars[i].props);
        cbm_gbuf_note_handler(gb, id, route, 1, registrars[i].handler);
    }
    ASSERT_EQ(cbm_gbuf_dump_to_sqlite(gb, path), 0);
    cbm_gbuf_free(gb);

    cbm_store_t *s = cbm_store_open_path(path);
    ASSERT_NOT_NULL(s);
    const char *targets[] = {"h.php"};
    char **files = NULL;
    int count = 0;
    int rc = cbm_store_get_dependent_files(s, "test", targets, 1, true, &files, &count);
    bool right = rc == CBM_STORE_OK && count == 1 && strcmp(files[0], "routes.php") == 0;
    cbm_store_free_dependent_files(files, count);
    /* No edge leads into h.php: without the registrations nothing depends on it. */
    int by_edge = cbm_store_get_dependent_files(s, "test", targets, 1, false, &files, &count);
    right = right && by_edge == CBM_STORE_OK && count == 0;
    cbm_store_free_dependent_files(files, count);
    cbm_store_close(s);
    (void)cbm_unlink(path);
    ASSERT_EQ(rc, CBM_STORE_OK);
    ASSERT_TRUE(right);
    PASS();
}

/* The list is written once, on export: the properties come out the same
 * whether the collision happened in the main buffer or in a worker's, after
 * a later pass appended a key with its own number text. */
TEST(gbuf_variants_written_once_at_export) {
    char props[2][512];
    for (int via_worker = 0; via_worker < 2; via_worker++) {
        cbm_gbuf_t *main_gb = cbm_gbuf_new("test", "/tmp");
        cbm_gbuf_t *w = via_worker ? cbm_gbuf_new("test", "/tmp") : main_gb;
        cbm_gbuf_upsert_node(w, "Method", "X", "p.X", "a.go", 10, 12, "{\"k\":1}");
        cbm_gbuf_upsert_node(w, "Method", "X", "p.X", "b.go", 5, 6, "{\"k\":1}");
        if (via_worker) {
            ASSERT_EQ(cbm_gbuf_merge(main_gb, w), 0);
            cbm_gbuf_free(w);
        }
        cbm_gbuf_node_t *n = (cbm_gbuf_node_t *)cbm_gbuf_find_by_qn(main_gb, "p.X");
        ASSERT_NOT_NULL(n);
        char buf[512];
        snprintf(buf, sizeof(buf), "%.*s,\"importance\":0.000000}",
                 (int)strlen(n->properties_json) - 1, n->properties_json);
        ASSERT_EQ(cbm_gbuf_node_set_properties_json(main_gb, n, buf), 0);
        cbm_gbuf_settle_variants(main_gb);
        snprintf(props[via_worker], sizeof(props[0]), "%s", n->properties_json);
        cbm_gbuf_free(main_gb);
    }
    ASSERT_STR_EQ(props[0], props[1]);
    ASSERT_NOT_NULL(strstr(props[0], "\"importance\":0.000000,\"variants\":["));
    PASS();
}

TEST(gbuf_upsert_long_qn) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");

    /* Build a 1200-char QN */
    char long_qn[1201];
    memset(long_qn, 'a', 1200);
    long_qn[1200] = '\0';

    int64_t id = cbm_gbuf_upsert_node(gb, "Function", "long", long_qn, "f.go", 1, 5, "{}");
    ASSERT_GT(id, 0);

    const cbm_gbuf_node_t *n = cbm_gbuf_find_by_qn(gb, long_qn);
    ASSERT_NOT_NULL(n);
    ASSERT_EQ(strlen(n->qualified_name), 1200);

    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_find_by_qn_missing) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    cbm_gbuf_upsert_node(gb, "Function", "foo", "pkg.foo", "f.go", 1, 5, "{}");

    ASSERT_NULL(cbm_gbuf_find_by_qn(gb, "does.not.exist"));
    ASSERT_NULL(cbm_gbuf_find_by_qn(gb, ""));
    ASSERT_NULL(cbm_gbuf_find_by_qn(gb, "pkg.FOO")); /* case sensitive */

    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_find_by_id_missing) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    cbm_gbuf_upsert_node(gb, "Function", "foo", "pkg.foo", "f.go", 1, 5, "{}");

    ASSERT_NULL(cbm_gbuf_find_by_id(gb, 0));
    ASSERT_NULL(cbm_gbuf_find_by_id(gb, -1));
    ASSERT_NULL(cbm_gbuf_find_by_id(gb, 999));
    ASSERT_NULL(cbm_gbuf_find_by_id(gb, INT64_MAX));

    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_find_by_label_no_matches) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    cbm_gbuf_upsert_node(gb, "Function", "foo", "pkg.foo", "f.go", 1, 5, "{}");

    const cbm_gbuf_node_t **nodes = NULL;
    int count = 0;
    int rc = cbm_gbuf_find_by_label(gb, "Route", &nodes, &count);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(count, 0);

    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_find_by_name_multiple) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    cbm_gbuf_upsert_node(gb, "Function", "init", "a.init", "a.go", 1, 5, "{}");
    cbm_gbuf_upsert_node(gb, "Function", "init", "b.init", "b.go", 1, 5, "{}");
    cbm_gbuf_upsert_node(gb, "Method", "init", "c.S.init", "c.go", 1, 5, "{}");
    cbm_gbuf_upsert_node(gb, "Function", "other", "d.other", "d.go", 1, 5, "{}");

    const cbm_gbuf_node_t **nodes = NULL;
    int count = 0;
    int rc = cbm_gbuf_find_by_name(gb, "init", &nodes, &count);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(count, 3);

    rc = cbm_gbuf_find_by_name(gb, "other", &nodes, &count);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(count, 1);

    rc = cbm_gbuf_find_by_name(gb, "missing", &nodes, &count);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(count, 0);

    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_delete_by_label_cascades_edges) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t f = cbm_gbuf_upsert_node(gb, "Function", "fn", "pkg.fn", "f.go", 1, 5, "{}");
    int64_t c = cbm_gbuf_upsert_node(gb, "Class", "Cls", "pkg.Cls", "f.go", 10, 20, "{}");
    int64_t m = cbm_gbuf_upsert_node(gb, "Method", "meth", "pkg.Cls.meth", "f.go", 12, 18, "{}");

    /* Edges: fn→Cls, fn→meth, meth→fn */
    cbm_gbuf_insert_edge(gb, f, c, "CALLS", "{}");
    cbm_gbuf_insert_edge(gb, f, m, "CALLS", "{}");
    cbm_gbuf_insert_edge(gb, m, f, "CALLS", "{}");
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 3);

    /* Delete all Class nodes — should remove fn→Cls edge only */
    cbm_gbuf_delete_by_label(gb, "Class");
    ASSERT_EQ(cbm_gbuf_node_count(gb), 2);
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 2); /* fn→meth and meth→fn survive */

    /* Verify edge source/target type lookups are consistent after cascade */
    const cbm_gbuf_edge_t **edges = NULL;
    int ecount = 0;
    cbm_gbuf_find_edges_by_source_type(gb, f, "CALLS", &edges, &ecount);
    ASSERT_EQ(ecount, 1); /* only fn→meth remains */

    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_node_count_empty) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    ASSERT_EQ(cbm_gbuf_node_count(gb), 0);
    ASSERT_EQ(cbm_gbuf_node_count(NULL), 0);
    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_upsert_100_nodes_stress) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    for (int i = 0; i < 100; i++) {
        char name[32], qn[64];
        snprintf(name, sizeof(name), "f%d", i);
        snprintf(qn, sizeof(qn), "pkg.f%d", i);
        int64_t id = cbm_gbuf_upsert_node(gb, "Function", name, qn, "f.go", i, i + 1, "{}");
        ASSERT_GT(id, 0);
    }
    ASSERT_EQ(cbm_gbuf_node_count(gb), 100);

    /* Verify each node is findable */
    for (int i = 0; i < 100; i++) {
        char qn[64];
        snprintf(qn, sizeof(qn), "pkg.f%d", i);
        ASSERT_NOT_NULL(cbm_gbuf_find_by_qn(gb, qn));
    }

    cbm_gbuf_free(gb);
    PASS();
}

/* ── Edge edge cases ──────────────────────────────────────────── */

TEST(gbuf_edge_nonexistent_endpoints) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    /* Edges with non-existent source/target IDs are accepted (no FK validation
     * in the buffer — validation happens at flush time when remapping IDs) */
    int64_t eid = cbm_gbuf_insert_edge(gb, 9999, 8888, "CALLS", "{}");
    ASSERT_GT(eid, 0);
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 1);
    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_edge_dedup_merges_properties) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t a = cbm_gbuf_upsert_node(gb, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    int64_t b = cbm_gbuf_upsert_node(gb, "Function", "b", "pkg.b", "f.go", 6, 10, "{}");

    int64_t eid1 = cbm_gbuf_insert_edge(gb, a, b, "CALLS", "{\"weight\":1}");
    int64_t eid2 = cbm_gbuf_insert_edge(gb, a, b, "CALLS", "{\"weight\":5}");
    ASSERT_EQ(eid1, eid2);
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 1);

    /* Verify second insert's properties win (merge = replace) */
    const cbm_gbuf_edge_t **edges = NULL;
    int count = 0;
    cbm_gbuf_find_edges_by_source_type(gb, a, "CALLS", &edges, &count);
    ASSERT_EQ(count, 1);
    ASSERT_STR_EQ(edges[0]->properties_json, "{\"weight\":5}");

    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_edge_count_empty) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 0);
    ASSERT_EQ(cbm_gbuf_edge_count(NULL), 0);
    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_edge_count_by_type_missing) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    ASSERT_EQ(cbm_gbuf_edge_count_by_type(gb, "CALLS"), 0);
    ASSERT_EQ(cbm_gbuf_edge_count_by_type(gb, "UNKNOWN"), 0);
    ASSERT_EQ(cbm_gbuf_edge_count_by_type(gb, ""), 0);
    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_delete_edges_preserves_other_types) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t a = cbm_gbuf_upsert_node(gb, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    int64_t b = cbm_gbuf_upsert_node(gb, "Function", "b", "pkg.b", "f.go", 6, 10, "{}");
    int64_t c = cbm_gbuf_upsert_node(gb, "Function", "c", "pkg.c", "f.go", 11, 15, "{}");

    cbm_gbuf_insert_edge(gb, a, b, "CALLS", "{}");
    cbm_gbuf_insert_edge(gb, b, c, "CALLS", "{}");
    cbm_gbuf_insert_edge(gb, a, b, "IMPORTS", "{}");
    cbm_gbuf_insert_edge(gb, a, c, "HTTP_CALLS", "{}");
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 4);

    cbm_gbuf_delete_edges_by_type(gb, "CALLS");
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 2);
    ASSERT_EQ(cbm_gbuf_edge_count_by_type(gb, "CALLS"), 0);
    ASSERT_EQ(cbm_gbuf_edge_count_by_type(gb, "IMPORTS"), 1);
    ASSERT_EQ(cbm_gbuf_edge_count_by_type(gb, "HTTP_CALLS"), 1);

    /* Verify secondary indexes are consistent after rebuild */
    const cbm_gbuf_edge_t **edges = NULL;
    int count = 0;
    cbm_gbuf_find_edges_by_source_type(gb, a, "IMPORTS", &edges, &count);
    ASSERT_EQ(count, 1);
    cbm_gbuf_find_edges_by_target_type(gb, c, "HTTP_CALLS", &edges, &count);
    ASSERT_EQ(count, 1);

    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_find_edges_by_target_type_multiple) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    int64_t a = cbm_gbuf_upsert_node(gb, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    int64_t b = cbm_gbuf_upsert_node(gb, "Function", "b", "pkg.b", "f.go", 6, 10, "{}");
    int64_t c = cbm_gbuf_upsert_node(gb, "Function", "c", "pkg.c", "f.go", 11, 15, "{}");

    /* Both a and c call b */
    cbm_gbuf_insert_edge(gb, a, b, "CALLS", "{}");
    cbm_gbuf_insert_edge(gb, c, b, "CALLS", "{}");

    const cbm_gbuf_edge_t **edges = NULL;
    int count = 0;
    cbm_gbuf_find_edges_by_target_type(gb, b, "CALLS", &edges, &count);
    ASSERT_EQ(count, 2);

    /* No IMPORTS edges targeting b */
    cbm_gbuf_find_edges_by_target_type(gb, b, "IMPORTS", &edges, &count);
    ASSERT_EQ(count, 0);

    cbm_gbuf_free(gb);
    PASS();
}

/* ── Merge tests ──────────────────────────────────────────────── */

TEST(gbuf_merge_overlapping_qns) {
    cbm_gbuf_t *dst = cbm_gbuf_new("test", "/tmp");
    cbm_gbuf_t *src = cbm_gbuf_new("test", "/tmp");

    /* dst has node with QN "pkg.fn" */
    cbm_gbuf_upsert_node(dst, "Function", "fn_old", "pkg.fn", "old.go", 1, 10,
                         "{\"from\":\"dst\"}");
    cbm_gbuf_upsert_node(dst, "Function", "unique_dst", "pkg.unique_dst", "u.go", 1, 5, "{}");

    /* src has same QN with different fields — src should win */
    cbm_gbuf_upsert_node(src, "Method", "fn_new", "pkg.fn", "new.go", 20, 30, "{\"from\":\"src\"}");
    cbm_gbuf_upsert_node(src, "Function", "unique_src", "pkg.unique_src", "s.go", 1, 5, "{}");

    int rc = cbm_gbuf_merge(dst, src);
    ASSERT_EQ(rc, 0);

    /* Total: 3 nodes (1 merged + 1 dst-only + 1 src-only) */
    ASSERT_EQ(cbm_gbuf_node_count(dst), 3);

    /* Verify src fields won for the overlapping QN */
    cbm_gbuf_settle_variants(dst);
    const cbm_gbuf_node_t *n = cbm_gbuf_find_by_qn(dst, "pkg.fn");
    ASSERT_NOT_NULL(n);
    ASSERT_STR_EQ(n->label, "Method");
    ASSERT_STR_EQ(n->name, "fn_new");
    ASSERT_STR_EQ(n->file_path, "new.go");
    ASSERT_EQ(n->start_line, 20);
    /* src's properties, plus both definitions' spans (same rule as upsert) */
    ASSERT_STR_EQ(n->properties_json,
                  "{\"from\":\"src\",\"variants\":[{\"file_path\":\"new.go\",\"start_line\":20,"
                  "\"end_line\":30},{\"file_path\":\"old.go\",\"start_line\":1,\"end_line\":10}]}");

    /* Both unique nodes present */
    ASSERT_NOT_NULL(cbm_gbuf_find_by_qn(dst, "pkg.unique_dst"));
    ASSERT_NOT_NULL(cbm_gbuf_find_by_qn(dst, "pkg.unique_src"));

    cbm_gbuf_free(dst);
    cbm_gbuf_free(src);
    PASS();
}

TEST(gbuf_merge_edge_dedup) {
    _Atomic int64_t shared = 1;
    cbm_gbuf_t *dst = cbm_gbuf_new_shared_ids("test", "/tmp", &shared);
    cbm_gbuf_t *src = cbm_gbuf_new_shared_ids("test", "/tmp", &shared);

    int64_t a = cbm_gbuf_upsert_node(dst, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    int64_t b = cbm_gbuf_upsert_node(dst, "Function", "b", "pkg.b", "f.go", 6, 10, "{}");
    cbm_gbuf_insert_edge(dst, a, b, "CALLS", "{}");

    /* src has same nodes (by QN) and same edge */
    cbm_gbuf_upsert_node(src, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    cbm_gbuf_upsert_node(src, "Function", "b", "pkg.b", "f.go", 6, 10, "{}");
    /* This edge's src/target IDs differ from dst's, but after merge remap
     * it becomes the same (src, tgt, type) tuple → deduped */
    int64_t sa = cbm_gbuf_find_by_qn(src, "pkg.a")->id;
    int64_t sb = cbm_gbuf_find_by_qn(src, "pkg.b")->id;
    cbm_gbuf_insert_edge(src, sa, sb, "CALLS", "{}");

    int rc = cbm_gbuf_merge(dst, src);
    ASSERT_EQ(rc, 0);

    ASSERT_EQ(cbm_gbuf_node_count(dst), 2);
    ASSERT_EQ(cbm_gbuf_edge_count(dst), 1); /* deduped */

    cbm_gbuf_free(dst);
    cbm_gbuf_free(src);
    PASS();
}

TEST(gbuf_merge_empty_src_into_populated_dst) {
    cbm_gbuf_t *dst = cbm_gbuf_new("test", "/tmp");
    cbm_gbuf_t *src = cbm_gbuf_new("test", "/tmp");

    cbm_gbuf_upsert_node(dst, "Function", "foo", "pkg.foo", "f.go", 1, 5, "{}");
    cbm_gbuf_upsert_node(dst, "Function", "bar", "pkg.bar", "f.go", 6, 10, "{}");

    int rc = cbm_gbuf_merge(dst, src);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(cbm_gbuf_node_count(dst), 2); /* unchanged */

    cbm_gbuf_free(dst);
    cbm_gbuf_free(src);
    PASS();
}

TEST(gbuf_merge_populated_src_into_empty_dst) {
    cbm_gbuf_t *dst = cbm_gbuf_new("test", "/tmp");
    cbm_gbuf_t *src = cbm_gbuf_new("test", "/tmp");

    int64_t a = cbm_gbuf_upsert_node(src, "Function", "foo", "pkg.foo", "f.go", 1, 5, "{}");
    int64_t b = cbm_gbuf_upsert_node(src, "Function", "bar", "pkg.bar", "f.go", 6, 10, "{}");
    cbm_gbuf_insert_edge(src, a, b, "CALLS", "{}");

    int rc = cbm_gbuf_merge(dst, src);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(cbm_gbuf_node_count(dst), 2);
    ASSERT_EQ(cbm_gbuf_edge_count(dst), 1);

    /* Verify nodes are findable in dst */
    ASSERT_NOT_NULL(cbm_gbuf_find_by_qn(dst, "pkg.foo"));
    ASSERT_NOT_NULL(cbm_gbuf_find_by_qn(dst, "pkg.bar"));

    cbm_gbuf_free(dst);
    cbm_gbuf_free(src);
    PASS();
}

TEST(gbuf_merge_null_args) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    ASSERT_EQ(cbm_gbuf_merge(NULL, gb), -1);
    ASSERT_EQ(cbm_gbuf_merge(gb, NULL), -1);
    ASSERT_EQ(cbm_gbuf_merge(NULL, NULL), -1);
    cbm_gbuf_free(gb);
    PASS();
}

/* ── Flush / merge-into-store tests ───────────────────────────── */

TEST(gbuf_flush_to_store_null) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");
    /* NULL store returns -1 */
    ASSERT_EQ(cbm_gbuf_flush_to_store(gb, NULL), -1);
    /* NULL gbuf returns -1 */
    cbm_store_t *store = cbm_store_open_memory();
    ASSERT_EQ(cbm_gbuf_flush_to_store(NULL, store), -1);
    cbm_store_close(store);
    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_flush_verify_store_data) {
    cbm_gbuf_t *gb = cbm_gbuf_new("proj", "/tmp/repo");
    int64_t n1 = cbm_gbuf_upsert_node(gb, "Function", "alpha", "proj::alpha", "a.go", 1, 10, "{}");
    int64_t n2 = cbm_gbuf_upsert_node(gb, "Class", "Beta", "proj::Beta", "b.go", 1, 20, "{}");
    int64_t n3 = cbm_gbuf_upsert_node(gb, "Function", "gamma", "proj::gamma", "c.go", 1, 5, "{}");
    cbm_gbuf_insert_edge(gb, n1, n2, "CALLS", "{}");
    cbm_gbuf_insert_edge(gb, n1, n3, "IMPORTS", "{}");

    cbm_store_t *store = cbm_store_open_memory();
    ASSERT_NOT_NULL(store);
    int rc = cbm_gbuf_flush_to_store(gb, store);
    ASSERT_EQ(rc, 0);

    /* Verify counts */
    ASSERT_EQ(cbm_store_count_nodes(store, "proj"), 3);
    ASSERT_EQ(cbm_store_count_edges(store, "proj"), 2);

    /* Verify node lookup by QN */
    cbm_node_t out;
    rc = cbm_store_find_node_by_qn(store, "proj", "proj::alpha", &out);
    ASSERT_EQ(rc, CBM_STORE_OK);
    ASSERT_STR_EQ(out.name, "alpha");
    ASSERT_STR_EQ(out.label, "Function");
    cbm_node_free_fields(&out);

    rc = cbm_store_find_node_by_qn(store, "proj", "proj::Beta", &out);
    ASSERT_EQ(rc, CBM_STORE_OK);
    ASSERT_STR_EQ(out.label, "Class");
    cbm_node_free_fields(&out);

    cbm_store_close(store);
    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_merge_into_store_preserves) {
    /* First, flush initial data via flush_to_store */
    cbm_gbuf_t *gb1 = cbm_gbuf_new("proj", "/tmp/repo");
    cbm_gbuf_upsert_node(gb1, "Function", "existing", "proj::existing", "e.go", 1, 10, "{}");

    cbm_store_t *store = cbm_store_open_memory();
    ASSERT_NOT_NULL(store);
    cbm_store_upsert_project(store, "proj", "/tmp/repo");
    int rc = cbm_gbuf_flush_to_store(gb1, store);
    ASSERT_EQ(rc, 0);
    ASSERT_EQ(cbm_store_count_nodes(store, "proj"), 1);

    /* Now merge_into_store with new data — should NOT delete existing */
    cbm_gbuf_t *gb2 = cbm_gbuf_new("proj", "/tmp/repo");
    cbm_gbuf_upsert_node(gb2, "Function", "newone", "proj::newone", "n.go", 1, 5, "{}");

    rc = cbm_gbuf_merge_into_store(gb2, store);
    ASSERT_EQ(rc, 0);

    /* Both nodes should exist */
    ASSERT_EQ(cbm_store_count_nodes(store, "proj"), 2);

    cbm_node_t out;
    rc = cbm_store_find_node_by_qn(store, "proj", "proj::existing", &out);
    ASSERT_EQ(rc, CBM_STORE_OK);
    cbm_node_free_fields(&out);

    rc = cbm_store_find_node_by_qn(store, "proj", "proj::newone", &out);
    ASSERT_EQ(rc, CBM_STORE_OK);
    cbm_node_free_fields(&out);

    cbm_store_close(store);
    cbm_gbuf_free(gb1);
    cbm_gbuf_free(gb2);
    PASS();
}

/* ── Shared ID tests ──────────────────────────────────────────── */

TEST(gbuf_shared_ids_unique) {
    _Atomic int64_t shared = 1;
    cbm_gbuf_t *gb1 = cbm_gbuf_new_shared_ids("test", "/tmp", &shared);
    cbm_gbuf_t *gb2 = cbm_gbuf_new_shared_ids("test", "/tmp", &shared);

    int64_t id1 = cbm_gbuf_upsert_node(gb1, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    int64_t id2 = cbm_gbuf_upsert_node(gb2, "Function", "b", "pkg.b", "f.go", 6, 10, "{}");
    int64_t id3 = cbm_gbuf_upsert_node(gb1, "Function", "c", "pkg.c", "f.go", 11, 15, "{}");
    int64_t id4 = cbm_gbuf_upsert_node(gb2, "Function", "d", "pkg.d", "f.go", 16, 20, "{}");

    /* All IDs must be unique */
    ASSERT_NEQ(id1, id2);
    ASSERT_NEQ(id1, id3);
    ASSERT_NEQ(id1, id4);
    ASSERT_NEQ(id2, id3);
    ASSERT_NEQ(id2, id4);
    ASSERT_NEQ(id3, id4);

    /* IDs should be sequential from the shared source */
    ASSERT_EQ(id1, 1);
    ASSERT_EQ(id2, 2);
    ASSERT_EQ(id3, 3);
    ASSERT_EQ(id4, 4);

    cbm_gbuf_free(gb1);
    cbm_gbuf_free(gb2);
    PASS();
}

TEST(gbuf_shared_ids_null_fallback) {
    /* NULL id_source → behaves like cbm_gbuf_new() */
    cbm_gbuf_t *gb = cbm_gbuf_new_shared_ids("test", "/tmp", NULL);
    ASSERT_NOT_NULL(gb);
    int64_t id = cbm_gbuf_upsert_node(gb, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    ASSERT_EQ(id, 1);
    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_next_id_set_next_id_roundtrip) {
    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp");

    /* Initial next_id is 1 */
    ASSERT_EQ(cbm_gbuf_next_id(gb), 1);

    /* Insert a node, next_id advances */
    cbm_gbuf_upsert_node(gb, "Function", "a", "pkg.a", "f.go", 1, 5, "{}");
    ASSERT_EQ(cbm_gbuf_next_id(gb), 2);

    /* Set next_id to an arbitrary value */
    cbm_gbuf_set_next_id(gb, 100);
    ASSERT_EQ(cbm_gbuf_next_id(gb), 100);

    /* Next insert uses the new base */
    int64_t id = cbm_gbuf_upsert_node(gb, "Function", "b", "pkg.b", "f.go", 6, 10, "{}");
    ASSERT_EQ(id, 100);
    ASSERT_EQ(cbm_gbuf_next_id(gb), 101);

    cbm_gbuf_free(gb);
    PASS();
}

TEST(gbuf_next_id_null_safe) {
    /* next_id on NULL returns 1 (default) */
    ASSERT_EQ(cbm_gbuf_next_id(NULL), 1);
    /* set_next_id on NULL should not crash */
    cbm_gbuf_set_next_id(NULL, 42);
    PASS();
}

/* ── Flush edge case: orphan edges skipped ────────────────────── */

TEST(gbuf_flush_skips_orphan_edges) {
    cbm_gbuf_t *gb = cbm_gbuf_new("proj", "/tmp/repo");
    int64_t n1 = cbm_gbuf_upsert_node(gb, "Function", "real", "proj::real", "f.go", 1, 5, "{}");

    /* Valid edge */
    cbm_gbuf_insert_edge(gb, n1, n1, "CALLS", "{}");
    /* Orphan edge — target ID 9999 does not map to any node */
    cbm_gbuf_insert_edge(gb, n1, 9999, "CALLS", "{}");

    cbm_store_t *store = cbm_store_open_memory();
    ASSERT_NOT_NULL(store);
    int rc = cbm_gbuf_flush_to_store(gb, store);
    ASSERT_EQ(rc, 0);

    /* Only the valid edge should land in the store */
    ASSERT_EQ(cbm_store_count_nodes(store, "proj"), 1);
    ASSERT_EQ(cbm_store_count_edges(store, "proj"), 1);

    cbm_store_close(store);
    cbm_gbuf_free(gb);
    PASS();
}

/* ── Publish failure reporting ───────────────────────────────── */

static char g_log_capture[4096];
static CBMLogLevel g_prev_log_level;
static CBMLogFormat g_prev_log_format;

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
    g_prev_log_format = cbm_log_get_format();
    cbm_log_set_level(CBM_LOG_DEBUG);
    /* The assertions below read the text encoding, so pin it rather than
     * inherit whatever CBM_LOG_FORMAT left set. */
    cbm_log_set_format(CBM_LOG_FORMAT_TEXT);
    cbm_log_set_sink(capture_log_sink);
}

static const char *capture_logs_end(void) {
    cbm_log_set_sink(NULL);
    cbm_log_set_level(g_prev_log_level);
    cbm_log_set_format(g_prev_log_format);
    return g_log_capture;
}

/* A dump that publishes nothing has to say so, and say why. Renaming onto an
 * existing directory is how test_sqlite_writer already forces the publish to
 * fail; here it stands in for any host that denies the rename (#1620). */
TEST(gbuf_dump_failure_logs_reason) {
    char dir[256];
    snprintf(dir, sizeof(dir), "/tmp/cbm_gbuf_pub_XXXXXX");
    ASSERT_NOT_NULL(cbm_mkdtemp(dir));

    cbm_gbuf_t *gb = cbm_gbuf_new("test", "/tmp/repo");
    ASSERT_NOT_NULL(gb);
    int64_t id = cbm_gbuf_upsert_node(gb, "Function", "main", "pkg.main", "main.go", 1, 10, "{}");
    ASSERT_GT(id, 0);

    capture_logs_start();
    int rc = cbm_gbuf_dump_to_sqlite(gb, dir);
    const char *logs = capture_logs_end();

    ASSERT(rc != 0);
    ASSERT_NOT_NULL(strstr(logs, "gbuf.dump_failed"));
    /* The reason survived the cleanup unlink. */
    ASSERT_NOT_NULL(strstr(logs, "errno="));
    ASSERT(strstr(logs, "errno=0 ") == NULL);
    /* And the run is not also reported as a successful dump. */
    ASSERT(strstr(logs, "msg=gbuf.dump ") == NULL);

    cbm_gbuf_free(gb);
    cbm_rmdir(dir);
    PASS();
}

/* ── Suite ─────────────────────────────────────────────────────── */

/* A worker buffer draws ids from the shared counter, so a dense id -> node
 * array in it spans the whole global id space: 18 workers x (next power of
 * two above the highest id) x 8 B, doubling in lockstep -- a 1 GB step
 * inside one gate interval on the kernel at 8M ids (2026-09-14). A worker
 * buffer is never asked by id before the merge, so it keeps no such array;
 * the main buffer it merges into still answers by id. One node at id 2M
 * would cost a 16 MB array; the index class must not grow by even 1 MB. */
TEST(gbuf_worker_buffer_keeps_no_by_id_array) {
    _Atomic int64_t ids;
    atomic_init(&ids, (int64_t)1 << 21);
    size_t before = cbm_mem_class_live_bytes(CBM_MEM_CLASS_GBUF_INDEX);
    cbm_gbuf_t *w = cbm_gbuf_new_worker("p", "/r", &ids);
    ASSERT_NOT_NULL(w);
    int64_t id = cbm_gbuf_upsert_node(w, "Function", "f", "p.f", "a.c", 1, 2, "{}");
    ASSERT_TRUE(id >= ((int64_t)1 << 21));
    size_t after = cbm_mem_class_live_bytes(CBM_MEM_CLASS_GBUF_INDEX);
    size_t grown = after > before ? after - before : 0;
    ASSERT_TRUE(grown < ((size_t)1 << 20));
    ASSERT_TRUE(cbm_gbuf_find_by_id(w, id) == NULL);
    ASSERT_NOT_NULL(cbm_gbuf_find_by_qn(w, "p.f"));

    cbm_gbuf_t *main_gb = cbm_gbuf_new("p", "/r");
    ASSERT_NOT_NULL(main_gb);
    cbm_gbuf_merge(main_gb, w);
    ASSERT_NOT_NULL(cbm_gbuf_find_by_id(main_gb, id));
    cbm_gbuf_free(w);
    cbm_gbuf_free(main_gb);
    PASS();
}

/* Helper: build a fixture graph with cross-file edges, shared names, multiple
 * labels, multi-symbol IMPORTS, self-loops, and variant spans. */
typedef struct {
    int64_t f0_file, f0_init, f0_helper, f0_only;
    int64_t f1_file, f1_init, f1_cls;
    int64_t f2_file, f2_init, f2_helper;
    int64_t f3_file, f3_init, f3_method;
    int64_t f4_file, f4_init, f4_cls;
    int64_t f5_file, f5_helper;
} gbuf_batch_fixture_t;

static void build_batch_delete_fixture(cbm_gbuf_t *gb, gbuf_batch_fixture_t *fx) {
    fx->f0_file = cbm_gbuf_upsert_node(gb, "File", "f0.go", "p.f0.__file__", "f0.go", 0, 0, "{}");
    fx->f0_init = cbm_gbuf_upsert_node(gb, "Function", "init", "p.f0.init", "f0.go", 1, 5, "{}");
    fx->f0_helper =
        cbm_gbuf_upsert_node(gb, "Function", "Helper", "p.f0.Helper", "f0.go", 6, 12, "{}");
    fx->f0_only = cbm_gbuf_upsert_node(gb, "Function", "OnlyDeleted", "p.f0.OnlyDeleted", "f0.go",
                                       13, 18, "{}");

    fx->f1_file = cbm_gbuf_upsert_node(gb, "File", "f1.go", "p.f1.__file__", "f1.go", 0, 0, "{}");
    fx->f1_init = cbm_gbuf_upsert_node(gb, "Function", "init", "p.f1.init", "f1.go", 1, 5, "{}");
    fx->f1_cls = cbm_gbuf_upsert_node(gb, "Class", "Widget", "p.f1.Widget", "f1.go", 6, 20, "{}");
    /* Variant span collision whose surviving winner lives in f1.go (deleted). */
    cbm_gbuf_upsert_node(gb, "Function", "dup_del", "p.dup_del", "f1.go", 21, 25, "{}");
    cbm_gbuf_upsert_node(gb, "Function", "dup_del", "p.dup_del", "f2.go", 21, 25, "{}");

    fx->f2_file = cbm_gbuf_upsert_node(gb, "File", "f2.go", "p.f2.__file__", "f2.go", 0, 0, "{}");
    fx->f2_init = cbm_gbuf_upsert_node(gb, "Function", "init", "p.f2.init", "f2.go", 1, 5, "{}");
    fx->f2_helper =
        cbm_gbuf_upsert_node(gb, "Function", "Helper", "p.f2.Helper", "f2.go", 6, 12, "{}");

    fx->f3_file = cbm_gbuf_upsert_node(gb, "File", "f3.go", "p.f3.__file__", "f3.go", 0, 0, "{}");
    fx->f3_init = cbm_gbuf_upsert_node(gb, "Function", "init", "p.f3.init", "f3.go", 1, 5, "{}");
    fx->f3_method = cbm_gbuf_upsert_node(gb, "Method", "Run", "p.f3.Svc.Run", "f3.go", 6, 15, "{}");
    /* Surviving variant span collision across f3.go and f4.go. */
    cbm_gbuf_upsert_node(gb, "Function", "dup_keep", "p.dup_keep", "f3.go", 20, 24, "{}");
    cbm_gbuf_upsert_node(gb, "Function", "dup_keep", "p.dup_keep", "f4.go", 20, 24, "{}");

    fx->f4_file = cbm_gbuf_upsert_node(gb, "File", "f4.go", "p.f4.__file__", "f4.go", 0, 0, "{}");
    fx->f4_init = cbm_gbuf_upsert_node(gb, "Function", "init", "p.f4.init", "f4.go", 1, 5, "{}");
    fx->f4_cls = cbm_gbuf_upsert_node(gb, "Class", "Service", "p.f4.Service", "f4.go", 6, 20, "{}");

    fx->f5_file = cbm_gbuf_upsert_node(gb, "File", "f5.go", "p.f5.__file__", "f5.go", 0, 0, "{}");
    fx->f5_helper =
        cbm_gbuf_upsert_node(gb, "Function", "Helper", "p.f5.Helper", "f5.go", 1, 8, "{}");

    /* Intra-deleted and deleted-to-deleted edges */
    cbm_gbuf_insert_edge(gb, fx->f0_init, fx->f0_helper, "CALLS", "{}");
    cbm_gbuf_insert_edge(gb, fx->f0_init, fx->f1_init, "CALLS", "{}");
    /* Self-loops on deleted and surviving nodes */
    cbm_gbuf_insert_edge(gb, fx->f2_helper, fx->f2_helper, "CALLS", "{}");
    cbm_gbuf_insert_edge(gb, fx->f5_helper, fx->f5_helper, "CALLS", "{}");
    /* Deleted -> surviving (tests surviving target bucket compaction) */
    cbm_gbuf_insert_edge(gb, fx->f1_init, fx->f3_init, "CALLS", "{}");
    cbm_gbuf_insert_edge(gb, fx->f1_init, fx->f3_init, "USAGE", "{}");
    /* Surviving -> deleted AND surviving -> surviving from same source (tests source bucket
     * compaction) */
    cbm_gbuf_insert_edge(gb, fx->f3_init, fx->f2_init, "CALLS", "{}");
    cbm_gbuf_insert_edge(gb, fx->f3_init, fx->f4_init, "CALLS", "{}");
    cbm_gbuf_insert_edge(gb, fx->f5_helper, fx->f3_init, "CALLS", "{}");
    /* Multi-symbol IMPORTS edges: surviving->surviving and surviving->deleted */
    cbm_gbuf_insert_edge(gb, fx->f3_file, fx->f4_file, "IMPORTS", "{\"local_name\":\"A\"}");
    cbm_gbuf_insert_edge(gb, fx->f3_file, fx->f4_file, "IMPORTS", "{\"local_name\":\"B\"}");
    cbm_gbuf_insert_edge(gb, fx->f4_file, fx->f2_file, "IMPORTS", "{\"local_name\":\"X\"}");
    cbm_gbuf_insert_edge(gb, fx->f4_file, fx->f2_file, "IMPORTS", "{\"local_name\":\"Y\"}");
}

/* Batch deletion must leave the exact same nodes, edges, primary indexes,
 * secondary indexes, dedup map, and dump output as per-file deletion. */
TEST(gbuf_delete_by_files_matches_single_delete_parity) {
    cbm_gbuf_t *single_gb = cbm_gbuf_new("proj", "/tmp/repo");
    cbm_gbuf_t *batch_gb = cbm_gbuf_new("proj", "/tmp/repo");
    ASSERT_NOT_NULL(single_gb);
    ASSERT_NOT_NULL(batch_gb);

    gbuf_batch_fixture_t sf = {0};
    gbuf_batch_fixture_t bf = {0};
    build_batch_delete_fixture(single_gb, &sf);
    build_batch_delete_fixture(batch_gb, &bf);

    const char *to_delete[] = {"f0.go", "f1.go", "f2.go"};
    int single_del = 0;
    for (int i = 0; i < 3; i++) {
        int rc = cbm_gbuf_delete_by_file(single_gb, to_delete[i]);
        ASSERT_GT(rc, 0);
        single_del += rc;
    }
    int batch_del = cbm_gbuf_delete_by_files(batch_gb, to_delete, 3);

    ASSERT_EQ(batch_del, single_del);
    ASSERT_EQ(batch_del, 11);
    ASSERT_EQ(cbm_gbuf_node_count(batch_gb), cbm_gbuf_node_count(single_gb));
    ASSERT_EQ(cbm_gbuf_node_count(batch_gb), 9);
    ASSERT_EQ(cbm_gbuf_edge_count(batch_gb), cbm_gbuf_edge_count(single_gb));
    ASSERT_EQ(cbm_gbuf_edge_count(batch_gb), 5);

    /* Primary QN & ID indexes: deleted nodes gone, surviving nodes intact. */
    const char *gone_qns[] = {"p.f0.__file__", "p.f0.init", "p.f0.Helper", "p.f0.OnlyDeleted",
                              "p.f1.__file__", "p.f1.init", "p.f1.Widget", "p.dup_del",
                              "p.f2.__file__", "p.f2.init", "p.f2.Helper"};
    for (size_t i = 0; i < sizeof(gone_qns) / sizeof(gone_qns[0]); i++) {
        ASSERT_NULL(cbm_gbuf_find_by_qn(single_gb, gone_qns[i]));
        ASSERT_NULL(cbm_gbuf_find_by_qn(batch_gb, gone_qns[i]));
    }
    ASSERT_NULL(cbm_gbuf_find_by_id(batch_gb, bf.f0_init));
    ASSERT_NULL(cbm_gbuf_find_by_id(batch_gb, bf.f1_cls));
    ASSERT_NULL(cbm_gbuf_find_by_id(batch_gb, bf.f2_helper));

    const char *kept_qns[] = {"p.f3.__file__", "p.f3.init",     "p.f3.Svc.Run",
                              "p.dup_keep",    "p.f4.__file__", "p.f4.init",
                              "p.f4.Service",  "p.f5.__file__", "p.f5.Helper"};
    for (size_t i = 0; i < sizeof(kept_qns) / sizeof(kept_qns[0]); i++) {
        const cbm_gbuf_node_t *sn = cbm_gbuf_find_by_qn(single_gb, kept_qns[i]);
        const cbm_gbuf_node_t *bn = cbm_gbuf_find_by_qn(batch_gb, kept_qns[i]);
        ASSERT_NOT_NULL(sn);
        ASSERT_NOT_NULL(bn);
        ASSERT_EQ(bn->id, sn->id);
        ASSERT_STR_EQ(bn->file_path, sn->file_path);
        ASSERT_EQ(cbm_gbuf_find_by_id(batch_gb, bn->id), bn);
    }

    /* Secondary node indexes (by label and by name) match exactly. */
    const char *labels[] = {"File", "Function", "Class", "Method"};
    const int want_labels[] = {3, 4, 1, 1};
    for (int i = 0; i < 4; i++) {
        const cbm_gbuf_node_t **sn = NULL;
        const cbm_gbuf_node_t **bn = NULL;
        int sc = -1;
        int bc = -1;
        ASSERT_EQ(cbm_gbuf_find_by_label(single_gb, labels[i], &sn, &sc), 0);
        ASSERT_EQ(cbm_gbuf_find_by_label(batch_gb, labels[i], &bn, &bc), 0);
        ASSERT_EQ(sc, want_labels[i]);
        ASSERT_EQ(bc, sc);
    }

    const char *names[] = {"init", "Helper", "OnlyDeleted", "Run"};
    const int want_names[] = {2, 1, 0, 1};
    for (int i = 0; i < 4; i++) {
        const cbm_gbuf_node_t **sn = NULL;
        const cbm_gbuf_node_t **bn = NULL;
        int sc = -1;
        int bc = -1;
        ASSERT_EQ(cbm_gbuf_find_by_name(single_gb, names[i], &sn, &sc), 0);
        ASSERT_EQ(cbm_gbuf_find_by_name(batch_gb, names[i], &bn, &bc), 0);
        ASSERT_EQ(sc, want_names[i]);
        ASSERT_EQ(bc, sc);
    }

    /* Edge type counts match exactly. */
    ASSERT_EQ(cbm_gbuf_edge_count_by_type(batch_gb, "CALLS"), 3);
    ASSERT_EQ(cbm_gbuf_edge_count_by_type(single_gb, "CALLS"), 3);
    ASSERT_EQ(cbm_gbuf_edge_count_by_type(batch_gb, "IMPORTS"), 2);
    ASSERT_EQ(cbm_gbuf_edge_count_by_type(single_gb, "IMPORTS"), 2);
    ASSERT_EQ(cbm_gbuf_edge_count_by_type(batch_gb, "USAGE"), 0);
    ASSERT_EQ(cbm_gbuf_edge_count_by_type(single_gb, "USAGE"), 0);

    /* Edge source/target secondary indexes: deleted endpoints have 0 edges;
     * surviving endpoints keep ONLY edges to surviving peers. */
    const cbm_gbuf_edge_t **edges = NULL;
    int ecount = -1;
    ASSERT_EQ(cbm_gbuf_find_edges_by_source_type(batch_gb, bf.f0_init, "CALLS", &edges, &ecount),
              0);
    ASSERT_EQ(ecount, 0);
    ASSERT_EQ(cbm_gbuf_find_edges_by_target_type(batch_gb, bf.f2_init, "CALLS", &edges, &ecount),
              0);
    ASSERT_EQ(ecount, 0);
    ASSERT_EQ(cbm_gbuf_find_edges_by_source_type(batch_gb, bf.f3_init, "CALLS", &edges, &ecount),
              0);
    ASSERT_EQ(ecount, 1);
    ASSERT_EQ(edges[0]->target_id, bf.f4_init);
    ASSERT_EQ(cbm_gbuf_find_edges_by_target_type(batch_gb, bf.f3_init, "CALLS", &edges, &ecount),
              0);
    ASSERT_EQ(ecount, 1);
    ASSERT_EQ(edges[0]->source_id, bf.f5_helper);
    ASSERT_EQ(cbm_gbuf_find_edges_by_target_type(batch_gb, bf.f3_init, "USAGE", &edges, &ecount),
              0);
    ASSERT_EQ(ecount, 0);
    ASSERT_EQ(cbm_gbuf_find_edges_by_source_type(batch_gb, bf.f4_file, "IMPORTS", &edges, &ecount),
              0);
    ASSERT_EQ(ecount, 0);
    ASSERT_EQ(cbm_gbuf_find_edges_by_source_type(batch_gb, bf.f3_file, "IMPORTS", &edges, &ecount),
              0);
    ASSERT_EQ(ecount, 2);

    /* Re-inserting a previously deleted QN works cleanly and does not resurrect
     * the old tombstoned node on store flush. */
    int64_t fresh_id =
        cbm_gbuf_upsert_node(batch_gb, "Function", "init", "p.f0.init", "f0.go", 10, 20, "{}");
    ASSERT_GT(fresh_id, 0);
    ASSERT_NEQ(fresh_id, bf.f0_init);
    int64_t fresh_edge = cbm_gbuf_insert_edge(batch_gb, bf.f3_init, fresh_id, "CALLS", "{}");
    ASSERT_GT(fresh_edge, 0);
    ASSERT_EQ(cbm_gbuf_node_count(batch_gb), 10);
    ASSERT_EQ(cbm_gbuf_edge_count(batch_gb), 6);

    /* Also confirm edge_by_key dedup entry for (f3_init, f2_init, CALLS) was
     * removed so re-inserting that tuple mints a new edge instead of hitting a
     * stale pointer. */
    int64_t reinserted_e = cbm_gbuf_insert_edge(batch_gb, bf.f3_init, bf.f2_init, "CALLS", "{}");
    ASSERT_GT(reinserted_e, 0);
    ASSERT_EQ(cbm_gbuf_edge_count(batch_gb), 7);

    /* Flush both buffers to verify dump liveness matches. */
    cbm_store_t *s_single = cbm_store_open_memory();
    cbm_store_t *s_batch = cbm_store_open_memory();
    ASSERT_NOT_NULL(s_single);
    ASSERT_NOT_NULL(s_batch);
    ASSERT_EQ(cbm_gbuf_flush_to_store(single_gb, s_single), 0);
    ASSERT_EQ(cbm_gbuf_flush_to_store(batch_gb, s_batch), 0);
    ASSERT_EQ(cbm_store_count_nodes(s_single, "proj"), 9);
    ASSERT_EQ(cbm_store_count_edges(s_single, "proj"), 5);
    /* batch_gb has +1 fresh node, +1 valid edge (the orphan edge to deleted
     * f2_init is dropped by flush). */
    ASSERT_EQ(cbm_store_count_nodes(s_batch, "proj"), 10);
    ASSERT_EQ(cbm_store_count_edges(s_batch, "proj"), 6);

    cbm_store_close(s_single);
    cbm_store_close(s_batch);
    cbm_gbuf_free(single_gb);
    cbm_gbuf_free(batch_gb);
    PASS();
}

TEST(gbuf_delete_by_files_edge_cases) {
    cbm_gbuf_t *gb = cbm_gbuf_new("proj", "/tmp/repo");
    ASSERT_NOT_NULL(gb);

    int64_t a1 = cbm_gbuf_upsert_node(gb, "Function", "fa", "p.fa", "a.go", 1, 5, "{}");
    int64_t b1 = cbm_gbuf_upsert_node(gb, "Function", "fb", "p.fb", "b.go", 1, 5, "{}");
    int64_t c1 = cbm_gbuf_upsert_node(gb, "Function", "fc", "p.fc", "c.go", 1, 5, "{}");
    cbm_gbuf_insert_edge(gb, a1, b1, "CALLS", "{}");
    cbm_gbuf_insert_edge(gb, b1, c1, "CALLS", "{}");

    /* Invalid inputs return -1 (CBM_NOT_FOUND). */
    const char *one[] = {"a.go"};
    ASSERT_EQ(cbm_gbuf_delete_by_files(NULL, one, 1), -1);
    ASSERT_EQ(cbm_gbuf_delete_by_files(gb, one, -1), -1);
    ASSERT_EQ(cbm_gbuf_delete_by_files(gb, NULL, 2), -1);
    ASSERT_EQ(cbm_gbuf_delete_by_file(NULL, "a.go"), -1);
    ASSERT_EQ(cbm_gbuf_delete_by_file(gb, NULL), -1);

    /* Zero count and all-NULL arrays are no-ops and scan zero nodes/edges. */
    uint64_t ns0 = atomic_load_explicit(&g_gbuf_delete_node_scans, memory_order_relaxed);
    uint64_t es0 = atomic_load_explicit(&g_gbuf_delete_edge_scans, memory_order_relaxed);
    const char *all_null[] = {NULL, NULL};
    ASSERT_EQ(cbm_gbuf_delete_by_files(gb, NULL, 0), 0);
    ASSERT_EQ(cbm_gbuf_delete_by_files(gb, one, 0), 0);
    ASSERT_EQ(cbm_gbuf_delete_by_files(gb, all_null, 1), 0);
    ASSERT_EQ(cbm_gbuf_delete_by_files(gb, all_null, 2), 0);
    ASSERT_EQ(atomic_load_explicit(&g_gbuf_delete_node_scans, memory_order_relaxed) - ns0, 0);
    ASSERT_EQ(atomic_load_explicit(&g_gbuf_delete_edge_scans, memory_order_relaxed) - es0, 0);
    ASSERT_EQ(cbm_gbuf_node_count(gb), 3);
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 2);

    /* Non-existent paths only: scans nodes once, deletes 0, skips edge cascade. */
    es0 = atomic_load_explicit(&g_gbuf_delete_edge_scans, memory_order_relaxed);
    const char *missing[] = {"nope1.go", "nope2.go"};
    ASSERT_EQ(cbm_gbuf_delete_by_files(gb, missing, 2), 0);
    ASSERT_EQ(atomic_load_explicit(&g_gbuf_delete_edge_scans, memory_order_relaxed) - es0, 0);
    ASSERT_EQ(cbm_gbuf_node_count(gb), 3);

    /* Mix of NULL, duplicates, non-existent, and matching path. */
    const char *mixed[] = {NULL, "a.go", "missing.go", "a.go", NULL};
    ASSERT_EQ(cbm_gbuf_delete_by_files(gb, mixed, 5), 1);
    ASSERT_EQ(cbm_gbuf_node_count(gb), 2);
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 1);
    ASSERT_NULL(cbm_gbuf_find_by_qn(gb, "p.fa"));
    ASSERT_NOT_NULL(cbm_gbuf_find_by_qn(gb, "p.fb"));

    /* Idempotent second call deletes 0 and skips edge cascade. */
    es0 = atomic_load_explicit(&g_gbuf_delete_edge_scans, memory_order_relaxed);
    ASSERT_EQ(cbm_gbuf_delete_by_files(gb, mixed, 5), 0);
    ASSERT_EQ(atomic_load_explicit(&g_gbuf_delete_edge_scans, memory_order_relaxed) - es0, 0);

    /* Deleting all remaining files empties buffer and secondary indexes. */
    const char *rest[] = {"b.go", "c.go"};
    ASSERT_EQ(cbm_gbuf_delete_by_files(gb, rest, 2), 2);
    ASSERT_EQ(cbm_gbuf_node_count(gb), 0);
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 0);
    const cbm_gbuf_node_t **nodes = NULL;
    int ncount = -1;
    ASSERT_EQ(cbm_gbuf_find_by_label(gb, "Function", &nodes, &ncount), 0);
    ASSERT_EQ(ncount, 0);
    ASSERT_EQ(cbm_gbuf_edge_count_by_type(gb, "CALLS"), 0);
    cbm_gbuf_free(gb);

    /* Worker buffer (no secondary indexes, no by_id array) still batch-deletes cleanly. */
    _Atomic int64_t ids;
    atomic_init(&ids, 100);
    cbm_gbuf_t *w = cbm_gbuf_new_worker("proj", "/tmp/repo", &ids);
    ASSERT_NOT_NULL(w);
    int64_t wa = cbm_gbuf_upsert_node(w, "Function", "wa", "p.wa", "wa.go", 1, 5, "{}");
    int64_t wb = cbm_gbuf_upsert_node(w, "Function", "wb", "p.wb", "wb.go", 1, 5, "{}");
    int64_t wc = cbm_gbuf_upsert_node(w, "Function", "wc", "p.wc", "wc.go", 1, 5, "{}");
    cbm_gbuf_insert_edge(w, wa, wb, "CALLS", "{}");
    cbm_gbuf_insert_edge(w, wb, wc, "CALLS", "{}");
    const char *wdel[] = {"wa.go", "wb.go"};
    ASSERT_EQ(cbm_gbuf_delete_by_files(w, wdel, 2), 2);
    ASSERT_EQ(cbm_gbuf_node_count(w), 1);
    ASSERT_EQ(cbm_gbuf_edge_count(w), 0);
    ASSERT_NULL(cbm_gbuf_find_by_qn(w, "p.wa"));
    ASSERT_NULL(cbm_gbuf_find_by_qn(w, "p.wb"));
    ASSERT_NOT_NULL(cbm_gbuf_find_by_qn(w, "p.wc"));
    cbm_gbuf_free(w);
    PASS();
}

/* Deterministic complexity guard (#1172): deleting K=20 files from N=200 nodes
 * and E=400 edges must scan exactly N nodes and E edges (1 pass), NOT K*N. */
TEST(gbuf_delete_by_files_single_pass_scan_work) {
    enum { N_FILES = 40, NODES_PER_FILE = 5, K_DEL = 20, N_NODES = N_FILES * NODES_PER_FILE };
    cbm_gbuf_t *gb_loop = cbm_gbuf_new("proj", "/tmp/repo");
    cbm_gbuf_t *gb_batch = cbm_gbuf_new("proj", "/tmp/repo");
    ASSERT_NOT_NULL(gb_loop);
    ASSERT_NOT_NULL(gb_batch);

    int64_t loop_ids[N_NODES];
    int64_t batch_ids[N_NODES];
    char fp[32];
    char name[32];
    char qn[64];
    int idx = 0;
    for (int f = 0; f < N_FILES; f++) {
        snprintf(fp, sizeof(fp), "src/f%02d.go", f);
        for (int j = 0; j < NODES_PER_FILE; j++) {
            snprintf(name, sizeof(name), "fn_%d", j);
            snprintf(qn, sizeof(qn), "proj.f%02d.fn_%d", f, j);
            loop_ids[idx] =
                cbm_gbuf_upsert_node(gb_loop, "Function", name, qn, fp, j + 1, j + 2, "{}");
            batch_ids[idx] =
                cbm_gbuf_upsert_node(gb_batch, "Function", name, qn, fp, j + 1, j + 2, "{}");
            idx++;
        }
    }
    for (int i = 0; i < N_NODES; i++) {
        int tgt1 = (i + 1) % N_NODES;
        int tgt2 = (i + 7) % N_NODES;
        cbm_gbuf_insert_edge(gb_loop, loop_ids[i], loop_ids[tgt1], "CALLS", "{}");
        cbm_gbuf_insert_edge(gb_loop, loop_ids[i], loop_ids[tgt2], "USAGE", "{}");
        cbm_gbuf_insert_edge(gb_batch, batch_ids[i], batch_ids[tgt1], "CALLS", "{}");
        cbm_gbuf_insert_edge(gb_batch, batch_ids[i], batch_ids[tgt2], "USAGE", "{}");
    }
    int total_edges = cbm_gbuf_edge_count(gb_batch);
    ASSERT_EQ(total_edges, N_NODES * 2);

    char del_storage[K_DEL][32];
    const char *del_paths[K_DEL];
    for (int i = 0; i < K_DEL; i++) {
        snprintf(del_storage[i], sizeof(del_storage[i]), "src/f%02d.go", i * 2);
        del_paths[i] = del_storage[i];
    }

    uint64_t ns0 = atomic_load_explicit(&g_gbuf_delete_node_scans, memory_order_relaxed);
    uint64_t es0 = atomic_load_explicit(&g_gbuf_delete_edge_scans, memory_order_relaxed);
    int loop_deleted = 0;
    for (int i = 0; i < K_DEL; i++) {
        loop_deleted += cbm_gbuf_delete_by_file(gb_loop, del_paths[i]);
    }
    uint64_t loop_node_scans =
        atomic_load_explicit(&g_gbuf_delete_node_scans, memory_order_relaxed) - ns0;
    uint64_t loop_edge_scans =
        atomic_load_explicit(&g_gbuf_delete_edge_scans, memory_order_relaxed) - es0;

    ns0 = atomic_load_explicit(&g_gbuf_delete_node_scans, memory_order_relaxed);
    es0 = atomic_load_explicit(&g_gbuf_delete_edge_scans, memory_order_relaxed);
    int batch_deleted = cbm_gbuf_delete_by_files(gb_batch, del_paths, K_DEL);
    uint64_t batch_node_scans =
        atomic_load_explicit(&g_gbuf_delete_node_scans, memory_order_relaxed) - ns0;
    uint64_t batch_edge_scans =
        atomic_load_explicit(&g_gbuf_delete_edge_scans, memory_order_relaxed) - es0;

    ASSERT_EQ(batch_deleted, loop_deleted);
    ASSERT_EQ(batch_deleted, K_DEL * NODES_PER_FILE);
    ASSERT_EQ(cbm_gbuf_node_count(gb_batch), cbm_gbuf_node_count(gb_loop));
    ASSERT_EQ(cbm_gbuf_edge_count(gb_batch), cbm_gbuf_edge_count(gb_loop));

    /* Per-file loop scanned K*N nodes and cascaded K times; batch scanned
     * exactly N nodes and cascaded exactly E edges once. */
    ASSERT_EQ(loop_node_scans, (uint64_t)K_DEL * N_NODES);
    ASSERT_EQ(batch_node_scans, (uint64_t)N_NODES);
    ASSERT_GT(loop_edge_scans, (uint64_t)total_edges * 5);
    ASSERT_EQ(batch_edge_scans, (uint64_t)total_edges);

    cbm_gbuf_free(gb_loop);
    cbm_gbuf_free(gb_batch);
    PASS();
}

TEST(gbuf_delete_by_files_summary_log) {
    cbm_gbuf_t *gb = cbm_gbuf_new("proj", "/tmp/repo");
    ASSERT_NOT_NULL(gb);
    cbm_gbuf_upsert_node(gb, "Function", "a", "p.a", "a.go", 1, 5, "{}");
    cbm_gbuf_upsert_node(gb, "Function", "b", "p.b", "b.go", 1, 5, "{}");
    cbm_gbuf_upsert_node(gb, "Function", "c", "p.c", "c.go", 1, 5, "{}");

    /* Batch call emits one summary gbuf.delete_by_files line (unique file count). */
    const char *batch[] = {"a.go", "b.go", "a.go"};
    capture_logs_start();
    int del = cbm_gbuf_delete_by_files(gb, batch, 3);
    const char *logs = capture_logs_end();
    ASSERT_EQ(del, 2);
    ASSERT_NOT_NULL(strstr(logs, "msg=gbuf.delete_by_files "));
    ASSERT_NOT_NULL(strstr(logs, "files=2 "));
    ASSERT_NOT_NULL(strstr(logs, "scanned=3 "));
    ASSERT_NOT_NULL(strstr(logs, "deleted=2"));
    ASSERT_NULL(strstr(logs, "msg=gbuf.delete_by_file "));

    /* Single-file API keeps its gbuf.delete_by_file log line unchanged. */
    capture_logs_start();
    del = cbm_gbuf_delete_by_file(gb, "c.go");
    logs = capture_logs_end();
    ASSERT_EQ(del, 1);
    ASSERT_NOT_NULL(strstr(logs, "msg=gbuf.delete_by_file "));
    ASSERT_NOT_NULL(strstr(logs, "file=c.go "));
    ASSERT_NOT_NULL(strstr(logs, "deleted=1"));

    cbm_gbuf_free(gb);
    PASS();
}

/* Stale node left in gb->nodes by delete_by_label sharing a QN with a later
 * live node: purging only the stale node's file must leave the live node and
 * its edges intact, and purging a batch covering both files (visiting the
 * stale object first) must remove the live node and cascade its edges cleanly. */
TEST(gbuf_delete_by_files_stale_same_qn_preserves_and_cascades_live) {
    cbm_gbuf_t *gb = cbm_gbuf_new("proj", "/tmp/repo");
    ASSERT_NOT_NULL(gb);

    /* Stale object remains in gb->nodes[0] with non-NULL QN after delete_by_label. */
    int64_t stale_id =
        cbm_gbuf_upsert_node(gb, "Class", "OldSym", "p.Shared", "stale.go", 1, 5, "{}");
    ASSERT_GT(stale_id, 0);
    ASSERT_EQ(cbm_gbuf_delete_by_label(gb, "Class"), 0);
    ASSERT_NULL(cbm_gbuf_find_by_qn(gb, "p.Shared"));

    /* Live node inserted after stale object with the exact same QN. */
    int64_t live_id =
        cbm_gbuf_upsert_node(gb, "Function", "LiveSym", "p.Shared", "live.go", 10, 20, "{}");
    ASSERT_GT(live_id, 0);
    ASSERT_NEQ(live_id, stale_id);

    /* Surviving peer and competing same-name decoy in another file. */
    int64_t peer_id = cbm_gbuf_upsert_node(gb, "Function", "Peer", "p.Peer", "keep.go", 1, 5, "{}");
    int64_t decoy_id =
        cbm_gbuf_upsert_node(gb, "Function", "LiveSym", "p.Decoy", "keep.go", 6, 10, "{}");
    ASSERT_GT(peer_id, 0);
    ASSERT_GT(decoy_id, 0);

    cbm_gbuf_insert_edge(gb, live_id, peer_id, "CALLS", "{}");
    cbm_gbuf_insert_edge(gb, peer_id, live_id, "USAGE", "{}");
    cbm_gbuf_insert_edge(gb, peer_id, decoy_id, "CALLS", "{}");
    ASSERT_EQ(cbm_gbuf_node_count(gb), 3);
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 3);

    /* Deleting only the stale node's file (both batch and single-file paths)
     * must not strip the live node's QN mapping or touch its edges. */
    const char *stale_only[] = {"stale.go", "missing.go"};
    ASSERT_EQ(cbm_gbuf_delete_by_files(gb, stale_only, 2), 0);
    ASSERT_EQ(cbm_gbuf_delete_by_file(gb, "stale.go"), 0);

    const cbm_gbuf_node_t *live = cbm_gbuf_find_by_qn(gb, "p.Shared");
    ASSERT_NOT_NULL(live);
    ASSERT_EQ(live->id, live_id);
    ASSERT_STR_EQ(live->file_path, "live.go");
    ASSERT_EQ(cbm_gbuf_find_by_id(gb, live_id), live);
    ASSERT_EQ(cbm_gbuf_node_count(gb), 3);
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 3);

    const cbm_gbuf_edge_t **edges = NULL;
    int ecount = -1;
    ASSERT_EQ(cbm_gbuf_find_edges_by_source_type(gb, live_id, "CALLS", &edges, &ecount), 0);
    ASSERT_EQ(ecount, 1);
    ASSERT_EQ(cbm_gbuf_find_edges_by_target_type(gb, live_id, "USAGE", &edges, &ecount), 0);
    ASSERT_EQ(ecount, 1);

    /* Batch-purging both files visits the stale object before the live node:
     * it must skip the stale object, delete the live node, clear its QN/ID and
     * secondary entries, and cascade both of its edges while keeping peer->decoy. */
    const char *both_files[] = {"stale.go", "live.go"};
    ASSERT_EQ(cbm_gbuf_delete_by_files(gb, both_files, 2), 1);
    ASSERT_NULL(cbm_gbuf_find_by_qn(gb, "p.Shared"));
    ASSERT_NULL(cbm_gbuf_find_by_id(gb, live_id));
    ASSERT_EQ(cbm_gbuf_node_count(gb), 2);
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 1);
    ASSERT_EQ(cbm_gbuf_edge_count_by_type(gb, "CALLS"), 1);
    ASSERT_EQ(cbm_gbuf_edge_count_by_type(gb, "USAGE"), 0);

    ASSERT_EQ(cbm_gbuf_find_edges_by_source_type(gb, live_id, "CALLS", &edges, &ecount), 0);
    ASSERT_EQ(ecount, 0);
    ASSERT_EQ(cbm_gbuf_find_edges_by_target_type(gb, live_id, "USAGE", &edges, &ecount), 0);
    ASSERT_EQ(ecount, 0);
    ASSERT_EQ(cbm_gbuf_find_edges_by_target_type(gb, peer_id, "CALLS", &edges, &ecount), 0);
    ASSERT_EQ(ecount, 0);
    ASSERT_EQ(cbm_gbuf_find_edges_by_source_type(gb, peer_id, "USAGE", &edges, &ecount), 0);
    ASSERT_EQ(ecount, 0);
    ASSERT_EQ(cbm_gbuf_find_edges_by_source_type(gb, peer_id, "CALLS", &edges, &ecount), 0);
    ASSERT_EQ(ecount, 1);
    ASSERT_EQ(edges[0]->target_id, decoy_id);

    const cbm_gbuf_node_t **nodes = NULL;
    int ncount = -1;
    ASSERT_EQ(cbm_gbuf_find_by_label(gb, "Function", &nodes, &ncount), 0);
    ASSERT_EQ(ncount, 2);
    ASSERT_EQ(cbm_gbuf_find_by_name(gb, "LiveSym", &nodes, &ncount), 0);
    ASSERT_EQ(ncount, 1);
    ASSERT_EQ(nodes[0]->id, decoy_id);

    /* Same-file case via single-file delete: stale object and live node share
     * both QN and file_path, with stale visited first. */
    int64_t s2 = cbm_gbuf_upsert_node(gb, "Class", "OldSame", "p.Same", "same.go", 1, 3, "{}");
    ASSERT_GT(s2, 0);
    ASSERT_EQ(cbm_gbuf_delete_by_label(gb, "Class"), 0);
    int64_t l2 = cbm_gbuf_upsert_node(gb, "Function", "LiveSame", "p.Same", "same.go", 4, 8, "{}");
    ASSERT_GT(l2, 0);
    ASSERT_NEQ(l2, s2);
    cbm_gbuf_insert_edge(gb, l2, peer_id, "CALLS", "{}");
    ASSERT_EQ(cbm_gbuf_delete_by_file(gb, "same.go"), 1);
    ASSERT_NULL(cbm_gbuf_find_by_qn(gb, "p.Same"));
    ASSERT_NULL(cbm_gbuf_find_by_id(gb, l2));
    ASSERT_EQ(cbm_gbuf_edge_count(gb), 1);

    cbm_gbuf_free(gb);
    PASS();
}

SUITE(graph_buffer) {
    RUN_TEST(gbuf_worker_buffer_keeps_no_by_id_array);
    /* Original tests */
    RUN_TEST(gbuf_create_free);
    RUN_TEST(gbuf_free_null);
    RUN_TEST(gbuf_upsert_node);
    RUN_TEST(gbuf_upsert_updates);
    RUN_TEST(gbuf_swift_declaration_and_extension_keep_both_markers);
    RUN_TEST(gbuf_partial_class_keeps_losing_partial_base_classes);
    RUN_TEST(gbuf_non_partial_collision_keeps_one_base);
    RUN_TEST(gbuf_partial_class_merge_stress);
    RUN_TEST(gbuf_find_by_id);
    RUN_TEST(gbuf_find_by_label);
    RUN_TEST(gbuf_find_by_name);
    RUN_TEST(gbuf_typed_only_node_not_found_by_name);
    RUN_TEST(gbuf_named_definition_keeps_the_node_from_a_typed_only_one);
    RUN_TEST(gbuf_node_of_a_shared_name_does_not_depend_on_the_order);
    RUN_TEST(gbuf_swift_merge_keeps_the_name_index_on_the_mark);
    RUN_TEST(gbuf_property_setter_keeps_the_name_index_on_the_mark);
    RUN_TEST(gbuf_delete_by_label);
    RUN_TEST(gbuf_insert_edge);
#if defined(CBM_MEM_TEST_API) && CBM_MEM_TEST_API
    RUN_TEST(gbuf_edge_append_oom_is_not_success);
#endif
    RUN_TEST(gbuf_edge_dedup);
    RUN_TEST(gbuf_imports_multi_symbol_dedup);
    RUN_TEST(gbuf_imports_long_local_name_no_collision);
    RUN_TEST(gbuf_find_edges_by_source_type);
    RUN_TEST(gbuf_find_edges_by_target_type);
    RUN_TEST(gbuf_find_edges_by_type);
    RUN_TEST(gbuf_delete_edges_by_type);
    RUN_TEST(gbuf_edge_count_by_type);
    RUN_TEST(gbuf_dump_empty);
    RUN_TEST(gbuf_flush_to_store);
    RUN_TEST(gbuf_many_nodes);

    /* Node edge cases */
    RUN_TEST(gbuf_upsert_null_qn);
    RUN_TEST(gbuf_upsert_empty_qn);
    RUN_TEST(gbuf_upsert_same_qn_updates_all_fields);
    RUN_TEST(gbuf_upsert_definition_beats_same_qn_macro_c1);
    RUN_TEST(gbuf_merge_definition_beats_same_qn_macro_c1);
    RUN_TEST(gbuf_variants_cross_label_order_independent);
    RUN_TEST(gbuf_variants_keep_every_span);
    RUN_TEST(gbuf_variants_travel_through_worker_merge);
    RUN_TEST(gbuf_handlers_travel_through_worker_merge);
    RUN_TEST(gbuf_dump_registered_handlers_make_dependent_files);
    RUN_TEST(gbuf_variants_written_once_at_export);
    RUN_TEST(gbuf_upsert_long_qn);
    RUN_TEST(gbuf_find_by_qn_missing);
    RUN_TEST(gbuf_find_by_id_missing);
    RUN_TEST(gbuf_find_by_label_no_matches);
    RUN_TEST(gbuf_find_by_name_multiple);
    RUN_TEST(gbuf_delete_by_label_cascades_edges);
    RUN_TEST(gbuf_node_count_empty);
    RUN_TEST(gbuf_upsert_100_nodes_stress);

    /* Edge edge cases */
    RUN_TEST(gbuf_edge_nonexistent_endpoints);
    RUN_TEST(gbuf_edge_dedup_merges_properties);
    RUN_TEST(gbuf_edge_count_empty);
    RUN_TEST(gbuf_edge_count_by_type_missing);
    RUN_TEST(gbuf_delete_edges_preserves_other_types);
    RUN_TEST(gbuf_find_edges_by_target_type_multiple);

    /* Merge tests */
    RUN_TEST(gbuf_merge_overlapping_qns);
    RUN_TEST(gbuf_merge_edge_dedup);
    RUN_TEST(gbuf_merge_empty_src_into_populated_dst);
    RUN_TEST(gbuf_merge_populated_src_into_empty_dst);
    RUN_TEST(gbuf_merge_null_args);

    /* Flush/merge-into-store tests */
    RUN_TEST(gbuf_flush_to_store_null);
    RUN_TEST(gbuf_flush_verify_store_data);
    RUN_TEST(gbuf_merge_into_store_preserves);
    RUN_TEST(gbuf_flush_skips_orphan_edges);

    /* Edge property merge determinism */
    RUN_TEST(gbuf_edge_props_merge_is_order_independent);
    RUN_TEST(gbuf_edge_props_merge_prefers_higher_confidence);
    RUN_TEST(gbuf_edge_props_unreadable_confidence_does_not_displace_absent);
    RUN_TEST(gbuf_calls_edge_keeps_earliest_call_site);
    RUN_TEST(gbuf_calls_edge_confidence_outranks_line);
    RUN_TEST(gbuf_edge_props_merge_keeps_existing_on_empty);

    /* Shared ID tests */
    RUN_TEST(gbuf_shared_ids_unique);
    RUN_TEST(gbuf_shared_ids_null_fallback);
    RUN_TEST(gbuf_next_id_set_next_id_roundtrip);
    RUN_TEST(gbuf_next_id_null_safe);

    /* Publish failure reporting */
    RUN_TEST(gbuf_dump_failure_logs_reason);

    /* Batch stale-file deletion (#1172) */
    RUN_TEST(gbuf_delete_by_files_matches_single_delete_parity);
    RUN_TEST(gbuf_delete_by_files_edge_cases);
    RUN_TEST(gbuf_delete_by_files_single_pass_scan_work);
    RUN_TEST(gbuf_delete_by_files_summary_log);
    RUN_TEST(gbuf_delete_by_files_stale_same_qn_preserves_and_cascades_live);
}
