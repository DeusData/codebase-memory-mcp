/*
 * trace_follow.c -- trace_path with follow_projects: the path through linked projects.
 *
 * One walk over the stores of several projects. In a project it follows the
 * calls of a cross_service trace and the OVERRIDE edges between a contract and
 * its implementations (all of them: which one runs is not known here); a CROSS_*
 * edge leads to the function it names in the other project's store. Nothing is
 * guessed from names alone: a far end that cannot be entered is a stop, with the
 * reason, and the path ends there.
 */
#include "mcp/trace_follow.h"

#include "foundation/compat.h"
#include "foundation/constants.h"
#include "foundation/dyn_array.h"
#include "foundation/hash_table.h"
#include "foundation/mem_core.h"
#include "foundation/platform.h"
#include "mcp/compact_out.h"
#include "mcp/mcp_internal.h"
#include "pipeline/pipeline.h"

#include <sqlite3.h>
#include <yyjson/yyjson.h>

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

enum { TRACE_FOLLOW_KEY = 48 };

typedef enum {
    TRACE_FOLLOW_CALLS,     /* the next functions in the same project */
    TRACE_FOLLOW_OVERRIDES, /* contract <-> implementation */
    TRACE_FOLLOW_FAR,       /* the far ends of the CROSS_* edges */
    TRACE_FOLLOW_RESOLVE,   /* a far end, looked up in its own store */
    TRACE_FOLLOW_SQL_COUNT,
} trace_follow_sql_t;

/* The two ends of an edge to a Route or Channel. */
#define TRACE_FOLLOW_SERVES "('HANDLES', 'LISTENS_ON')"
#define TRACE_FOLLOW_SENDS \
    "('HTTP_CALLS', 'ASYNC_CALLS', 'GRPC_CALLS', 'GRAPHQL_CALLS', 'TRPC_CALLS', 'EMITS')"
#define TRACE_FOLLOW_BESIDE(edge, types)                                                           \
    "EXISTS (SELECT 1 FROM edges x WHERE x.source_id = " edge ".source_id AND x.target_id = " edge \
    ".target_id AND x.type IN " types ")"
#define TRACE_FOLLOW_ENDS(edge)                             \
    "json_each(coalesce(json_extract(" edge ".properties, " \
    "'$.targets'), json_array(json(" edge ".properties)))) f"

#define TRACE_FOLLOW_NODE "b.id, b.name, b.qualified_name, b.file_path, b.properties, e.type, "

static const char trace_follow_far_sql[] =
    "SELECT json_extract(f.value, '$.target_project') AS far_project, "
    "coalesce(json_extract(f.value, '$.target_function'), ''), "
    "coalesce(json_extract(f.value, '$.target_file'), ''), e.type, "
    "r.name, " TRACE_FOLLOW_BESIDE("e", TRACE_FOLLOW_SERVES) ", " TRACE_FOLLOW_BESIDE(
        "e", TRACE_FOLLOW_SENDS) ", e.id "
                                 "FROM edges e JOIN nodes r ON r.id = "
                                 "e.target_id, " TRACE_FOLLOW_ENDS(
                                     "e") " WHERE e.source_id = ?1 AND e.type LIKE 'CROSS\\_%' "
                                          "ESCAPE '\\' "
                                          "AND far_project IS NOT NULL ORDER BY e.type, "
                                          "r.name, r.id, f.key";

/* The nodes a far end may be: its name in its file. The link is written on both
 * sides, so the edge back (type ?6, naming ?3 ?4 ?5) tells which node it is and
 * on which side of the route it stands. */
static const char trace_follow_resolve_sql[] =
    "SELECT n.id, n.name, n.qualified_name, n.file_path, "
    "coalesce(max(f.value IS NOT NULL), 0), "
    "coalesce(max(f.value IS NOT NULL AND " TRACE_FOLLOW_BESIDE(
        "e", TRACE_FOLLOW_SERVES) "), 0), "
                                  "coalesce(max(f.value IS NOT NULL AND " TRACE_FOLLOW_BESIDE(
                                      "e",
                                      TRACE_FOLLOW_SENDS) "), 0), "
                                                          "EXISTS (SELECT 1 FROM edges h WHERE "
                                                          "h.source_id = n.id AND h.type "
                                                          "IN " TRACE_FOLLOW_SERVES ") "
                                                          "FROM nodes n LEFT JOIN edges e ON "
                                                          "e.source_id = n.id AND e.type = ?6 "
                                                          "LEFT JOIN " TRACE_FOLLOW_ENDS(
                                                              "e") " ON json_extract(f.value, "
                                                                   "'$.target_project') = ?3 "
                                                                   "AND json_extract(f.value, "
                                                                   "'$.target_function') = ?4 "
                                                                   "AND json_extract(f.value, "
                                                                   "'$.target_file') = ?5 "
                                                                   "WHERE n.name = ?1 AND "
                                                                   "n.file_path = ?2 AND n.label "
                                                                   "NOT IN ('Route', 'Channel') "
                                                                   "GROUP BY n.id ORDER BY "
                                                                   "n.qualified_name, n.id";

/* [0] outbound, [1] inbound. The seventh column of TRACE_FOLLOW_CALLS: the
 * target is a Route that ends the path, as no project here is known to serve
 * it. A served one goes on: DATA_FLOWS leads to a handler in this project, the
 * CROSS_* edge to one in another. */
static const char *const trace_follow_sql[2][TRACE_FOLLOW_SQL_COUNT] = {
    {"SELECT " TRACE_FOLLOW_NODE "b.label = 'Route', e.properties FROM edges e "
     "JOIN nodes b ON b.id = e.target_id WHERE e.source_id = ?1 AND CASE b.label "
     "WHEN 'Route' THEN e.type IN " TRACE_FOLLOW_SENDS " AND NOT EXISTS (SELECT 1 FROM edges x "
     "WHERE x.target_id = b.id AND (x.type = 'HANDLES' OR (x.source_id = e.source_id "
     "AND x.type LIKE 'CROSS\\_%' ESCAPE '\\'))) "
     "ELSE e.type IN ('CALLS', 'DATA_FLOWS') END ORDER BY b.qualified_name, b.id, e.type",
     "SELECT " TRACE_FOLLOW_NODE "0, e.properties FROM edges e JOIN nodes b ON b.id = e.source_id "
     "WHERE e.target_id = ?1 AND e.type = 'OVERRIDE' AND b.label IN ('Function', 'Method') "
     "ORDER BY b.qualified_name, b.id",
     trace_follow_far_sql, trace_follow_resolve_sql},
    {"SELECT " TRACE_FOLLOW_NODE "0, e.properties FROM edges e JOIN nodes b ON b.id = e.source_id "
     "WHERE e.target_id = ?1 AND e.type IN ('CALLS', 'DATA_FLOWS') "
     "ORDER BY b.qualified_name, b.id, e.type",
     "SELECT " TRACE_FOLLOW_NODE "0, e.properties FROM edges e JOIN nodes b ON b.id = e.target_id "
     "WHERE e.source_id = ?1 AND e.type = 'OVERRIDE' AND b.label IN ('Function', 'Method') "
     "ORDER BY b.qualified_name, b.id",
     trace_follow_far_sql, trace_follow_resolve_sql},
};

typedef struct {
    int project; /* index in trace_follow_t.projects */
    int64_t id;
    int from; /* the row it was reached from; CBM_NOT_FOUND: a traced function */
    int hop;
    int hops_in; /* hops since the path entered the project */
    char *name;
    char *qn;
    char *file;
    char *via;
    char *route;    /* of a CROSS_* step */
    bool overrides; /* follow its OVERRIDE edges */
    bool contract;  /* reached inbound through OVERRIDE: only dispatching calls count */
    bool expanded;  /* its calls are followed; what is left are the overrides */
    bool link;      /* on the way to another service */
    int number;     /* in the answer; 0: a traced function, or not shown */
} trace_follow_row_t;

typedef struct {
    char *name;
    cbm_store_t *store;
    bool owned;
    const char *stop; /* why the path cannot enter; NULL: it can */
    sqlite3_stmt *sql[TRACE_FOLLOW_SQL_COUNT];
} trace_follow_project_t;

typedef struct {
    int from;
    char *project;
    char *function;
    const char *reason;
} trace_follow_stop_t;

typedef struct {
    int row;
    int hops_in; /* 0 on the way to another service */
} trace_follow_rank_t;

typedef struct {
    cbm_mcp_server_t *srv;
    bool inbound;
    bool include_tests;
    int depth;
    int max_rows;
    CBM_DYN_ARRAY(trace_follow_row_t) rows; /* the traced functions first */
    CBM_DYN_ARRAY(int) queue;
    CBM_DYN_ARRAY(trace_follow_project_t) projects; /* in the order they are reached */
    CBM_DYN_ARRAY(trace_follow_stop_t) stops;
    CBM_DYN_ARRAY(trace_follow_rank_t) order; /* the rows, the first to show first */
    CBMHashTable *seen;                       /* "<project>:<node id>" -> row index + 1 */
    int roots;
    bool peek;   /* past `depth`: only ask whether there is more */
    bool more;   /* the answer to that, for one row */
    int beyond;  /* rows at `depth` whose path goes on */
    bool capped; /* the engine's ceiling, or a cancelled request */
    bool failed; /* a query or an allocation failed; the path may be incomplete */
} trace_follow_t;

static void trace_follow_seen_free(const char *key, void *value, void *userdata) {
    (void)value;
    (void)userdata;
    cbm_free(CBM_MEM_CLASS_OTHER, (void *)key);
}

static void trace_follow_row_free(const trace_follow_row_t *row) {
    cbm_free(CBM_MEM_CLASS_OTHER, row->name);
    cbm_free(CBM_MEM_CLASS_OTHER, row->qn);
    cbm_free(CBM_MEM_CLASS_OTHER, row->file);
    cbm_free(CBM_MEM_CLASS_OTHER, row->via);
    cbm_free(CBM_MEM_CLASS_OTHER, row->route);
}

static void trace_follow_project_free(const trace_follow_project_t *project) {
    for (int k = 0; k < TRACE_FOLLOW_SQL_COUNT; k++) {
        sqlite3_finalize(project->sql[k]);
    }
    if (project->owned) {
        cbm_store_close(project->store);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, project->name);
}

static void trace_follow_free(trace_follow_t *t) {
    for (int i = 0; i < t->rows.count; i++) {
        trace_follow_row_free(&t->rows.items[i]);
    }
    for (int i = 0; i < t->projects.count; i++) {
        trace_follow_project_free(&t->projects.items[i]);
    }
    for (int i = 0; i < t->stops.count; i++) {
        cbm_free(CBM_MEM_CLASS_OTHER, t->stops.items[i].project);
        cbm_free(CBM_MEM_CLASS_OTHER, t->stops.items[i].function);
    }
    if (t->seen) {
        cbm_ht_foreach(t->seen, trace_follow_seen_free, NULL);
        cbm_ht_free(t->seen);
    }
    cbm_da_free(&t->rows);
    cbm_da_free(&t->queue);
    cbm_da_free(&t->projects);
    cbm_da_free(&t->stops);
    cbm_da_free(&t->order);
}

static char *trace_follow_copy(const char *text) {
    return cbm_mem_strdup(CBM_MEM_CLASS_OTHER, text ? text : "");
}

/* The project's place in `projects`, opened on first use; CBM_NOT_FOUND when out
 * of memory. `store` is the traced project's own, NULL for any other. */
static int trace_follow_project(trace_follow_t *t, const char *name, cbm_store_t *store) {
    for (int i = 0; i < t->projects.count; i++) {
        if (strcmp(t->projects.items[i].name, name) == 0) {
            return i;
        }
    }
    trace_follow_project_t project = {
        .name = trace_follow_copy(name), .store = store, .owned = !store};
    if (!store) {
        project.store = cbm_mcp_open_project_store(t->srv, name);
        cbm_coverage_meta_t meta = {0};
        if (!project.store) {
            project.stop = "not_indexed";
        } else if (cbm_store_coverage_meta_get(project.store, name, &meta) != CBM_STORE_OK ||
                   meta.coverage_version < cbm_pipeline_index_version()) {
            project.stop = "old_index";
        }
        cbm_store_coverage_meta_clear(&meta);
    }
    struct sqlite3 *db = project.stop ? NULL : cbm_store_get_db(project.store);
    for (int k = 0; k < TRACE_FOLLOW_SQL_COUNT && !project.stop; k++) {
        if (!db || sqlite3_prepare_v2(db, trace_follow_sql[t->inbound][k], CBM_NOT_FOUND,
                                      &project.sql[k], NULL) != SQLITE_OK) {
            project.stop = "unreadable_index";
            t->failed = true;
        }
    }
    int before = t->projects.count;
    if (project.name) {
        cbm_da_push(&t->projects, project);
    }
    if (t->projects.count == before) {
        trace_follow_project_free(&project);
        t->failed = true;
        return CBM_NOT_FOUND;
    }
    return before;
}

/* Visit a node: a new one becomes a row. Returns its row, or CBM_NOT_FOUND when
 * there is none (a peek, the ceiling, out of memory). */
static int trace_follow_visit(trace_follow_t *t, int project, int64_t id, int from,
                              const char *name, const char *qn, const char *file, const char *via,
                              const char *route) {
    char key[TRACE_FOLLOW_KEY];
    snprintf(key, sizeof(key), "%d:%lld", project, (long long)id);
    intptr_t seen = (intptr_t)cbm_ht_get(t->seen, key);
    if (seen) {
        return (int)seen - 1;
    }
    if (t->peek) {
        t->more = true;
        return CBM_NOT_FOUND;
    }
    if (t->rows.count - t->roots >= t->max_rows) {
        t->capped = true;
        return CBM_NOT_FOUND;
    }
    const trace_follow_row_t *parent = from >= 0 ? &t->rows.items[from] : NULL;
    trace_follow_row_t row = {
        .project = project,
        .id = id,
        .from = from,
        .hop = parent ? parent->hop + 1 : 0,
        .hops_in = parent && parent->project == project ? parent->hops_in + 1 : 0,
        .name = trace_follow_copy(name),
        .qn = trace_follow_copy(qn),
        .file = trace_follow_copy(file),
        .via = trace_follow_copy(via),
        .route = route ? trace_follow_copy(route) : NULL,
        .link = route != NULL,
    };
    char *owned_key = trace_follow_copy(key);
    int index = t->rows.count;
    bool copied = row.name && row.qn && row.file && row.via && owned_key;
    if (copied) {
        cbm_da_push(&t->rows, row);
    }
    if (t->rows.count == index) {
        trace_follow_row_free(&row);
        cbm_free(CBM_MEM_CLASS_OTHER, owned_key);
        t->failed = true;
        return CBM_NOT_FOUND;
    }
    (void)cbm_ht_set(t->seen, owned_key, (void *)(intptr_t)(index + 1));
    cbm_da_push(&t->queue, index);
    return index;
}

static const char *trace_follow_text(sqlite3_stmt *s, int column) {
    const char *text = (const char *)sqlite3_column_text(s, column);
    return text ? text : "";
}

/* The next functions of row `at` in its own project, by TRACE_FOLLOW_CALLS or
 * TRACE_FOLLOW_OVERRIDES. */
static void trace_follow_local(trace_follow_t *t, int at, trace_follow_sql_t which) {
    const trace_follow_row_t self = t->rows.items[at]; /* the array may move */
    sqlite3_stmt *s = t->projects.items[self.project].sql[which];
    sqlite3_reset(s);
    sqlite3_bind_int64(s, 1, self.id);
    int rc;
    while ((rc = sqlite3_step(s)) == SQLITE_ROW) {
        const char *file = trace_follow_text(s, 3);
        const char *type = trace_follow_text(s, 5);
        const cbm_node_t node = {.file_path = file, .properties_json = trace_follow_text(s, 4)};
        /* "<python-builtins>": a name the language gives, no code of a project */
        if (file[0] == '<' || (!t->include_tests && cbm_mcp_node_is_test(&node))) {
            continue;
        }
        bool call = which == TRACE_FOLLOW_CALLS && strcmp(type, "CALLS") == 0;
        bool dispatches = call && cbm_mcp_call_dispatches((const char *)sqlite3_column_text(s, 7));
        if (self.contract && call && !dispatches) {
            continue; /* it runs the declared method itself */
        }
        int before = t->rows.count;
        int row =
            trace_follow_visit(t, self.project, sqlite3_column_int64(s, 0), at,
                               trace_follow_text(s, 1), trace_follow_text(s, 2), file, type, NULL);
        if (row < 0 || t->peek) {
            continue;
        }
        trace_follow_row_t *next = &t->rows.items[row];
        next->link = next->link || sqlite3_column_int(s, 6) != 0;
        if (which == TRACE_FOLLOW_OVERRIDES || t->inbound || dispatches) {
            if (!next->overrides && next->expanded) {
                cbm_da_push(&t->queue, row); /* a first call that dispatches */
            }
            next->overrides = true;
        }
        if (row == before) {
            next->contract = t->inbound && which == TRACE_FOLLOW_OVERRIDES;
        }
    }
    t->failed = t->failed || rc != SQLITE_DONE;
}

static void trace_follow_stop(trace_follow_t *t, int from, const char *project,
                              const char *function, const char *reason) {
    for (int i = 0; i < t->stops.count; i++) {
        const trace_follow_stop_t *one = &t->stops.items[i];
        if (one->from == from && one->reason == reason && strcmp(one->project, project) == 0 &&
            strcmp(one->function, function) == 0) {
            return;
        }
    }
    trace_follow_stop_t stop = {.from = from,
                                .project = trace_follow_copy(project),
                                .function = trace_follow_copy(function),
                                .reason = reason};
    int before = t->stops.count;
    if (stop.project && stop.function) {
        cbm_da_push(&t->stops, stop);
    }
    if (t->stops.count == before) {
        cbm_free(CBM_MEM_CLASS_OTHER, stop.project);
        cbm_free(CBM_MEM_CLASS_OTHER, stop.function);
        t->failed = true;
    }
}

/* One far end of a CROSS_* edge of row `at`. */
typedef struct {
    int at;
    const char *project;
    const char *function;
    const char *file;
    const char *type;
    const char *route;
    bool both; /* row `at` serves the route and calls it: the edge has both sides' ends */
} trace_follow_end_t;

/* Enter the far end's project at its function. False when the end stands on the
 * side of the route the path came from. */
static bool trace_follow_enter(trace_follow_t *t, const trace_follow_end_t *end) {
    int project = trace_follow_project(t, end->project, NULL);
    if (project < 0) {
        return true;
    }
    if (t->projects.items[project].stop) {
        trace_follow_stop(t, end->at, end->project, end->function, t->projects.items[project].stop);
        return true;
    }
    const trace_follow_row_t self = t->rows.items[end->at];
    sqlite3_stmt *s = t->projects.items[project].sql[TRACE_FOLLOW_RESOLVE];
    const char *const values[] = {end->function, end->file, t->projects.items[self.project].name,
                                  self.name,     self.file, end->type};
    /* Which candidates count: those the link itself names; without its edge back
     * those that serve something, as the far end of a call does; else all. */
    enum { ANY, SERVES, LINKED };
    int best = ANY;
    int found = 0;
    int behind = 0;
    for (int pass = 0; pass < 2; pass++) {
        sqlite3_reset(s);
        for (int i = 0; i < (int)(sizeof(values) / sizeof(values[0])); i++) {
            sqlite3_bind_text(s, i + 1, values[i], CBM_NOT_FOUND, SQLITE_TRANSIENT);
        }
        int rc;
        while ((rc = sqlite3_step(s)) == SQLITE_ROW) {
            bool serves = sqlite3_column_int(s, 5) != 0;
            bool sends = sqlite3_column_int(s, 6) != 0;
            int rank = sqlite3_column_int(s, 4) != 0                  ? LINKED
                       : !t->inbound && sqlite3_column_int(s, 7) != 0 ? SERVES
                                                                      : ANY;
            if (pass == 0) {
                best = rank > best ? rank : best;
                found++;
                continue;
            }
            if (rank < best) {
                continue;
            }
            if (end->both && (rank < LINKED || serves == sends)) {
                trace_follow_stop(t, end->at, end->project, end->function, "direction_unknown");
                continue;
            }
            if (end->both && serves == t->inbound) {
                behind++;
                continue;
            }
            int row = trace_follow_visit(t, project, sqlite3_column_int64(s, 0), end->at,
                                         trace_follow_text(s, 1), trace_follow_text(s, 2),
                                         trace_follow_text(s, 3), end->type, end->route);
            if (row >= 0 && t->inbound) {
                t->rows.items[row].overrides = true;
            }
        }
        t->failed = t->failed || rc != SQLITE_DONE;
    }
    if (found == 0) {
        trace_follow_stop(t, end->at, end->project, end->function, "function_not_found");
    }
    return behind == 0;
}

static bool trace_follow_is_proto(const char *file) {
    size_t len = strlen(file);
    return len > strlen(".proto") && strcmp(file + len - strlen(".proto"), ".proto") == 0;
}

/* The far ends of row `at`: outbound where it calls a route, inbound where it
 * serves one. */
static void trace_follow_far(trace_follow_t *t, int at) {
    const trace_follow_row_t self = t->rows.items[at];
    sqlite3_stmt *s = t->projects.items[self.project].sql[TRACE_FOLLOW_FAR];
    sqlite3_reset(s);
    sqlite3_bind_int64(s, 1, self.id);
    int64_t edge = 0;
    bool code = false; /* the edge has a far end in code */
    int rc;
    while ((rc = sqlite3_step(s)) == SQLITE_ROW) {
        bool serves = sqlite3_column_int(s, 5) != 0;
        bool sends = sqlite3_column_int(s, 6) != 0;
        const char *file = trace_follow_text(s, 2);
        if ((t->inbound ? !serves : serves && !sends) ||
            (!t->include_tests && cbm_is_test_path(file))) {
            continue;
        }
        if (sqlite3_column_int64(s, 7) != edge) {
            edge = sqlite3_column_int64(s, 7);
            code = false;
        }
        /* The code that serves a call comes before the .proto that declares it
         * (cr_target_cmp). The declaration leads nowhere: alone it says that no
         * linked project has the server. */
        bool proto = trace_follow_is_proto(file);
        if (proto && code) {
            continue;
        }
        if (t->peek) {
            t->more = true;
            break;
        }
        const trace_follow_end_t end = {.at = at,
                                        .project = trace_follow_text(s, 0),
                                        .function = trace_follow_text(s, 1),
                                        .file = file,
                                        .type = trace_follow_text(s, 3),
                                        .route = trace_follow_text(s, 4),
                                        .both = serves && sends};
        if (proto) {
            trace_follow_stop(t, at, end.project, end.function, "declared_only");
        } else if (trace_follow_enter(t, &end)) {
            code = true;
        }
    }
    t->failed = t->failed || (rc != SQLITE_DONE && !t->more);
    sqlite3_reset(s);
}

static int trace_follow_rank_cmp(const void *pa, const void *pb) {
    const trace_follow_rank_t *a = pa;
    const trace_follow_rank_t *b = pb;
    return a->hops_in != b->hops_in ? a->hops_in - b->hops_in : a->row - b->row;
}

/* What to show first: the way to every other service, then in each service what
 * is nearest to where the path entered it. Either way a row comes after the one
 * it was reached from, so any first part of the order is a path. */
static void trace_follow_rank(trace_follow_t *t) {
    for (int i = 0; i < t->stops.count; i++) {
        t->rows.items[t->stops.items[i].from].link = true;
    }
    for (int i = 0; i < t->rows.count; i++) {
        if (t->rows.items[i].link) {
            for (int at = t->rows.items[i].from; at >= 0 && !t->rows.items[at].link;
                 at = t->rows.items[at].from) {
                t->rows.items[at].link = true;
            }
        }
    }
    for (int i = t->roots; i < t->rows.count; i++) {
        const trace_follow_row_t *row = &t->rows.items[i];
        const trace_follow_rank_t rank = {.row = i, .hops_in = row->link ? 0 : row->hops_in + 1};
        cbm_da_push(&t->order, rank);
    }
    t->failed = t->failed || t->order.count < t->rows.count - t->roots;
    if (t->order.count > 1) {
        qsort(t->order.items, (size_t)t->order.count, sizeof(t->order.items[0]),
              trace_follow_rank_cmp);
    }
}

/* Breadth first, so `hop` is the shortest way to a row. */
static void trace_follow_walk(trace_follow_t *t, cbm_store_t *store, const cbm_node_t *roots,
                              int root_count) {
    t->seen = cbm_ht_create(0);
    int home = t->seen ? trace_follow_project(t, roots[0].project, store) : CBM_NOT_FOUND;
    if (home < 0 || t->projects.items[home].stop) {
        t->failed = true;
        return;
    }
    for (int i = 0; i < root_count; i++) {
        t->roots = i; /* a root is no row of the answer: the ceiling does not count it */
        int row = trace_follow_visit(t, home, roots[i].id, CBM_NOT_FOUND, roots[i].name,
                                     roots[i].qualified_name, roots[i].file_path, "", NULL);
        if (row >= 0) {
            t->rows.items[row].overrides = true;
        }
    }
    t->roots = t->rows.count;
    for (int head = 0; head < t->queue.count; head++) {
        if (cbm_mcp_request_cancelled(t->srv)) {
            t->capped = true;
            break;
        }
        int at = t->queue.items[head];
        t->peek = t->rows.items[at].hop >= t->depth;
        t->more = false;
        if (!t->rows.items[at].expanded) {
            t->rows.items[at].expanded = true;
            trace_follow_local(t, at, TRACE_FOLLOW_CALLS);
            trace_follow_far(t, at);
        }
        if (t->rows.items[at].overrides) {
            trace_follow_local(t, at, TRACE_FOLLOW_OVERRIDES);
        }
        t->beyond += t->more ? 1 : 0;
    }
    trace_follow_rank(t);
}

/* What one rendering shows. */
typedef struct {
    int rows;    /* the first ones of the order, in each direction */
    bool stops;  /* list the stops of these rows, not only the number of all */
    bool named;  /* the function, direction and mode, and the hint */
    bool budget; /* the output budget cut it */
} trace_follow_view_t;

/* Number the shown rows as they are printed: project by project. */
static int trace_follow_number(trace_follow_t *t, int rows) {
    int shown = t->order.count < rows ? t->order.count : rows;
    for (int i = 0; i < t->rows.count; i++) {
        t->rows.items[i].number = 0;
    }
    for (int i = 0; i < shown; i++) {
        t->rows.items[t->order.items[i].row].number = CBM_NOT_FOUND;
    }
    int number = 0;
    for (int p = 0; p < t->projects.count; p++) {
        for (int i = t->roots; i < t->rows.count; i++) {
            trace_follow_row_t *row = &t->rows.items[i];
            if (row->project == p && row->number == CBM_NOT_FOUND) {
                row->number = ++number;
            }
        }
    }
    return shown;
}

/* The qualified name without its project, which the group names: ".a.b" stands
 * for "<project>.a.b". */
static const char *trace_follow_short_qn(const char *qn, const char *project) {
    size_t len = strlen(project);
    return strncmp(qn, project, len) == 0 && qn[len] == '.' ? qn + len : qn;
}

static const char *const trace_follow_lists[2] = {"callees_path", "callers_path"};

/* The stops of the rows in the answer; the others are only counted. */
static bool trace_follow_stop_shown(const trace_follow_t *t, const trace_follow_view_t *view,
                                    const trace_follow_stop_t *stop) {
    return view->stops && (stop->from < t->roots || t->rows.items[stop->from].number > 0);
}

static int trace_follow_stops_shown(const trace_follow_t *t, const trace_follow_view_t *view) {
    int shown = 0;
    for (int i = 0; i < t->stops.count; i++) {
        shown += trace_follow_stop_shown(t, view, &t->stops.items[i]) ? 1 : 0;
    }
    return shown;
}

static bool trace_follow_project_shown(const trace_follow_t *t, int project) {
    for (int i = t->roots; i < t->rows.count; i++) {
        if (t->rows.items[i].project == project && t->rows.items[i].number > 0) {
            return true;
        }
    }
    return false;
}

static void trace_follow_tree(cbm_sb_t *sb, trace_follow_t *t, const trace_follow_view_t *view) {
    const char *list = trace_follow_lists[t->inbound];
    char line[CBM_SZ_256];
    int shown = trace_follow_number(t, view->rows);
    snprintf(line, sizeof(line), "%s_total", list);
    cbm_tree_scalar_int(sb, line, t->order.count);
    if (shown > 0) {
        snprintf(line, sizeof(line),
                 "%s: %d  (rows under their project: row hop from via name [route]; from = the row "
                 "it was reached from, 0 = the traced function; .name = project + .name)\n",
                 list, shown);
        cbm_sb_append(sb, line);
    }
    for (int p = 0; p < t->projects.count && shown > 0; p++) {
        if (!trace_follow_project_shown(t, p)) {
            continue;
        }
        cbm_sb_append(sb, t->projects.items[p].name);
        cbm_sb_append(sb, "\n");
        for (int i = t->roots; i < t->rows.count; i++) {
            const trace_follow_row_t *row = &t->rows.items[i];
            if (row->project != p || row->number <= 0) {
                continue;
            }
            cbm_tree_row_begin(sb);
            cbm_tree_cell_int(sb, row->number, true);
            cbm_tree_cell_int(sb, row->hop, false);
            cbm_tree_cell_int(sb, t->rows.items[row->from].number, false);
            cbm_tree_cell_str(sb, row->via, false);
            cbm_tree_cell_str(sb, trace_follow_short_qn(row->qn, t->projects.items[p].name), false);
            if (row->route) {
                cbm_tree_cell_str(sb, row->route, false);
            }
            cbm_tree_row_end(sb);
        }
    }
    int stops = trace_follow_stops_shown(t, view);
    if (stops > 0) {
        static const char *const cols[] = {"from", "project", "function", "reason"};
        snprintf(line, sizeof(line), "%s_stops", list);
        cbm_tree_table_header(sb, line, stops, cols, (int)(sizeof(cols) / sizeof(cols[0])));
        for (int i = 0; i < t->stops.count; i++) {
            const trace_follow_stop_t *stop = &t->stops.items[i];
            if (!trace_follow_stop_shown(t, view, stop)) {
                continue;
            }
            cbm_tree_row_begin(sb);
            cbm_tree_cell_int(sb, t->rows.items[stop->from].number, true);
            cbm_tree_cell_str(sb, stop->project, false);
            cbm_tree_cell_str(sb, stop->function, false);
            cbm_tree_cell_str(sb, stop->reason, false);
            cbm_tree_row_end(sb);
        }
    }
    if (stops < t->stops.count) {
        snprintf(line, sizeof(line), "%s_stops_total", list);
        cbm_tree_scalar_int(sb, line, t->stops.count);
    }
    if (t->beyond > 0) {
        snprintf(line, sizeof(line), "%s_rows_past_depth", list);
        cbm_tree_scalar_int(sb, line, t->beyond);
    }
    if (t->failed) {
        snprintf(line, sizeof(line), "%s_incomplete", list);
        cbm_tree_scalar_bool(sb, line, true);
    }
}

static void trace_follow_json(yyjson_mut_doc *doc, yyjson_mut_val *root, trace_follow_t *t,
                              const trace_follow_view_t *view) {
    static const char *const totals[2] = {"callees_path_total", "callers_path_total"};
    static const char *const stops[2] = {"callees_path_stops", "callers_path_stops"};
    static const char *const stop_totals[2] = {"callees_path_stops_total",
                                               "callers_path_stops_total"};
    static const char *const beyond[2] = {"callees_path_rows_past_depth",
                                          "callers_path_rows_past_depth"};
    static const char *const incomplete[2] = {"callees_path_incomplete", "callers_path_incomplete"};
    static const char *const cols[] = {"row", "hop", "from", "via", "name", "route"};
    int shown = trace_follow_number(t, view->rows);
    yyjson_mut_obj_add_int(doc, root, totals[t->inbound], t->order.count);
    if (shown > 0) {
        yyjson_mut_val *path = yyjson_mut_obj(doc);
        yyjson_mut_obj_add_str(doc, path, "rule",
                               "from = the row it was reached from, 0 = the traced function; "
                               ".name = project + .name");
        yyjson_mut_obj_add_val(
            doc, path, "cols",
            yyjson_mut_arr_with_str(doc, (const char **)cols, sizeof(cols) / sizeof(cols[0])));
        yyjson_mut_val *groups = yyjson_mut_arr(doc);
        for (int p = 0; p < t->projects.count; p++) {
            if (!trace_follow_project_shown(t, p)) {
                continue;
            }
            const char *project = t->projects.items[p].name;
            yyjson_mut_val *rows = yyjson_mut_arr(doc);
            for (int i = t->roots; i < t->rows.count; i++) {
                const trace_follow_row_t *row = &t->rows.items[i];
                if (row->project != p || row->number <= 0) {
                    continue;
                }
                yyjson_mut_val *cells = yyjson_mut_arr(doc);
                yyjson_mut_arr_add_int(doc, cells, row->number);
                yyjson_mut_arr_add_int(doc, cells, row->hop);
                yyjson_mut_arr_add_int(doc, cells, t->rows.items[row->from].number);
                yyjson_mut_arr_add_str(doc, cells, row->via);
                yyjson_mut_arr_add_str(doc, cells, trace_follow_short_qn(row->qn, project));
                if (row->route) {
                    yyjson_mut_arr_add_str(doc, cells, row->route);
                } else {
                    yyjson_mut_arr_add_null(doc, cells);
                }
                yyjson_mut_arr_add_val(rows, cells);
            }
            yyjson_mut_val *group = yyjson_mut_obj(doc);
            yyjson_mut_obj_add_str(doc, group, "project", project);
            yyjson_mut_obj_add_val(doc, group, "rows", rows);
            yyjson_mut_arr_add_val(groups, group);
        }
        yyjson_mut_obj_add_val(doc, path, "projects", groups);
        yyjson_mut_obj_add_val(doc, root, trace_follow_lists[t->inbound], path);
    }
    int listed = trace_follow_stops_shown(t, view);
    if (listed > 0) {
        yyjson_mut_val *list = yyjson_mut_arr(doc);
        for (int i = 0; i < t->stops.count; i++) {
            const trace_follow_stop_t *stop = &t->stops.items[i];
            if (!trace_follow_stop_shown(t, view, stop)) {
                continue;
            }
            yyjson_mut_val *one = yyjson_mut_obj(doc);
            yyjson_mut_obj_add_int(doc, one, "from", t->rows.items[stop->from].number);
            yyjson_mut_obj_add_str(doc, one, "project", stop->project);
            yyjson_mut_obj_add_str(doc, one, "function", stop->function);
            yyjson_mut_obj_add_str(doc, one, "reason", stop->reason);
            yyjson_mut_arr_add_val(list, one);
        }
        yyjson_mut_obj_add_val(doc, root, stops[t->inbound], list);
    }
    if (listed < t->stops.count) {
        yyjson_mut_obj_add_int(doc, root, stop_totals[t->inbound], t->stops.count);
    }
    if (t->beyond > 0) {
        yyjson_mut_obj_add_int(doc, root, beyond[t->inbound], t->beyond);
    }
    if (t->failed) {
        yyjson_mut_obj_add_bool(doc, root, incomplete[t->inbound], true);
    }
}

/* Write the answer into `sb`: `paths` has one walk for each direction. */
static void trace_follow_render(trace_follow_t *paths, int count,
                                const cbm_trace_follow_request_t *request,
                                const trace_follow_view_t *view, cbm_sb_t *sb) {
    bool capped = false;
    bool rows_left = false;
    bool stops = false;
    bool beyond = false;
    for (int i = 0; i < count; i++) {
        capped = capped || paths[i].capped;
        rows_left = rows_left || paths[i].order.count > view->rows;
        stops = stops || paths[i].stops.count > 0;
        beyond = beyond || paths[i].beyond > 0;
    }
    const char *reason = view->budget ? "output_budget"
                         : rows_left  ? "page_limit"
                         : capped     ? "engine_limit"
                                      : NULL;
    const char *hint = view->budget ? "raise max_output_tokens to see the whole path"
                       : rows_left  ? "raise limit to see the whole path"
                       : stops      ? "not_indexed, old_index: index that project "
                                      "(index_repository); declared_only: index the one that "
                                      "serves it; function_not_found: link the projects again "
                                      "(mode=cross-repo-intelligence)"
                       : beyond ? "the path goes on: raise depth, or trace on from its last rows"
                                : NULL;
    if (!request->json) {
        if (view->named) {
            cbm_tree_scalar_str(sb, "function", request->function);
            cbm_tree_scalar_str(sb, "direction", request->direction);
            cbm_tree_scalar_str(sb, "mode", "cross_service");
        }
        cbm_tree_scalar_bool(sb, "follow_projects", true);
        for (int i = 0; i < count; i++) {
            trace_follow_tree(sb, &paths[i], view);
        }
        if (reason) {
            cbm_tree_scalar_bool(sb, "truncated", true);
            cbm_tree_scalar_str(sb, "truncation_reason", reason);
        }
        if (hint && view->named) {
            cbm_tree_scalar_str(sb, "hint", hint);
        }
        return;
    }
    yyjson_mut_doc *doc = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *root = yyjson_mut_obj(doc);
    yyjson_mut_doc_set_root(doc, root);
    if (view->named) {
        yyjson_mut_obj_add_str(doc, root, "function", request->function);
        yyjson_mut_obj_add_str(doc, root, "direction", request->direction);
        yyjson_mut_obj_add_str(doc, root, "mode", "cross_service");
    }
    yyjson_mut_obj_add_bool(doc, root, "follow_projects", true);
    for (int i = 0; i < count; i++) {
        trace_follow_json(doc, root, &paths[i], view);
    }
    if (reason) {
        yyjson_mut_obj_add_bool(doc, root, "truncated", true);
        yyjson_mut_obj_add_str(doc, root, "truncation_reason", reason);
    }
    if (hint && view->named) {
        yyjson_mut_obj_add_str(doc, root, "hint", hint);
    }
    char *json = cbm_mcp_payload_to_str(doc);
    yyjson_mut_doc_free(doc);
    cbm_sb_append(sb, json);
    sb->oom = sb->oom || !json;
    safe_free(json); /* yyjson's writer block, not a core block */
}

/* The answer with as many rows as the budget holds. Below the first row the
 * lists give way to their totals, then the lines that repeat the request; no
 * name is cut. */
static void trace_follow_fit(trace_follow_t *paths, int count,
                             const cbm_trace_follow_request_t *request, cbm_sb_t *sb) {
    trace_follow_view_t view = {.rows = request->limit, .stops = true, .named = true};
    trace_follow_render(paths, count, request, &view, sb);
    if (sb->oom || sb->len <= request->budget) {
        return;
    }
    int longest = 0;
    for (int i = 0; i < count; i++) {
        longest = paths[i].order.count > longest ? paths[i].order.count : longest;
    }
    int low = 0;                                                    /* fits, if any row does */
    int high = longest < request->limit ? longest : request->limit; /* does not fit */
    view.budget = true;
    while (high - low > 1) {
        view.rows = low + (high - low) / 2;
        cbm_sb_free(sb);
        trace_follow_render(paths, count, request, &view, sb);
        if (sb->len <= request->budget) {
            low = view.rows;
        } else {
            high = view.rows;
        }
    }
    view.rows = low;
    view.stops = low > 0;
    cbm_sb_free(sb);
    trace_follow_render(paths, count, request, &view, sb);
    if (low == 0 && sb->len > request->budget) {
        view.named = false;
        cbm_sb_free(sb);
        trace_follow_render(paths, count, request, &view, sb);
    }
}

const char *cbm_trace_follow_refuses(const char *args, const char *mode) {
    static const char *const flags[] = {"risk_labels", "include_evidence", "include_unresolved"};
    static const char *const words[] = {"cursor", "parameter_name"};
    if (mode && mode[0] && strcmp(mode, "cross_service") != 0) {
        return "follow_projects follows calls between services: use it with mode=cross_service";
    }
    bool other = false;
    for (size_t i = 0; i < sizeof(flags) / sizeof(flags[0]); i++) {
        other = other || cbm_mcp_get_bool_arg(args, flags[i]);
    }
    yyjson_doc *doc = yyjson_read(args, strlen(args), 0);
    yyjson_val *root = yyjson_doc_get_root(doc);
    for (size_t i = 0; i < sizeof(words) / sizeof(words[0]); i++) {
        other = other || yyjson_get_len(yyjson_obj_get(root, words[i])) > 0;
    }
    other = other || yyjson_arr_size(yyjson_obj_get(root, "edge_types")) > 0;
    yyjson_doc_free(doc);
    return other ? "follow_projects does not take cursor, edge_types, parameter_name, risk_labels, "
                   "include_evidence or include_unresolved: raise limit for more rows, or leave "
                   "follow_projects out"
                 : NULL;
}

char *cbm_trace_follow_answer(cbm_mcp_server_t *srv, cbm_store_t *store, const cbm_node_t *roots,
                              int root_count, const cbm_trace_follow_request_t *request) {
    static const char *const sides[2] = {"outbound", "inbound"};
    trace_follow_t paths[2] = {{0}, {0}};
    int count = 0;
    for (int i = 0; i < 2; i++) {
        if (strcmp(request->direction, sides[1 - i]) == 0) {
            continue;
        }
        trace_follow_t *path = &paths[count++];
        path->srv = srv;
        path->inbound = i == 1;
        path->include_tests = request->include_tests;
        path->depth = request->depth;
        path->max_rows = request->max_rows;
        trace_follow_walk(path, store, roots, root_count);
    }
    cbm_sb_t sb;
    cbm_sb_init(&sb);
    trace_follow_fit(paths, count, request, &sb);
    for (int i = 0; i < count; i++) {
        trace_follow_free(&paths[i]);
    }
    char *result =
        cbm_mcp_text_result(sb.oom ? "trace_path failed: out of memory" : sb.buf, sb.oom);
    cbm_sb_free(&sb);
    return result;
}
