/*
 * search_projects.c -- search_graph over every indexed project (project: "*").
 *
 * Each project has its own database, and bm25() scores of two databases do not
 * compare: every one is relative to the words of its own project. Nor does the
 * place of a row within its project, as nearly every project has some row with
 * one of the words. Rows come in this order instead:
 *   1. a symbol whose name is the query;
 *   2. a symbol with every word of the query, two or more, in its name;
 *   3. all others.
 * Within 2 and 3 they go by words * (1 + project):
 *   - words: which of the query's words a row has, a rare word counting for
 *     more and a word found in a text alone for less, as in one project;
 *   - project: how much the project as a whole is about them, from 0 for the
 *     least to 1 for the most (the collection score of CORI, formulas 1 and 2 of
 *     Si and Callan, "A semisupervised learning method to merge search engine
 *     results", TOIS 2003: how many of its symbols have a word, and how few
 *     projects have that word at all).
 * Generated code and .proto files gain nothing from their project, which puts
 * them behind other rows with the same words. Equal rows keep the places they
 * have in their project.
 *
 * A project gives at most SP_PROJECT_ROWS rows whatever the page, so the order
 * does not depend on `offset`. Each thread has one database open at a time.
 */
#include "foundation/compat_fs.h"
#include "foundation/compat_thread.h"
#include "foundation/constants.h"
#include "foundation/mem_core.h"
#include "foundation/platform.h"
#include "foundation/str_util.h"
#include "mcp/compact_out.h"
#include "mcp/mcp_internal.h"
#include "pipeline/pipeline.h"
#include "store/store.h"

#include <sqlite3.h>

#include <math.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

enum {
    SP_PROJECT_ROWS = 50,
    SP_THREADS = 4,
    SP_WORDS = 32, /* bits of a row's word mask; later words only match */
    SP_BUSY_TIMEOUT_MS = 500,
    SP_CANCEL_STEPS = 1000, /* of SQLite between two looks at `cancel` */
    SP_SKIPPED_SHOWN = 20,
    SP_COLS = 5,
};

typedef struct {
    char *file; /* of the database, in the cache folder */
    char *name;
    const char *skipped; /* why it was not searched */
    bool searched;
    cbm_mcp_bm25_row_t *rows;
    int row_count;
    int total;
    bool saturated;
    uint32_t words[SP_PROJECT_ROWS]; /* of each row: bit i for word i */
    uint32_t named[SP_PROJECT_ROWS]; /* ... found outside its text */
    uint32_t whole[SP_PROJECT_ROWS]; /* not 0: its name has every word */
    int symbols;
    int with_word[SP_WORDS]; /* symbols that have word i */
    double fit;
} sp_project_t;

typedef struct {
    cbm_store_cancel_fn cancel;
    void *cancel_context;
    atomic_bool cancelled;
    const char *dir;
    bool unreadable; /* dir */
    const cbm_mcp_bm25_t *query;
    char words[SP_WORDS][CBM_SZ_256];
    int word_count;
    bool more_words; /* than those */
    sp_project_t *projects;
    int count;
    atomic_int next;
} sp_search_t;

typedef struct {
    const sp_project_t *project;
    const cbm_mcp_bm25_row_t *row;
    int place;
    int tier; /* see above, the highest first */
    bool generated;
    double score;
} sp_hit_t;

/* The client gave the request up. Once seen it holds: an interrupted store has
 * no answer. Also SQLite's progress handler, which ends a statement on it. */
static int sp_cancelled(void *search) {
    sp_search_t *s = search;
    if (!atomic_load(&s->cancelled) && s->cancel(s->cancel_context)) {
        atomic_store(&s->cancelled, true);
    }
    return atomic_load(&s->cancelled);
}

/* ── One project ─────────────────────────────────────────────────── */

/* Why the last statement on `db` failed; NULL when it did not. */
static const char *sp_failure(sqlite3 *db) {
    switch (sqlite3_errcode(db) & 0xFF) {
    case SQLITE_OK:
    case SQLITE_ROW:
    case SQLITE_DONE:
        return NULL;
    case SQLITE_BUSY:
    case SQLITE_LOCKED:
        return "busy";
    case SQLITE_ERROR: /* a table or a column this version does not find */
        return "old_index";
    default:
        return "damaged";
    }
}

/* The project the database is for; its "::missed" shadow is not one. */
static char *sp_project_name(cbm_store_t *store) {
    cbm_project_t *rows = NULL;
    int count = 0;
    char *name = NULL;
    if (cbm_store_list_projects(store, &rows, &count) == CBM_STORE_OK) {
        for (int i = 0; i < count && !name; i++) {
            if (rows[i].name && rows[i].name[0] && !strstr(rows[i].name, "::")) {
                name = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, rows[i].name);
            }
        }
    }
    cbm_store_free_projects(rows, count);
    return name;
}

/* Set `bit` of the rows that fit `match`; *count gets all symbols that do. */
static bool sp_mark_rows(sqlite3 *db, const sp_project_t *p, const char *match, uint32_t bit,
                         uint32_t *marks, int *count) {
    sqlite3_stmt *st = NULL;
    if (sqlite3_prepare_v2(db, "SELECT rowid FROM nodes_fts WHERE nodes_fts MATCH ?1", -1, &st,
                           NULL) != SQLITE_OK) {
        return false;
    }
    sqlite3_bind_text(st, 1, match, -1, SQLITE_STATIC);
    while (sqlite3_step(st) == SQLITE_ROW) {
        int64_t id = sqlite3_column_int64(st, 0);
        ++*count;
        for (int i = 0; i < p->row_count; i++) {
            if (p->rows[i].id == id) {
                marks[i] |= bit;
            }
        }
    }
    return sqlite3_finalize(st) == SQLITE_OK;
}

/* Mark the rows by the words they have. */
static bool sp_mark_words(sqlite3 *db, const sp_search_t *s, sp_project_t *p) {
    char match[CBM_SZ_2K]; /* the words together are shorter than their MATCH expression */
    bool every = s->word_count > 1 && !s->more_words;
    int ignored = 0;
    for (int w = 0; w < s->word_count; w++) {
        uint32_t bit = UINT32_C(1) << w;
        if (!sp_mark_rows(db, p, s->words[w], bit, p->words, &p->with_word[w])) {
            return false;
        }
        if (p->with_word[w] == 0) {
            every = false;
            continue;
        }
        snprintf(match, sizeof(match), "{name qualified_name label file_path} : %s", s->words[w]);
        if (!sp_mark_rows(db, p, match, bit, p->named, &ignored)) {
            return false;
        }
    }
    if (!every) {
        return true;
    }
    size_t at = (size_t)snprintf(match, sizeof(match), "name : (%s", s->words[0]);
    for (int w = 1; w < s->word_count && at < sizeof(match); w++) {
        at += (size_t)snprintf(match + at, sizeof(match) - at, " AND %s", s->words[w]);
    }
    if (at + 1 < sizeof(match)) {
        snprintf(match + at, sizeof(match) - at, ")");
    }
    return sp_mark_rows(db, p, match, 1, p->whole, &ignored);
}

static bool sp_count_symbols(sqlite3 *db, sp_project_t *p) {
    sqlite3_stmt *st = NULL;
    if (sqlite3_prepare_v2(db, "SELECT count(*) FROM nodes_fts_docsize", -1, &st, NULL) !=
        SQLITE_OK) {
        return false;
    }
    if (sqlite3_step(st) == SQLITE_ROW) {
        p->symbols = sqlite3_column_int(st, 0);
    }
    return sqlite3_finalize(st) == SQLITE_OK;
}

static void sp_search_store(sp_search_t *s, sp_project_t *p, cbm_store_t *store) {
    sqlite3 *db = cbm_store_get_db(store);
    (void)sqlite3_busy_timeout(db, SP_BUSY_TIMEOUT_MS);
    sqlite3_progress_handler(db, SP_CANCEL_STEPS, sp_cancelled, s);
    p->name = sp_project_name(store);
    if (!p->name) {
        /* An empty file, or one without a project, is no index of anything. */
        const char *failure = sp_failure(db);
        p->skipped = failure && strcmp(failure, "old_index") != 0 ? failure : NULL;
        return;
    }
    (void)cbm_store_read_batch_begin(store);
    bool ok = sp_count_symbols(db, p);
    if (ok) {
        cbm_mcp_bm25_t query = *s->query;
        query.project = p->name;
        p->row_count =
            cbm_mcp_bm25_rank(db, &query, SP_PROJECT_ROWS, 0, &p->rows, &p->total, &p->saturated);
        ok = p->row_count >= 0 && p->rows && !sp_failure(db);
    }
    ok = ok && sp_mark_words(db, s, p);
    p->searched = ok;
    if (!ok && !sp_cancelled(s)) {
        const char *failure = sp_failure(db);
        p->skipped = failure ? failure : "damaged";
    }
}

static void sp_search_project(sp_search_t *s, sp_project_t *p) {
    char path[CBM_SZ_2K];
    snprintf(path, sizeof(path), "%s/%s", s->dir, p->file);
    cbm_store_t *store = cbm_store_open_path_query(path);
    if (store) {
        sp_search_store(s, p, store);
        cbm_store_close(store);
    } else if (cbm_file_exists(path)) {
        /* A damaged file opens all the same (#3464): this one is locked. */
        p->skipped = "busy";
    }
}

static void *sp_worker(void *arg) {
    sp_search_t *s = arg;
    for (;;) {
        int i = atomic_fetch_add(&s->next, 1);
        if (i >= s->count || sp_cancelled(s)) {
            return NULL;
        }
        sp_search_project(s, &s->projects[i]);
    }
}

/* ── Every project ───────────────────────────────────────────────── */

static int sp_by_file(const void *a, const void *b) {
    return strcmp(((const sp_project_t *)a)->file, ((const sp_project_t *)b)->file);
}

/* The databases of the cache folder, by file name. False when out of memory. */
static bool sp_list(sp_search_t *s) {
    cbm_dir_t *dir = cbm_opendir(s->dir);
    s->unreadable = !dir;
    int cap = 0;
    bool ok = true;
    for (cbm_dirent_t *e = dir ? cbm_readdir(dir) : NULL; ok && e; e = cbm_readdir(dir)) {
        if (!cbm_is_project_index_db(e->name)) {
            continue;
        }
        if (s->count == cap) {
            cap = cap ? cap * 2 : CBM_SZ_64;
            void *grown =
                cbm_realloc(CBM_MEM_CLASS_OTHER, s->projects, (size_t)cap * sizeof(*s->projects));
            if (!grown) {
                ok = false;
                break;
            }
            s->projects = grown;
        }
        sp_project_t *p = &s->projects[s->count];
        memset(p, 0, sizeof(*p));
        p->file = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, e->name);
        ok = p->file != NULL;
        s->count += ok;
    }
    if (dir) {
        cbm_closedir(dir);
    }
    if (s->count > 1) {
        qsort(s->projects, (size_t)s->count, sizeof(*s->projects), sp_by_file);
    }
    return ok;
}

static void sp_run(sp_search_t *s) {
    cbm_thread_t threads[SP_THREADS - 1];
    int started = 0;
    while (started < SP_THREADS - 1 && started + 1 < s->count &&
           cbm_thread_create(&threads[started], 0, sp_worker, s) == 0) {
        started++;
    }
    (void)sp_worker(s);
    for (int i = 0; i < started; i++) {
        (void)cbm_thread_join(&threads[i]);
    }
}

/* The words of a MATCH expression "a OR b OR c", each once. */
static void sp_split_words(sp_search_t *s, const char *tokens) {
    static const char sep[] = " OR ";
    while (*tokens) {
        const char *end = strstr(tokens, sep);
        size_t len = end ? (size_t)(end - tokens) : strlen(tokens);
        bool fresh = true;
        for (int i = 0; fresh && i < s->word_count; i++) {
            fresh = strlen(s->words[i]) != len || memcmp(s->words[i], tokens, len) != 0;
        }
        if (fresh && (s->word_count == SP_WORDS || len >= sizeof(s->words[0]))) {
            s->more_words = true;
        } else if (fresh) {
            memcpy(s->words[s->word_count++], tokens, len); /* the rest is zero */
        }
        tokens = end ? end + sizeof(sep) - 1 : tokens + len;
    }
}

/* ── The common order ────────────────────────────────────────────── */

/* CORI's collection score of each project, scaled to 0..1 over them all. */
static void sp_score_projects(sp_search_t *s, int searched, double symbols) {
    enum { CORI_BASE = 50, CORI_SIZE = 150 };
    double low = INFINITY;
    double high = 0;
    double rare[SP_WORDS];
    for (int w = 0; w < s->word_count; w++) {
        int with = 0;
        for (int i = 0; i < s->count; i++) {
            with += s->projects[i].with_word[w] > 0;
        }
        rare[w] = log((searched + 0.5) / (with > 0 ? with : 0.5)) / log1p(searched);
    }
    for (int i = 0; i < s->count; i++) {
        sp_project_t *p = &s->projects[i];
        for (int w = 0; w < s->word_count && p->row_count > 0; w++) {
            double size = CORI_BASE + CORI_SIZE * (p->symbols * (double)searched / symbols);
            p->fit += rare[w] * p->with_word[w] / (p->with_word[w] + size);
        }
        if (p->row_count > 0) {
            low = fmin(low, p->fit);
            high = fmax(high, p->fit);
        }
    }
    for (int i = 0; i < s->count; i++) {
        sp_project_t *p = &s->projects[i];
        p->fit = high > low ? (p->fit - low) / (high - low) : 0;
    }
}

static int sp_by_score(const void *left, const void *right) {
    const sp_hit_t *a = left;
    const sp_hit_t *b = right;
    if (a->tier != b->tier) {
        return b->tier - a->tier;
    }
    if (a->score != b->score) {
        return a->score > b->score ? -1 : 1;
    }
    if (a->generated != b->generated) {
        return a->generated ? 1 : -1;
    }
    if (a->place != b->place) {
        return a->place < b->place ? -1 : 1;
    }
    return strcmp(a->project->file, b->project->file);
}

static bool sp_is_generated(const char *path) {
    size_t len = strlen(path);
    return cbm_is_generated_path(path) || (len > 6 && strcmp(path + len - 6, ".proto") == 0);
}

/* The rows of all projects in one order; NULL when out of memory. */
static sp_hit_t *sp_merge(sp_search_t *s, int *count_out) {
    int searched = 0;
    int count = 0;
    double symbols = 0;
    for (int i = 0; i < s->count; i++) {
        sp_project_t *p = &s->projects[i];
        if (!p->searched) { /* a part of an answer must not count */
            p->row_count = 0;
            p->total = 0;
            memset(p->with_word, 0, sizeof(p->with_word));
            continue;
        }
        searched++;
        count += p->row_count;
        symbols += p->symbols;
    }
    *count_out = count;
    sp_hit_t *hits = cbm_calloc(CBM_MEM_CLASS_OTHER, ((size_t)count + 1) * sizeof(*hits));
    if (!hits || count == 0) {
        return hits;
    }
    sp_score_projects(s, searched, symbols);
    double weight[SP_WORDS];
    for (int w = 0; w < s->word_count; w++) {
        double with = 0;
        for (int i = 0; i < s->count; i++) {
            with += s->projects[i].with_word[w];
        }
        weight[w] = log1p((symbols - with + 0.5) / (with + 0.5)); /* BM25's idf */
    }
    int at = 0;
    for (int i = 0; i < s->count; i++) {
        const sp_project_t *p = &s->projects[i];
        for (int r = 0; r < p->row_count; r++) {
            double words = 0;
            for (int w = 0; w < s->word_count; w++) {
                double part = (p->named[r] >> w) & 1   ? 1
                              : (p->words[r] >> w) & 1 ? CBM_MCP_BM25_BODY_WEIGHT
                                                       : 0;
                words += part * weight[w];
            }
            bool generated = sp_is_generated(p->rows[r].file_path);
            int exact = p->rows[r].exact;
            hits[at++] = (sp_hit_t){.project = p,
                                    .row = &p->rows[r],
                                    .place = r,
                                    .tier = exact > 0 ? exact + 1 : p->whole[r] != 0,
                                    .generated = generated,
                                    .score = words * (1 + (generated ? 0 : p->fit))};
        }
    }
    qsort(hits, (size_t)count, sizeof(*hits), sp_by_score);
    return hits;
}

/* ── The answer ──────────────────────────────────────────────────── */

/* A table row: an object for the compact text (cbm_json_to_tree makes a table of
 * them), an array under "cols" for JSON, as search_graph has it for one project. */
static void sp_add_row(yyjson_mut_doc *doc, yyjson_mut_val *table, const char *const *cols,
                       const char *const *cells, int count, bool tree) {
    yyjson_mut_val *row = tree ? yyjson_mut_obj(doc) : yyjson_mut_arr(doc);
    for (int i = 0; i < count; i++) {
        if (tree) {
            yyjson_mut_obj_add_strcpy(doc, row, cols[i], cells[i]);
        } else {
            yyjson_mut_arr_add_strcpy(doc, row, cells[i]);
        }
    }
    yyjson_mut_arr_add_val(table, row);
}

/* Returns how many there are. */
static int sp_render_skipped(yyjson_mut_doc *doc, yyjson_mut_val *root, const sp_search_t *s,
                             bool tree) {
    static const char *const cols[] = {"project", "reason"};
    yyjson_mut_val *table = yyjson_mut_arr(doc);
    int skipped = 0;
    for (int i = 0; i < s->count; i++) {
        const sp_project_t *p = &s->projects[i];
        if (!p->skipped || ++skipped > SP_SKIPPED_SHOWN) {
            continue;
        }
        char name[CBM_SZ_1K];
        snprintf(name, sizeof(name), "%s", p->name ? p->name : p->file);
        char *ext = p->name ? NULL : strrchr(name, '.');
        if (ext) {
            *ext = '\0';
        }
        const char *cells[] = {name, p->skipped};
        sp_add_row(doc, table, cols, cells, 2, tree);
    }
    if (skipped > 0) {
        yyjson_mut_obj_add_val(doc, root, "not_searched", table);
        yyjson_mut_obj_add_int(doc, root, "not_searched_total", skipped);
        yyjson_mut_obj_add_str(doc, root, "not_searched_hint",
                               "busy: try again; old_index, damaged: run index_repository on it");
    }
    return skipped;
}

/* `returned` rows from `offset` of `count`; `cut` when the budget took some. */
static char *sp_render(const sp_search_t *s, const sp_hit_t *hits, int count, int offset,
                       int returned, bool cut, bool tree) {
    static const char *cols[] = {"project", "qn", "label", "file", "lines"};
    yyjson_mut_doc *doc = yyjson_mut_doc_new(NULL);
    yyjson_mut_val *root = yyjson_mut_obj(doc);
    yyjson_mut_doc_set_root(doc, root);
    yyjson_mut_val *table = yyjson_mut_arr(doc);
    if (!tree) {
        yyjson_mut_obj_add_val(doc, root, "cols", yyjson_mut_arr_with_str(doc, cols, SP_COLS));
    }
    yyjson_mut_obj_add_val(doc, root, tree ? "results" : "rows", table);
    for (int i = offset; i < offset + returned; i++) {
        const cbm_mcp_bm25_row_t *row = hits[i].row;
        char lines[CBM_SZ_32] = "";
        if (row->start_line > 0) {
            snprintf(lines, sizeof(lines), "%d-%d", row->start_line,
                     row->end_line > row->start_line ? row->end_line : row->start_line);
        }
        const char *cells[] = {hits[i].project->name, row->qualified_name, row->label,
                               row->file_path, lines};
        sp_add_row(doc, table, cols, cells, SP_COLS, tree);
    }
    int total = 0;
    int searched = 0;
    bool saturated = false;
    for (int i = 0; i < s->count; i++) {
        total += s->projects[i].total;
        searched += s->projects[i].searched;
        saturated = saturated || s->projects[i].saturated;
    }
    bool has_more = offset + returned < count;
    yyjson_mut_obj_add_int(doc, root, "total", total);
    yyjson_mut_obj_add_str(doc, root, "total_relation", saturated ? "gte" : "eq");
    yyjson_mut_obj_add_str(doc, root, "search_mode", "bm25");
    yyjson_mut_obj_add_int(doc, root, "returned", returned);
    yyjson_mut_obj_add_bool(doc, root, "has_more", has_more);
    if (has_more && returned > 0) {
        yyjson_mut_obj_add_int(doc, root, "next_offset", offset + returned);
    }
    if (cut) {
        yyjson_mut_obj_add_str(doc, root, "truncation_reason", "output_budget");
        if (returned == 0) {
            yyjson_mut_obj_add_str(doc, root, "hint",
                                   "the first row exceeds the budget; raise max_output_tokens");
        }
    }
    if (total > count) {
        yyjson_mut_obj_add_str(
            doc, root, "rows_hint",
            "at most 50 rows of a project are listed; name the project for the rest");
    }
    yyjson_mut_obj_add_int(doc, root, "projects_searched", searched);
    if (sp_render_skipped(doc, root, s, tree) == 0 && searched == 0) {
        yyjson_mut_obj_add_str(doc, root, "projects_hint",
                               s->unreadable
                                   ? "the cache folder cannot be read"
                                   : "no index in the cache folder: run index_repository");
    }
    if (s->more_words) {
        char hint[CBM_SZ_128];
        snprintf(hint, sizeof(hint), "only the first %d words of query set the order",
                 s->word_count);
        yyjson_mut_obj_add_strcpy(doc, root, "words_hint", hint);
    }
    char *json = cbm_mcp_payload_to_str(doc);
    yyjson_mut_doc_free(doc);
    if (!tree || !json) {
        return json;
    }
    char *text = cbm_json_to_tree(json);
    safe_free(json);
    return text;
}

static char *sp_answer(const sp_search_t *s, const sp_hit_t *hits, int count, int limit, int offset,
                       bool tree, size_t max_bytes) {
    offset = offset < count ? offset : count;
    int page = limit < count - offset ? limit : count - offset;
    int returned = page;
    char *text = sp_render(s, hits, count, offset, returned, false, tree);
    for (size_t size; text && (size = strlen(text)) > max_bytes && returned > 0;) {
        safe_free(text);
        int fits = (int)(returned * (double)max_bytes / (double)size);
        returned = fits < returned ? fits : returned - 1;
        text = sp_render(s, hits, count, offset, returned, true, tree);
    }
    return text;
}

char *cbm_mcp_search_projects(cbm_store_cancel_fn cancel, void *cancel_context,
                              const char *cache_dir, const cbm_mcp_bm25_t *query, int limit,
                              int offset, bool tree, size_t max_bytes, const char **error) {
    sp_search_t *s = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*s));
    if (!s) {
        *error = "out of memory";
        return NULL;
    }
    s->cancel = cancel;
    s->cancel_context = cancel_context;
    atomic_init(&s->cancelled, false);
    s->more_words = query->cut;
    s->dir = cache_dir;
    s->query = query;
    atomic_init(&s->next, 0);
    sp_split_words(s, query->tokens);
    char *text = NULL;
    *error = "out of memory";
    if (sp_list(s)) {
        sp_run(s);
        int count = 0;
        sp_hit_t *hits = sp_merge(s, &count);
        if (sp_cancelled(s)) {
            *error = "search_graph cancelled for this request";
        } else if (hits) {
            text = sp_answer(s, hits, count, limit, offset, tree, max_bytes);
        }
        cbm_free(CBM_MEM_CLASS_OTHER, hits);
    }
    for (int i = 0; i < s->count; i++) {
        sp_project_t *p = &s->projects[i];
        cbm_mcp_bm25_rows_free(p->rows, p->rows ? SP_PROJECT_ROWS : 0);
        cbm_free(CBM_MEM_CLASS_OTHER, p->file);
        cbm_free(CBM_MEM_CLASS_OTHER, p->name);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, s->projects);
    cbm_free(CBM_MEM_CLASS_OTHER, s);
    return text;
}
