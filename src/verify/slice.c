/* Indexed line spans select models, not closed-world source semantics. File
 * identity and contents have already been checked in the caller's snapshot. */
#include "verify/slice.h"

#include "foundation/mem_core.h"
#include "verify/api.h"
#include <limits.h>
#include <sqlite3.h>
#include <stdio.h>
#include <string.h>

/* The span starts at the declaration. A Python decorator or a Rust attribute
 * above it can replace, wrap or disable the function, so a decorated symbol
 * has no isolated model. The indexer records them from its syntax tree.
 *
 * Use exact SQLite comparisons, including embedded NULs in stored fields.
 * Avoid materializing the file's other symbols or narrowing corrupt 64-bit
 * line numbers to a different, apparently valid range. */
static bool span(sqlite3 *db, const char *project, const char *file, const char *symbol,
                 const char *qn, int *first, int *last) {
    const char *sql =
        "SELECT n.start_line,n.end_line FROM main.nodes AS n "
        "WHERE n.project=?1 AND n.file_path=?2 AND n.name=?3 AND n.qualified_name=?4 "
        "AND n.label IN ('Function','Method') "
        "AND json_type(n.properties,'$.decorators') IS NULL "
        "AND NOT EXISTS (SELECT 1 FROM main.nodes AS other "
        "WHERE other.project=n.project AND other.file_path=n.file_path AND other.id<>n.id "
        "AND other.label IN ('Function','Method') AND other.start_line<=n.end_line "
        "AND other.end_line>=n.start_line)";
    sqlite3_stmt *st = NULL;
    bool ok = sqlite3_prepare_v2(db, sql, -1, &st, NULL) == SQLITE_OK &&
              sqlite3_bind_text(st, 1, project, -1, SQLITE_STATIC) == SQLITE_OK &&
              sqlite3_bind_text(st, 2, file, -1, SQLITE_STATIC) == SQLITE_OK &&
              sqlite3_bind_text(st, 3, symbol, -1, SQLITE_STATIC) == SQLITE_OK &&
              sqlite3_bind_text(st, 4, qn, -1, SQLITE_STATIC) == SQLITE_OK &&
              sqlite3_step(st) == SQLITE_ROW && sqlite3_column_type(st, 0) == SQLITE_INTEGER &&
              sqlite3_column_type(st, 1) == SQLITE_INTEGER;
    if (ok) {
        sqlite3_int64 a = sqlite3_column_int64(st, 0);
        sqlite3_int64 b = sqlite3_column_int64(st, 1);
        ok = a > 0 && b >= a && b <= INT_MAX && sqlite3_step(st) == SQLITE_DONE;
        if (ok) {
            *first = (int)a;
            *last = (int)b;
        }
    }
    return sqlite3_finalize(st) == SQLITE_OK && ok;
}

static bool refused(char *reason, size_t size, const char *message) {
    if (reason && size)
        snprintf(reason, size, "%s", message);
    return false;
}

/* Lines are inclusive, one-based and LF-delimited. Retain all tokens,
 * indentation and CRLF bytes. A terminating LF does not create another
 * physical line. A second declaration on the same line must reach the
 * language recognizer, which rejects the entire candidate. */
static char *lines(const char *bytes, int first, int last) {
    const char *begin = NULL;
    const char *p = bytes;
    for (int line = 1;; line++) {
        if (!*p)
            return NULL;
        if (line == first)
            begin = p;
        while (*p && *p != '\n') {
            if (*p == '\r' && p[1] != '\n')
                return NULL;
            p++;
        }
        if (*p)
            p++;
        if (line == last)
            break;
    }
    if (!begin || p - begin > HV_SOURCE_BYTES)
        return NULL;
    size_t n = (size_t)(p - begin);
    char *result = cbm_alloc(CBM_MEM_CLASS_OTHER, n + 1);
    if (result) {
        memcpy(result, begin, n);
        result[n] = '\0';
    }
    return result;
}

bool hv_extract_model(cbm_store_t *store, const char *project, const char *file, const char *symbol,
                      const char *qn, const char *bytes, char **slice, int *start_line,
                      char *reason, size_t reason_size) {
    if (slice)
        *slice = NULL;
    if (start_line)
        *start_line = 0;
    if (reason && reason_size)
        reason[0] = '\0';
    sqlite3 *db = store ? cbm_store_get_db(store) : NULL;
    if (!slice || !start_line || !db || sqlite3_get_autocommit(db) || !bytes || !project ||
        !*project || !file || !*file || !symbol || !*symbol || !qn || !*qn)
        return refused(reason, reason_size,
                       "expected a pinned project, file, symbol and qualified name");
    int first = 0, last = 0;
    if (!span(db, project, file, symbol, qn, &first, &last))
        return refused(reason, reason_size,
                       "missing, ambiguous or decorated indexed function span");
    char *copy = lines(bytes, first, last);
    if (!copy)
        return refused(reason, reason_size, "function lines unavailable or over budget");
    *slice = copy;
    *start_line = first;
    return true;
}
