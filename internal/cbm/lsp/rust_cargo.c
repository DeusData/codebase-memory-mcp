/* rust_cargo.c — Hand-rolled TOML subset parser for Cargo.toml.
 *
 * Recognises only the shapes we need (per RUST_LSP_FOLLOWUP §A3):
 *   - `[section]`, `[a.b.c]`, `[workspace]`, `[dependencies]`
 *   - `key = "string"`, `key = 'string'`, `key = [...]`,
 *     `key = { ... }`
 *   - `members = ["a", "b/c"]`
 *
 * Everything else (numbers, dates, deep tables, comments past EOL) is
 * skipped without error.
 */

#include "rust_cargo.h"
#include "../resolve_stats.h"
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>
#include <ctype.h>

/* ── Tiny tokenizer ──────────────────────────────────────────── */

static int skip_ws_and_comment(const char* s, int len, int from) {
    while (from < len) {
        char c = s[from];
        if (c == ' ' || c == '\t' || c == '\n' || c == '\r') { from++; continue; }
        if (c == '#') {
            while (from < len && s[from] != '\n') from++;
            continue;
        }
        break;
    }
    return from;
}

static bool is_ident_char(char c) {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
           (c >= '0' && c <= '9') || c == '_' || c == '-';
}

/* Parse a bare key (ident-like). Stores arena-allocated copy in *out. */
static int parse_key(CBMArena* a, const char* s, int len, int from,
    const char** out) {
    int start = from;
    if (from < len && s[from] == '"') {
        from++;
        start = from;
        while (from < len && s[from] != '"') {
            if (s[from] == '\\' && from + 1 < len) from += 2;
            else from++;
        }
        *out = cbm_arena_strndup(a, s + start, (size_t)(from - start));
        if (from < len && s[from] == '"') from++;
        return from;
    }
    while (from < len && is_ident_char(s[from])) from++;
    if (from > start) {
        *out = cbm_arena_strndup(a, s + start, (size_t)(from - start));
    }
    return from;
}

/* Parse a string literal (single or double quoted). */
static int parse_string(CBMArena* a, const char* s, int len, int from,
    const char** out) {
    if (from >= len) return from;
    char q = s[from];
    if (q != '"' && q != '\'') return from;
    from++;
    int start = from;
    while (from < len && s[from] != q) {
        if (s[from] == '\\' && from + 1 < len) from += 2;
        else from++;
    }
    *out = cbm_arena_strndup(a, s + start, (size_t)(from - start));
    if (from < len) from++;
    return from;
}

/* Skip a value (used for keys we don't care about). Handles strings,
 * arrays, inline tables, bare values. */
static int skip_value(const char* s, int len, int from) {
    from = skip_ws_and_comment(s, len, from);
    if (from >= len) return from;
    char c = s[from];
    if (c == '"' || c == '\'') {
        from++;
        while (from < len && s[from] != c) {
            if (s[from] == '\\' && from + 1 < len) from += 2;
            else from++;
        }
        if (from < len) from++;
        return from;
    }
    if (c == '[' || c == '{') {
        char open = c, close = (c == '[' ? ']' : '}');
        int depth = 1;
        from++;
        while (from < len && depth > 0) {
            char d = s[from];
            if (d == '"' || d == '\'') {
                from++;
                while (from < len && s[from] != d) {
                    if (s[from] == '\\' && from + 1 < len) from += 2;
                    else from++;
                }
                if (from < len) from++;
                continue;
            }
            if (d == open) depth++;
            else if (d == close) depth--;
            from++;
        }
        return from;
    }
    /* Bare value: skip to end of line. */
    while (from < len && s[from] != '\n' && s[from] != '#') from++;
    return from;
}

/* Parse `[section.path]` header — returns the section name as a flat
 * dotted string, e.g. "dependencies" or "workspace.dependencies". */
static int parse_section(CBMArena* a, const char* s, int len, int from,
    const char** out) {
    if (from >= len || s[from] != '[') return from;
    /* Skip leading `[` or `[[`. */
    bool array_of_tables = false;
    from++;
    if (from < len && s[from] == '[') { array_of_tables = true; from++; }
    int start = from;
    while (from < len && s[from] != ']') from++;
    *out = cbm_arena_strndup(a, s + start, (size_t)(from - start));
    /* Consume closing `]` (or `]]`). */
    if (from < len) from++;
    if (array_of_tables && from < len && s[from] == ']') from++;
    return from;
}

/* For the `[dependencies]` / `[dev-dependencies]` / `[workspace.dependencies]`
 * sections, parse `key = value` lines until the next section. The value
 * may be a string (the version) or an inline table. We capture both
 * shapes — only the key (crate name) and optional `path = "..."` field
 * matter for us. */
static int parse_dep_entry(CBMArena* a, const char* s, int len, int from,
    CBMCargoManifest* out) {
    from = skip_ws_and_comment(s, len, from);
    if (from >= len || s[from] == '[') return from;
    const char* key = NULL;
    from = parse_key(a, s, len, from, &key);
    /* A dotted key names the dependency before its first dot:
     * `x.workspace = true`, `x.path = "../x"`. */
    const char* dotted = NULL;
    if (from < len && s[from] == '.') {
        from = parse_key(a, s, len, from + 1, &dotted);
    }
    from = skip_ws_and_comment(s, len, from);
    if (from < len && s[from] == '=') {
        from++;
        from = skip_ws_and_comment(s, len, from);
    }
    const char* path_val = NULL;
    if (dotted) {
        if (strcmp(dotted, "path") == 0) {
            from = parse_string(a, s, len, from, &path_val);
        } else {
            from = skip_value(s, len, from);
        }
    } else if (from < len && s[from] == '{') {
        /* Inline table — scan for `path = "..."`, within the table's own
         * bounds (a `features = [` array may run over lines). */
        int end = skip_value(s, len, from);
        int depth = 1;
        from++;
        while (from < end && depth > 0) {
            from = skip_ws_and_comment(s, len, from);
            if (from >= end) break;
            char c = s[from];
            if (c == '\n' || c == '\r') { from++; continue; }
            if (c == '}') { depth--; from++; continue; }
            if (c == ',') { from++; continue; }
            /* sub-key */
            const char* sub_key = NULL;
            from = parse_key(a, s, len, from, &sub_key);
            from = skip_ws_and_comment(s, len, from);
            if (from < len && s[from] == '=') {
                from++;
                from = skip_ws_and_comment(s, len, from);
            }
            if (sub_key && strcmp(sub_key, "path") == 0) {
                from = parse_string(a, s, len, from, &path_val);
            } else {
                from = skip_value(s, len, from);
            }
        }
        from = end;
    } else {
        from = skip_value(s, len, from);
    }
    if (key && out->dep_count < CBM_CARGO_MAX_DEPS) {
        out->deps[out->dep_count].name = key;
        out->deps[out->dep_count].path = path_val;
        out->dep_count++;
    }
    return from;
}

/* ── Section dispatcher ──────────────────────────────────────── */

static int parse_package_kv(CBMArena* a, const char* s, int len, int from,
    CBMCargoManifest* out) {
    from = skip_ws_and_comment(s, len, from);
    if (from >= len || s[from] == '[') return from;
    const char* key = NULL;
    from = parse_key(a, s, len, from, &key);
    from = skip_ws_and_comment(s, len, from);
    if (from < len && s[from] == '=') {
        from++;
        from = skip_ws_and_comment(s, len, from);
    }
    if (key && strcmp(key, "name") == 0) {
        from = parse_string(a, s, len, from, &out->package_name);
    } else if (key && strcmp(key, "version") == 0) {
        from = parse_string(a, s, len, from, &out->package_version);
    } else {
        from = skip_value(s, len, from);
    }
    return from;
}

static int parse_workspace_kv(CBMArena* a, const char* s, int len, int from,
    CBMCargoManifest* out) {
    from = skip_ws_and_comment(s, len, from);
    if (from >= len || s[from] == '[') return from;
    out->is_workspace_root = true;
    const char* key = NULL;
    from = parse_key(a, s, len, from, &key);
    from = skip_ws_and_comment(s, len, from);
    if (from < len && s[from] == '=') {
        from++;
        from = skip_ws_and_comment(s, len, from);
    }
    if (key && strcmp(key, "members") == 0 && from < len && s[from] == '[') {
        from++;
        while (from < len && s[from] != ']') {
            from = skip_ws_and_comment(s, len, from);
            if (from < len && (s[from] == '"' || s[from] == '\'')) {
                const char* mem = NULL;
                from = parse_string(a, s, len, from, &mem);
                if (mem && out->member_count < CBM_CARGO_MAX_MEMBERS) {
                    /* Derive a member NAME from the path's last segment. */
                    const char* last = mem;
                    for (const char* p = mem; *p; p++) {
                        if (*p == '/') last = p + 1;
                    }
                    out->members[out->member_count].member_name = last;
                    out->members[out->member_count].member_path = mem;
                    out->member_count++;
                }
            }
            from = skip_ws_and_comment(s, len, from);
            if (from < len && s[from] == ',') from++;
            from = skip_ws_and_comment(s, len, from);
        }
        if (from < len) from++;  /* consume `]` */
    } else {
        from = skip_value(s, len, from);
    }
    return from;
}

/* Whether `section` is a table of dependencies: `dependencies`,
 * `dev-dependencies`, `build-dependencies`, `workspace.dependencies`, or one
 * of them for a target (`target.'cfg(unix)'.dependencies`). */
static bool cargo_deps_table(const char* section, size_t n) {
    static const char* const tables[] = {"dependencies", "dev-dependencies",
        "build-dependencies"};
    for (size_t i = 0; i < sizeof(tables) / sizeof(tables[0]); i++) {
        size_t t = strlen(tables[i]);
        if (n == t && strncmp(section, tables[i], t) == 0) return true;
        if (n > t && section[n - t - 1] == '.' && strncmp(section + n - t, tables[i], t) == 0 &&
            (strncmp(section, "target.", 7) == 0 || strncmp(section, "workspace.", 10) == 0)) {
            return true;
        }
    }
    return false;
}

/* `[dependencies.x]`: the dependency `x` of a table of its own, or NULL. */
static const char* cargo_deps_subtable(const char* section) {
    const char* dot = strrchr(section, '.');
    return dot && dot[1] && cargo_deps_table(section, (size_t)(dot - section)) ? dot + 1 : NULL;
}

/* One `key = value` of a section that is not read, the value whole (a
 * multi-line array too); at least the rest of the line. */
static int skip_kv(CBMArena* a, const char* s, int len, int from) {
    int start = from;
    const char* key = NULL;
    from = parse_key(a, s, len, from, &key);
    while (from < len && s[from] == '.') from = parse_key(a, s, len, from + 1, &key);
    from = skip_ws_and_comment(s, len, from);
    if (from < len && s[from] == '=') {
        from = skip_value(s, len, from + 1);
    }
    if (from == start) {
        while (from < len && s[from] != '\n') from++;
    }
    return from;
}

void cbm_cargo_parse(CBMArena* arena, const char* src, int src_len,
    CBMCargoManifest* out) {
    if (!arena || !src || !out) return;
    memset(out, 0, sizeof(*out));
    if (src_len <= 0) src_len = (int)strlen(src);

    int from = 0;
    /* Default: pre-header content treated as [package]. */
    const char* section = "package";
    int sub_dep = -1; /* the entry of the current `[dependencies.x]` table */

    while (from < src_len) {
        from = skip_ws_and_comment(src, src_len, from);
        if (from >= src_len) break;
        if (src[from] == '[') {
            const char* hdr = NULL;
            from = parse_section(arena, src, src_len, from, &hdr);
            section = hdr ? hdr : "";
            const char* sub = cargo_deps_subtable(section);
            sub_dep = -1;
            if (sub && out->dep_count < CBM_CARGO_MAX_DEPS) {
                out->deps[out->dep_count].name = sub;
                out->deps[out->dep_count].path = NULL;
                sub_dep = out->dep_count++;
            }
            continue;
        }
        if (!section) {
            from = skip_value(src, src_len, from);
            continue;
        }
        if (strcmp(section, "package") == 0) {
            from = parse_package_kv(arena, src, src_len, from, out);
        } else if (strcmp(section, "workspace") == 0) {
            from = parse_workspace_kv(arena, src, src_len, from, out);
        } else if (cargo_deps_table(section, strlen(section))) {
            from = parse_dep_entry(arena, src, src_len, from, out);
        } else if (cargo_deps_subtable(section)) {
            /* `[dependencies.x]`: its `path` is the dependency's */
            const char* key = NULL;
            int kv = parse_key(arena, src, src_len, from, &key);
            kv = skip_ws_and_comment(src, src_len, kv);
            if (key && strcmp(key, "path") == 0 && kv < src_len && src[kv] == '=' && sub_dep >= 0) {
                /* beyond the limit the table was not added: nothing to set */
                kv = skip_ws_and_comment(src, src_len, kv + 1);
                from = parse_string(arena, src, src_len, kv, &out->deps[sub_dep].path);
            } else {
                from = skip_kv(arena, src, src_len, from);
            }
        } else {
            /* A section we do not read: whole values, arrays over lines too. */
            from = skip_kv(arena, src, src_len, from);
        }
    }
}

bool cbm_cargo_is_known_dep(const CBMCargoManifest* m, const char* head) {
    if (!m || !head) return false;
    for (int i = 0; i < m->dep_count; i++) {
        if (m->deps[i].name && strcmp(m->deps[i].name, head) == 0) {
            return true;
        }
    }
    for (int i = 0; i < m->member_count; i++) {
        if (m->members[i].member_name &&
            strcmp(m->members[i].member_name, head) == 0) {
            return true;
        }
    }
    return false;
}

/* Where a Windows drive path keeps its colon (`C:\src`). */
enum { CARGO_DRIVE_COLON_INDEX = 1 };

/* Is the path segment `seg` (`n` bytes, not terminated) exactly `name`? */
static bool cargo_segment_is(const char *seg, size_t n, const char *name) {
    return strlen(name) == n && memcmp(seg, name, n) == 0;
}

/* Does a path dependency's `path`, resolved against the manifest's own
 * directory, stay inside it? The pipeline parses only the indexed root's
 * Cargo.toml, so inside means inside the indexed tree. Lexical: `/` and `\`
 * both separate, empty and `.` segments are skipped, `..` climbs one level
 * and must never leave the root. An absolute path (`/x`, `\x`, `C:x`) is
 * never proven inside. */
static bool cargo_path_stays_inside(const char *path) {
    if (!path || path[0] == '/' || path[0] == '\\') {
        return false;
    }
    if (isalpha((unsigned char)path[0]) && path[CARGO_DRIVE_COLON_INDEX] == ':') {
        return false;
    }
    int depth = 0;
    for (const char *p = path; *p;) {
        size_t n = strcspn(p, "/\\");
        if (cargo_segment_is(p, n, "..")) {
            depth--;
            if (depth < 0) {
                return false;
            }
        } else if (n > 0 && !cargo_segment_is(p, n, ".")) {
            depth++;
        }
        p += n;
        if (*p) {
            p++;
        }
    }
    return true;
}

/* Is the QN root (`len` bytes of `qn`) the package's own crate? A binary
 * target reaches its library as `use <package>::ops;` (cargo's `src/bin`),
 * and a `-` in the package name is `_` in the crate name. */
static bool cargo_is_own_crate(const CBMCargoManifest *m, const char *qn, size_t len) {
    if (!m->package_name || strlen(m->package_name) != len) {
        return false;
    }
    for (size_t k = 0; k < len; k++) {
        char want = m->package_name[k] == '-' ? '_' : m->package_name[k];
        if (qn[k] != want && qn[k] != m->package_name[k]) {
            return false;
        }
    }
    return true;
}

/* A crate name in code has `_` where its manifest may have `-`. */
static bool cargo_name_equals(const char *name, const char *code, size_t len) {
    for (size_t k = 0; k < len; k++) {
        char a = name[k] == '-' ? '_' : name[k];
        char b = code[k] == '-' ? '_' : code[k];
        if (a != b) {
            return false;
        }
    }
    return true;
}

bool cbm_cargo_qn_root_is_external(const CBMCargoManifest* m, const char* qn) {
    if (!qn || !*qn) return false;
    /* `::std::path::x` canonicalises to `.std.path.x`: the leading separator
     * means "external crate", so skip exactly one (`..x` stays rejected). */
    if (qn[0] == '.') qn++;
    const char* dot = strchr(qn, '.');
    if (!dot || dot == qn) return false;
    size_t len = (size_t)(dot - qn);
    /* Standard-library roots are external even when no manifest is known. */
    static const char* const std_roots[] = {"std", "core", "alloc", "proc_macro"};
    for (size_t i = 0; i < sizeof(std_roots) / sizeof(std_roots[0]); i++) {
        if (strlen(std_roots[i]) == len && memcmp(qn, std_roots[i], len) == 0) {
            return true;
        }
    }
    if (!m) return false;
    if (cargo_is_own_crate(m, qn, len)) {
        return false;
    }
    bool declared = false;
    for (int i = 0; i < m->dep_count; i++) {
        const char* n = m->deps[i].name;
        if (n && strlen(n) == len && cargo_name_equals(n, qn, len)) {
            /* A path dependency (`cargo = { path = "" }` in cargo's own
             * [workspace.dependencies]) is source the index holds only when
             * its path stays inside the indexed tree; `path = "../other"` is
             * a crate the index does not hold, whatever its name. */
            if (m->deps[i].path && cargo_path_stays_inside(m->deps[i].path)) {
                return false;
            }
            declared = true;
        }
    }
    /* Workspace members are the project's own code (they have graph nodes), so
     * only declared dependencies count as external here. */
    return declared;
}

/* `a` against `len` bytes of `b`, with `-` and `_` alike. */
static int cargo_name_cmp(const char *a, const char *b, size_t len) {
    for (size_t k = 0; k < len; k++) {
        unsigned char x = (unsigned char)(a[k] == '-' ? '_' : a[k]);
        unsigned char y = (unsigned char)(b[k] == '-' ? '_' : b[k]);
        if (x != y || !x) {
            return x < y ? -1 : x > y ? 1 : 0;
        }
    }
    return a[len] ? 1 : 0;
}

/* Is `len` bytes of `name` a registry dependency of the member whose
 * directory holds the module `caller`? The dependencies are sorted by name
 * (cbm_cargo_index_member_deps): only the run of that name is looked at. */
static bool cargo_member_dep_in(const CBMCargoManifest *m, const char *name, size_t len,
                                const char *caller) {
    if (!m || !caller || !len || !m->member_dep_count) {
        return false;
    }
    int lo = 0;
    int hi = m->member_dep_count;
    while (lo < hi) {
        cbm_resolve_stats_add(CBM_RESOLVE_STAT_CARGO_DEP_STEPS, 1);
        int mid = lo + (hi - lo) / 2;
        if (cargo_name_cmp(m->member_deps[mid].name, name, len) < 0) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    for (int i = lo; i < m->member_dep_count; i++) {
        cbm_resolve_stats_add(CBM_RESOLVE_STAT_CARGO_DEP_STEPS, 1);
        if (cargo_name_cmp(m->member_deps[i].name, name, len) != 0) {
            break;
        }
        const char *dir = m->member_deps[i].path; /* the member's module */
        size_t dir_len = dir ? strlen(dir) : 0;
        if (dir_len && strncmp(caller, dir, dir_len) == 0 && caller[dir_len] == '.') {
            return true;
        }
    }
    return false;
}

bool cbm_cargo_qn_root_is_external_in(const CBMCargoManifest *m, const char *qn,
                                      const char *caller) {
    if (cbm_cargo_qn_root_is_external(m, qn)) {
        return true;
    }
    if (!m || !qn) {
        return false;
    }
    const char *root = qn[0] == '.' ? qn + 1 : qn;
    const char *dot = strchr(root, '.');
    return dot && cargo_member_dep_in(m, root, (size_t)(dot - root), caller);
}

static int cargo_dep_sort_cmp(const void *a, const void *b) {
    const CBMCargoDep *x = a;
    const CBMCargoDep *y = b;
    int c = cargo_name_cmp(x->name, y->name, strlen(y->name));
    return c ? c : strcmp(x->path ? x->path : "", y->path ? y->path : "");
}

void cbm_cargo_index_member_deps(CBMCargoManifest *m) {
    if (m && m->member_dep_count > 1) {
        qsort(m->member_deps, (size_t)m->member_dep_count, sizeof(*m->member_deps),
              cargo_dep_sort_cmp);
    }
}

bool cbm_cargo_is_known_dep_in(const CBMCargoManifest *m, const char *head, const char *caller) {
    return cbm_cargo_is_known_dep(m, head) ||
           (head && cargo_member_dep_in(m, head, strlen(head), caller));
}

const CBMCargoMember* cbm_cargo_find_member(const CBMCargoManifest* m,
    const char* name) {
    if (!m || !name) return NULL;
    for (int i = 0; i < m->member_count; i++) {
        if (m->members[i].member_name &&
            strcmp(m->members[i].member_name, name) == 0) {
            return &m->members[i];
        }
    }
    return NULL;
}
