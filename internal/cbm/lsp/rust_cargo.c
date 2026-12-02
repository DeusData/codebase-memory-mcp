/* rust_cargo.c — Read Cargo metadata from the bundled TOML syntax tree. */

#include "rust_cargo.h"
#include "lang_specs.h"

#include <string.h>
#include <ctype.h>

typedef struct {
    CBMArena *arena;
    const char *source;
    CBMCargoManifest *out;
    bool failed;
} CargoReader;

typedef struct {
    const char *start;
    size_t length;
    char quote;
} CargoText;

static bool cargo_node_is(TSNode node, const char *kind) {
    return !ts_node_is_null(node) && strcmp(ts_node_type(node), kind) == 0;
}

static CargoText cargo_text(const CargoReader *reader, TSNode node) {
    const char *start = reader->source + ts_node_start_byte(node);
    size_t length = ts_node_end_byte(node) - ts_node_start_byte(node);
    char quote = length >= 2 && (*start == '"' || *start == '\'') ? *start : '\0';
    if (quote) {
        size_t width = length >= 6 && start[1] == quote && start[2] == quote ? 3 : 1;
        start += width;
        length -= 2 * width;
        if (width == 3 && length && *start == '\r') {
            start++;
            length--;
        }
        if (width == 3 && length && *start == '\n') {
            start++;
            length--;
        }
    }
    return (CargoText){start, length, quote};
}

static bool cargo_unicode_escape(const char **read, char **write, int digits) {
    static const char hex[] = "0123456789abcdefABCDEF";
    uint32_t codepoint = 0;
    for (int i = 0; i < digits; i++) {
        char ch = *(*read)++;
        const char *digit = ch ? strchr(hex, ch) : NULL;
        if (!digit) {
            return false;
        }
        uint32_t value = (uint32_t)(digit - hex);
        codepoint = codepoint * 16U + (value < 16U ? value : value - 6U);
    }
    if (codepoint > 0x10ffffU || (codepoint >= 0xd800U && codepoint <= 0xdfffU)) {
        return false;
    }
    if (codepoint < 0x80U) {
        *(*write)++ = (char)codepoint;
        return true;
    }
    static const unsigned char prefix[] = {0, 0, 0xc0, 0xe0, 0xf0};
    int bytes = codepoint < 0x800U ? 2 : codepoint < 0x10000U ? 3 : 4;
    for (int i = bytes - 1; i > 0; i--) {
        (*write)[i] = (char)(0x80U | (codepoint & 0x3fU));
        codepoint >>= 6;
    }
    **write = (char)(prefix[bytes] | codepoint);
    *write += bytes;
    return true;
}

static const char *cargo_copy_text(CargoReader *reader, TSNode node) {
    if (ts_node_is_null(node)) {
        return NULL;
    }
    CargoText text = cargo_text(reader, node);
    char *value = cbm_arena_strndup(reader->arena, text.start, text.length);
    if (!value) {
        reader->failed = true;
        return NULL;
    }
    /* Decode the retained TOML strings before normalizing paths. */
    size_t length = text.length;
    char *write = text.quote == '"' ? strchr(value, '\\') : NULL;
    if (write) {
        static const char escapes[] = "\\\"btnfre";
        static const char decoded[] = "\\\"\b\t\n\f\r\033";
        for (const char *read = write; *read;) {
            char ch = *read++;
            if (ch != '\\') {
                *write++ = ch;
                continue;
            }
            char escaped = *read++;
            if (escaped == 'u' || escaped == 'U' || escaped == 'x') {
                int digits = escaped == 'u' ? 4 : escaped == 'U' ? 8 : 2;
                if (!cargo_unicode_escape(&read, &write, digits)) {
                    reader->failed = true;
                    return NULL;
                }
                continue;
            }
            if (escaped && strchr(" \t\r\n", escaped)) {
                read += strspn(read, " \t\r\n");
                continue;
            }
            const char *escape = escaped ? strchr(escapes, escaped) : NULL;
            if (!escape) {
                reader->failed = true;
                return NULL;
            }
            *write++ = decoded[escape - escapes];
        }
        *write = '\0';
        length = (size_t)(write - value);
    }
    return memchr(value, '\0', length) ? NULL : value;
}

static bool cargo_text_is(CargoReader *reader, TSNode node, const char *word) {
    CargoText text = cargo_text(reader, node);
    if (text.quote == '"' && memchr(text.start, '\\', text.length)) {
        const char *decoded = cargo_copy_text(reader, node);
        return decoded && strcmp(decoded, word) == 0;
    }
    size_t length = strlen(word);
    return text.length == length && memcmp(text.start, word, length) == 0;
}

/* Reserve at least one part for each sibling, bounding recursion to the
 * longest recognized Cargo key. Quoted keys remain a single part. */
static int cargo_key_parts(TSNode key, TSNode *parts, int capacity) {
    if (cargo_node_is(key, "bare_key") || cargo_node_is(key, "quoted_key")) {
        parts[0] = key;
        return 1;
    }
    if (!cargo_node_is(key, "dotted_key")) {
        return 0;
    }
    uint32_t children = ts_node_named_child_count(key);
    if (children < 2 || children > (uint32_t)capacity) {
        return 0;
    }
    int used = 0;
    for (uint32_t i = 0; i < children; i++) {
        int reserved = (int)(children - i - 1);
        int count =
            cargo_key_parts(ts_node_named_child(key, i), parts + used, capacity - used - reserved);
        if (!count) {
            return 0;
        }
        used += count;
    }
    return used;
}

static CBMCargoDep *cargo_add_dep(CargoReader *reader, TSNode key, bool catalog, int first) {
    const char *name = cargo_copy_text(reader, key);
    if (!name || !name[0]) {
        return NULL;
    }
    CBMCargoManifest *out = reader->out;
    for (int i = first; i < out->dep_count; i++) {
        if (strcmp(out->deps[i].name, name) == 0) {
            return &out->deps[i];
        }
    }
    if (out->dep_count == CBM_CARGO_MAX_DEPS) {
        reader->failed = true;
        return NULL;
    }
    CBMCargoDep *dep = &out->deps[out->dep_count++];
    *dep = (CBMCargoDep){.name = name, .workspace_catalog = catalog};
    return dep;
}

static void cargo_dep_field(CargoReader *reader, CBMCargoDep *dep, TSNode key, TSNode value) {
    if (cargo_text_is(reader, key, "path") && cargo_node_is(value, "string")) {
        dep->path = cargo_copy_text(reader, value);
    } else if (cargo_text_is(reader, key, "package")) {
        const char *name = cargo_node_is(value, "string") ? cargo_copy_text(reader, value) : NULL;
        dep->package_name = name ? name : "";
    } else if (cargo_text_is(reader, key, "workspace") && cargo_node_is(value, "boolean")) {
        dep->inherited = cargo_text_is(reader, value, "true");
    }
}

static void cargo_dep_fields(CargoReader *reader, CBMCargoDep *dep, TSNode pair) {
    for (; !ts_node_is_null(pair) && !reader->failed; pair = ts_node_next_named_sibling(pair)) {
        if (cargo_node_is(pair, "pair")) {
            cargo_dep_field(reader, dep, ts_node_named_child(pair, 0),
                            ts_node_named_child(pair, 1));
        }
    }
}

static void cargo_dep_entries(CargoReader *reader, TSNode pair, bool catalog) {
    int first = reader->out->dep_count;
    for (; !ts_node_is_null(pair) && !reader->failed; pair = ts_node_next_named_sibling(pair)) {
        if (!cargo_node_is(pair, "pair")) {
            continue;
        }
        TSNode keys[2];
        int count = cargo_key_parts(ts_node_named_child(pair, 0), keys, 2);
        CBMCargoDep *dep = count ? cargo_add_dep(reader, keys[0], catalog, first) : NULL;
        if (!dep) {
            continue;
        }
        TSNode value = ts_node_named_child(pair, 1);
        if (count == 2) {
            cargo_dep_field(reader, dep, keys[1], value);
        } else if (cargo_node_is(value, "inline_table")) {
            cargo_dep_fields(reader, dep, ts_node_named_child(value, 0));
        }
    }
}

static void cargo_package_field(CargoReader *reader, TSNode key, TSNode value) {
    if (!cargo_node_is(value, "string")) {
        return;
    }
    if (cargo_text_is(reader, key, "name")) {
        reader->out->package_name = cargo_copy_text(reader, value);
    } else if (cargo_text_is(reader, key, "version")) {
        reader->out->package_version = cargo_copy_text(reader, value);
    } else if (cargo_text_is(reader, key, "workspace")) {
        const char *workspace = cargo_copy_text(reader, value);
        /* An explicit workspace containing NUL cannot name an indexed path. */
        reader->out->package_workspace = workspace ? workspace : "";
    }
}

static void cargo_members(CargoReader *reader, TSNode value) {
    CBMCargoManifest *out = reader->out;
    for (TSNode item = ts_node_named_child(value, 0);
         !ts_node_is_null(item) && !reader->failed && out->member_count < CBM_CARGO_MAX_MEMBERS;
         item = ts_node_next_named_sibling(item)) {
        if (!cargo_node_is(item, "string")) {
            continue;
        }
        const char *path = cargo_copy_text(reader, item);
        if (path) {
            const char *slash = strrchr(path, '/');
            out->members[out->member_count++] = (CBMCargoMember){slash ? slash + 1 : path, path};
        }
    }
}

static void cargo_simple_table(CargoReader *reader, TSNode table, TSNode pair) {
    bool package = cargo_text_is(reader, table, "package");
    bool workspace = cargo_text_is(reader, table, "workspace");
    bool library = cargo_text_is(reader, table, "lib");
    if (!package && !workspace && !library) {
        return;
    }
    reader->out->is_workspace_root |= workspace;
    for (; !ts_node_is_null(pair) && !reader->failed; pair = ts_node_next_named_sibling(pair)) {
        if (!cargo_node_is(pair, "pair")) {
            continue;
        }
        TSNode key = ts_node_named_child(pair, 0);
        TSNode value = ts_node_named_child(pair, 1);
        if (package) {
            cargo_package_field(reader, key, value);
        } else if (library && cargo_text_is(reader, key, "path") &&
                   cargo_node_is(value, "string")) {
            reader->out->lib_path = cargo_copy_text(reader, value);
        } else if (workspace && cargo_text_is(reader, key, "members") &&
                   cargo_node_is(value, "array")) {
            cargo_members(reader, value);
        }
    }
}

static void cargo_table(CargoReader *reader, TSNode table) {
    TSNode key = ts_node_named_child(table, 0);
    TSNode parts[4];
    int count = cargo_key_parts(key, parts, 4);
    if (!count) {
        return;
    }
    bool catalog = count > 1 && cargo_text_is(reader, parts[0], "workspace");
    int group = catalog ? 1 : cargo_text_is(reader, parts[0], "target") ? 2 : 0;
    TSNode pair = ts_node_next_named_sibling(key);
    if (count <= group || count > group + 2) {
        return;
    }
    bool deps = cargo_text_is(reader, parts[group], "dependencies") ||
                (!catalog && (cargo_text_is(reader, parts[group], "dev-dependencies") ||
                              cargo_text_is(reader, parts[group], "build-dependencies")));
    if (!deps) {
        if (count == 1) {
            cargo_simple_table(reader, parts[0], pair);
        }
        return;
    }
    reader->out->is_workspace_root |= catalog;
    if (count == group + 1) {
        cargo_dep_entries(reader, pair, catalog);
    } else {
        CBMCargoDep *dep = cargo_add_dep(reader, parts[group + 1], catalog, reader->out->dep_count);
        if (dep) {
            cargo_dep_fields(reader, dep, pair);
        }
    }
}

bool cbm_cargo_parse_checked(CBMArena *arena, const char *src, int src_len, CBMCargoManifest *out) {
    if (!out) {
        return false;
    }
    memset(out, 0, sizeof(*out));
    out->parse_failed = true;
    if (!arena || !src) {
        return false;
    }
    size_t length = src_len > 0 ? (size_t)src_len : strlen(src);
    if (length > UINT32_MAX || memchr(src, '\0', length)) {
        return false;
    }
    TSParser *parser = ts_parser_new();
    if (!parser) {
        return false;
    }
    TSTree *tree = ts_parser_set_language(parser, cbm_ts_language(CBM_LANG_TOML))
                       ? ts_parser_parse_string(parser, NULL, src, (uint32_t)length)
                       : NULL;
    ts_parser_delete(parser);
    CargoReader reader = {.arena = arena, .source = src, .out = out};
    if (tree && !ts_node_has_error(ts_tree_root_node(tree))) {
        TSNode root = ts_tree_root_node(tree);
        for (TSNode item = ts_node_named_child(root, 0); !ts_node_is_null(item) && !reader.failed;
             item = ts_node_next_named_sibling(item)) {
            if (cargo_node_is(item, "table")) {
                cargo_table(&reader, item);
            } else if (cargo_node_is(item, "pair")) {
                cargo_package_field(&reader, ts_node_named_child(item, 0),
                                    ts_node_named_child(item, 1));
            }
        }
    } else {
        reader.failed = true;
    }
    ts_tree_delete(tree);
    if (reader.failed) {
        memset(out, 0, sizeof(*out));
    }
    out->parse_failed = reader.failed;
    return !reader.failed;
}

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
    from = skip_ws_and_comment(s, len, from);
    if (from < len && s[from] == '=') {
        from++;
        from = skip_ws_and_comment(s, len, from);
    }
    const char* path_val = NULL;
    if (from < len && s[from] == '{') {
        /* Inline table — scan for `path = "..."`. */
        int depth = 1;
        from++;
        while (from < len && depth > 0) {
            from = skip_ws_and_comment(s, len, from);
            if (from >= len) break;
            char c = s[from];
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

void cbm_cargo_parse(CBMArena* arena, const char* src, int src_len,
    CBMCargoManifest* out) {
    if (!arena || !src || !out) return;
    memset(out, 0, sizeof(*out));
    if (src_len <= 0) src_len = (int)strlen(src);

    int from = 0;
    /* Default: pre-header content treated as [package]. */
    const char* section = "package";

    while (from < src_len) {
        from = skip_ws_and_comment(src, src_len, from);
        if (from >= src_len) break;
        if (src[from] == '[') {
            const char* hdr = NULL;
            from = parse_section(arena, src, src_len, from, &hdr);
            section = hdr ? hdr : "";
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
        } else if (strcmp(section, "dependencies") == 0 ||
                   strcmp(section, "dev-dependencies") == 0 ||
                   strcmp(section, "build-dependencies") == 0 ||
                   strcmp(section, "workspace.dependencies") == 0) {
            from = parse_dep_entry(arena, src, src_len, from, out);
        } else {
            /* Section we don't care about — skip the line. */
            while (from < src_len && src[from] != '\n' && src[from] != '[') {
                from++;
            }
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

/* Normalize a Cargo path lexically. Paths name only indexed manifests and
 * need no filesystem traversal to resolve. */
const char *cbm_cargo_resolve_relative(CBMArena *arena, const char *directory,
                                       const char *path) {
    if (!path || !path[0] || path[0] == '/' || path[0] == '\\' || path[1] == ':') {
        return NULL;
    }
    char *joined = cbm_arena_sprintf(arena, "%s/%s", directory, path);
    if (!joined) {
        return NULL;
    }
    char *write = joined;
    for (char *read = joined; *read;) {
        read += strspn(read, "/\\");
        size_t length = strcspn(read, "/\\");
        if (!length) {
            break;
        }
        if (length == 2 && memcmp(read, "..", 2) == 0) {
            if (write == joined) {
                return NULL;
            }
            while (write > joined && write[-1] != '/') {
                write--;
            }
            if (write > joined) {
                write--;
            }
        } else if (!(length == 1 && *read == '.')) {
            if (write > joined) {
                *write++ = '/';
            }
            memmove(write, read, length);
            write += length;
        }
        read += length;
    }
    *write = '\0';
    return joined;
}
