/* rust_cargo.c — Read Cargo metadata from the bundled TOML syntax tree. */

#include "rust_cargo.h"
#include "lang_specs.h"

#include <string.h>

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

void cbm_cargo_parse(CBMArena *arena, const char *src, int src_len, CBMCargoManifest *out) {
    (void)cbm_cargo_parse_checked(arena, src, src_len, out);
}

bool cbm_cargo_is_known_dep(const CBMCargoManifest* m, const char* head) {
    if (!m || !head) return false;
    for (int i = 0; i < m->dep_count; i++) {
        if (!m->deps[i].workspace_catalog && m->deps[i].name &&
            strcmp(m->deps[i].name, head) == 0) {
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

typedef struct CBMCargoGraph {
    const char *project;
    const CBMCargoCrate *crates;
    int count;
    int **local_deps;
    unsigned char *reachable;
    size_t stride;
} CBMCargoGraph;

static bool cargo_reached(const unsigned char *row, int index) {
    return (row[index / 8] & (1U << (index % 8))) != 0;
}

static void cargo_mark_reached(unsigned char *row, int index) {
    row[index / 8] |= (unsigned char)(1U << (index % 8));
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

static bool cargo_prefix(const char *text, const char *prefix, char separator) {
    if (!text || !prefix) {
        return false;
    }
    size_t length = strlen(prefix);
    return !length || (strncmp(text, prefix, length) == 0 &&
                       (text[length] == separator || !text[length]));
}

static int cargo_crate_for_directory(const CBMCargoGraph *graph, const char *directory) {
    for (int i = 0; directory && i < graph->count; i++) {
        if (strcmp(graph->crates[i].directory, directory) == 0) {
            return i;
        }
    }
    return -1;
}

static const CBMCargoCrate *cargo_workspace(CBMArena *arena, const CBMCargoGraph *graph,
                                            const CBMCargoCrate *crate) {
    if (crate->manifest->package_workspace) {
        const char *directory = cbm_cargo_resolve_relative(arena, crate->directory,
                                                           crate->manifest->package_workspace);
        int index = cargo_crate_for_directory(graph, directory);
        return index >= 0 && graph->crates[index].manifest->is_workspace_root
                   ? &graph->crates[index]
                   : NULL;
    }
    const CBMCargoCrate *closest = NULL;
    for (int i = 0; i < graph->count; i++) {
        const CBMCargoCrate *candidate = &graph->crates[i];
        if (candidate->manifest->is_workspace_root &&
            cargo_prefix(crate->directory, candidate->directory, '/') &&
            (!closest || strlen(candidate->directory) > strlen(closest->directory))) {
            closest = candidate;
        }
    }
    return closest;
}

static const CBMCargoDep *cargo_inherited_dependency(const CBMCargoCrate *workspace,
                                                    const char *name) {
    for (int i = 0; workspace && i < workspace->manifest->dep_count; i++) {
        const CBMCargoDep *dep = &workspace->manifest->deps[i];
        if (dep->workspace_catalog && strcmp(dep->name, name) == 0) {
            return dep;
        }
    }
    return NULL;
}

bool cbm_cargo_build_graph(CBMArena *arena, CBMCargoManifest *root, const char *project,
                           const CBMCargoCrate *crates, int count) {
    if (!arena || !root || root->parse_failed || !project || !crates || count <= 0) {
        return false;
    }
    for (int i = 0; i < count; i++) {
        if (!crates[i].manifest || crates[i].manifest->parse_failed) {
            return false;
        }
    }
    size_t stride = ((size_t)count + 7U) / 8U;
    if ((size_t)count > SIZE_MAX / stride || (size_t)count > SIZE_MAX / sizeof(int *)) {
        return false;
    }
    CBMCargoGraph *graph = cbm_arena_alloc(arena, sizeof(*graph));
    int **local_deps = cbm_arena_alloc(arena, (size_t)count * sizeof(*local_deps));
    int *queue = cbm_arena_alloc(arena, (size_t)count * sizeof(*queue));
    size_t reach_size = (size_t)count * stride;
    unsigned char *reachable = cbm_arena_alloc(arena, reach_size);
    if (!graph || !local_deps || !queue || !reachable) {
        return false;
    }
    *graph = (CBMCargoGraph){project, crates, count, local_deps, reachable, stride};
    memset(reachable, 0, reach_size);
    for (int i = 0; i < count; i++) {
        const CBMCargoCrate *crate = &crates[i];
        const CBMCargoManifest *manifest = crate->manifest;
        local_deps[i] = NULL;
        if (!manifest->package_name || !manifest->dep_count) {
            continue;
        }
        local_deps[i] = cbm_arena_alloc(arena, (size_t)manifest->dep_count * sizeof(int));
        if (!local_deps[i]) {
            return false;
        }
        const CBMCargoCrate *workspace = cargo_workspace(arena, graph, crate);
        for (int d = 0; d < manifest->dep_count; d++) {
            const CBMCargoDep *dep = &manifest->deps[d];
            const CBMCargoDep *declared =
                dep->inherited ? cargo_inherited_dependency(workspace, dep->name) : dep;
            local_deps[i][d] = -1;
            if (dep->workspace_catalog || !declared) {
                continue;
            }
            const char *requested = declared->package_name ? declared->package_name : declared->name;
            if (!requested[0] ||
                (dep->inherited && dep->package_name && strcmp(dep->package_name, requested) != 0)) {
                continue;
            }
            const CBMCargoCrate *base = dep->inherited ? workspace : crate;
            const char *dir = cbm_cargo_resolve_relative(arena, base->directory, declared->path);
            int target = cargo_crate_for_directory(graph, dir);
            const char *actual = target >= 0 ? crates[target].manifest->package_name : NULL;
            if (actual && strcmp(actual, requested) == 0) {
                local_deps[i][d] = target;
            }
        }
    }
    /* Keep the closure immutable: resolution workers only consult it. A queue
     * visits each reachable crate once, including in a dependency cycle. */
    for (int source = 0; source < count; source++) {
        unsigned char *row = reachable + (size_t)source * stride;
        int queued = 1;
        cargo_mark_reached(row, source);
        queue[0] = source;
        for (int q = 0; q < queued; q++) {
            int current = queue[q];
            for (int d = 0; local_deps[current] && d < crates[current].manifest->dep_count; d++) {
                int target = local_deps[current][d];
                if (target >= 0 && !cargo_reached(row, target)) {
                    cargo_mark_reached(row, target);
                    queue[queued++] = target;
                }
            }
        }
    }
    root->graph = graph;
    return true;
}

bool cbm_cargo_project_qn(const CBMCargoManifest *manifest, const char *qn) {
    return manifest && manifest->graph && cargo_prefix(qn, manifest->graph->project, '.');
}

const CBMCargoCrate *cbm_cargo_crate_for_qn(const CBMCargoManifest *manifest, const char *qn) {
    const CBMCargoGraph *graph = manifest ? manifest->graph : NULL;
    const CBMCargoCrate *closest = NULL;
    for (int i = 0; graph && i < graph->count; i++) {
        const CBMCargoCrate *crate = &graph->crates[i];
        if (crate->manifest->package_name && cargo_prefix(qn, crate->qn, '.') &&
            (!closest || strlen(crate->qn) > strlen(closest->qn))) {
            closest = crate;
        }
    }
    return closest;
}

bool cbm_cargo_reachable_from(const CBMCargoManifest *manifest, const CBMCargoCrate *caller,
                              const char *target_qn) {
    if (!cbm_cargo_project_qn(manifest, target_qn)) {
        return true;
    }
    const CBMCargoCrate *target = cbm_cargo_crate_for_qn(manifest, target_qn);
    if (!caller || !target) {
        return false;
    }
    const CBMCargoGraph *graph = manifest->graph;
    size_t row = (size_t)(caller - graph->crates) * graph->stride;
    return cargo_reached(graph->reachable + row, (int)(target - graph->crates));
}

bool cbm_cargo_qn_reachable(const CBMCargoManifest *manifest, const char *caller_qn,
                            const char *target_qn) {
    return cbm_cargo_reachable_from(manifest, cbm_cargo_crate_for_qn(manifest, caller_qn),
                                    target_qn);
}

static bool cargo_alias_matches(const char *alias, const char *name, size_t name_len) {
    if (strlen(alias) != name_len) {
        return false;
    }
    for (size_t i = 0; i < name_len; i++) {
        if (alias[i] != name[i] && !(alias[i] == '-' && name[i] == '_')) {
            return false;
        }
    }
    return true;
}

const CBMCargoCrate *cbm_cargo_local_dependency(const CBMCargoManifest *manifest,
                                                const CBMCargoCrate *caller, const char *name,
                                                size_t name_len) {
    if (!manifest || !manifest->graph || !caller || !name) {
        return NULL;
    }
    const CBMCargoGraph *graph = manifest->graph;
    const int *deps = graph->local_deps[caller - graph->crates];
    int match = -1;
    for (int i = 0; deps && i < caller->manifest->dep_count; i++) {
        const CBMCargoDep *dep = &caller->manifest->deps[i];
        if (deps[i] >= 0 && cargo_alias_matches(dep->name, name, name_len)) {
            if (match >= 0 && match != deps[i]) {
                return NULL;
            }
            match = deps[i];
        }
    }
    return match >= 0 ? &graph->crates[match] : NULL;
}
