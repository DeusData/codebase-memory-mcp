/* rust_cargo.h — Cargo.toml parser for the Rust LSP.
 *
 * Per RUST_LSP_FOLLOWUP §A3: we don't run Cargo or build, but we CAN
 * parse `Cargo.toml` and `[workspace] members` to learn:
 *   - the crate name (`[package].name`)
 *   - declared dependencies (`[dependencies]` + `[dev-dependencies]`)
 *   - workspace members + their relative paths
 *
 * The pipeline uses this to map `other_member::foo` → that member's
 * module QN, and to mark calls into known external deps as "external,
 * not local" rather than fully unresolved.
 *
 * The parser is a tiny hand-written TOML subset: handles `[section]`
 * headers, `key = "value"`, `key = { path = "...", … }` (the relevant
 * subset for our needs), arrays `members = ["a", "b"]`. It IGNORES
 * everything it doesn't understand — that's safe because Cargo.toml
 * is much richer than what we use. */

#ifndef CBM_LSP_RUST_CARGO_H
#define CBM_LSP_RUST_CARGO_H

#include "../arena.h"
#include <stdbool.h>

#define CBM_CARGO_MAX_DEPS    256
#define CBM_CARGO_MAX_MEMBERS  64

typedef struct {
    const char* name;       /* declared dependency name */
    const char* path;       /* path = "../foo" if local, else NULL */
} CBMCargoDep;

typedef struct {
    const char* member_name;   /* directory name */
    const char* member_path;   /* relative path inside workspace root */
} CBMCargoMember;

typedef struct CBMCargoManifest {
    const char* package_name;    /* [package].name, NULL if missing */
    const char* package_version; /* [package].version, NULL if missing */
    bool is_workspace_root;      /* [workspace] section seen */

    CBMCargoDep deps[CBM_CARGO_MAX_DEPS];
    int dep_count;

    CBMCargoMember members[CBM_CARGO_MAX_MEMBERS];
    int member_count;
    /* The registry dependencies of the member manifests (the resolver's
     * manifest only), each with the module of its manifest's directory
     * (`<project>.crates.a`), in an arena array that grows: no limit decides. */
    CBMCargoDep *member_deps;
    int member_dep_count;
    int member_dep_cap;
} CBMCargoManifest;

/* Parse a Cargo.toml-formatted string. The output strings are
 * arena-allocated (so the caller doesn't need to keep `src` alive). */
void cbm_cargo_parse(CBMArena* arena, const char* src, int src_len,
    CBMCargoManifest* out);

/* Convenience: does a given path-prefix look like one of the listed
 * dependency names? Used by the resolver to recognise external crate
 * paths. */
bool cbm_cargo_is_known_dep(const CBMCargoManifest* m, const char* head);

/* Is the first dotted segment of a canonical QN (e.g. `std.path.absolute`)
 * a Rust standard-library root (std/core/alloc/proc_macro) or a declared
 * dependency? The package's own name is the project's code, never external,
 * and so is a path dependency (`x = { path = "..." }`) whose path stays
 * inside the manifest's directory (the indexed root); `path = "../other"`
 * stays external. `m` may be NULL: std roots are still recognised. */
bool cbm_cargo_qn_root_is_external(const CBMCargoManifest* m, const char* qn);

/* The same for a path written in the module `caller` (`<project>.crates.b.src.lib`):
 * also a registry dependency of the member whose directory holds the caller. */
bool cbm_cargo_qn_root_is_external_in(const CBMCargoManifest *m, const char *qn,
                                      const char *caller);

/* Sort the member dependencies for the two lookups below; after they are all
 * added, before the first lookup. */
void cbm_cargo_index_member_deps(CBMCargoManifest *m);

/* cbm_cargo_is_known_dep, and a registry dependency of the caller's member. */
bool cbm_cargo_is_known_dep_in(const CBMCargoManifest *m, const char *head, const char *caller);

/* Find a workspace member by crate name. Returns NULL if absent. */
const CBMCargoMember* cbm_cargo_find_member(const CBMCargoManifest* m,
    const char* name);

#endif /* CBM_LSP_RUST_CARGO_H */
