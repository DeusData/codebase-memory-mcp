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
 * The bundled TOML syntax tree supplies actual table and field boundaries.
 * Only Cargo metadata used for resolution is retained. */

#ifndef CBM_LSP_RUST_CARGO_H
#define CBM_LSP_RUST_CARGO_H

#include "../arena.h"
#include <stdbool.h>

#define CBM_CARGO_MAX_DEPS    256
#define CBM_CARGO_MAX_MEMBERS  64

typedef struct {
    const char* name;       /* declared dependency name */
    const char* path;       /* path = "../foo" if local, else NULL */
    const char *package_name; /* explicit package override, NULL for the dependency name */
    bool inherited;         /* workspace = true on a package dependency */
    bool workspace_catalog; /* entry in [workspace.dependencies] */
} CBMCargoDep;

typedef struct {
    const char* member_name;   /* directory name */
    const char* member_path;   /* relative path inside workspace root */
} CBMCargoMember;

typedef struct CBMCargoManifest {
    const char* package_name;    /* [package].name, NULL if missing */
    const char* package_version; /* [package].version, NULL if missing */
    const char* package_workspace; /* [package].workspace path, when explicit */
    const char* lib_path;         /* [lib].path, when explicitly overridden */
    bool is_workspace_root;      /* [workspace] section seen */
    bool parse_failed;           /* no usable metadata after a failed checked parse */

    CBMCargoDep deps[CBM_CARGO_MAX_DEPS];
    int dep_count;

    CBMCargoMember members[CBM_CARGO_MAX_MEMBERS];
    int member_count;

    const struct CBMCargoGraph *graph; /* populated once by the indexing pipeline */
} CBMCargoManifest;

typedef struct CBMCargoCrate {
    const char *directory; /* canonical repository-relative manifest directory */
    const char *qn;        /* project QN for the manifest directory */
    const char *source_qn; /* QN prefix for Rust's crate-root paths */
    const CBMCargoManifest *manifest;
} CBMCargoCrate;

/* Parse a Cargo.toml-formatted string. The output strings are
 * arena-allocated (so the caller doesn't need to keep `src` alive). */
void cbm_cargo_parse(CBMArena* arena, const char* src, int src_len,
    CBMCargoManifest* out);
/* Reports syntax, storage, and allocation failures before graph construction. */
bool cbm_cargo_parse_checked(CBMArena *arena, const char *src, int src_len,
                             CBMCargoManifest *out);

/* Convenience: does a given path-prefix look like one of the listed
 * dependency names? Used by the resolver to recognise external crate
 * paths. */
bool cbm_cargo_is_known_dep(const CBMCargoManifest* m, const char* head);

/* Find a workspace member by crate name. Returns NULL if absent. */
const CBMCargoMember* cbm_cargo_find_member(const CBMCargoManifest* m,
    const char* name);

/* The input manifests already come from inside the indexed tree. Dependency
 * paths select a manifest in this array without opening arbitrary files. */
bool cbm_cargo_build_graph(CBMArena *arena, CBMCargoManifest *root, const char *project,
                           const CBMCargoCrate *crates, int count);
const char *cbm_cargo_resolve_relative(CBMArena *arena, const char *directory,
                                       const char *path);
const CBMCargoCrate *cbm_cargo_crate_for_qn(const CBMCargoManifest *manifest, const char *qn);
const CBMCargoCrate *cbm_cargo_local_dependency(const CBMCargoManifest *manifest,
                                                const CBMCargoCrate *caller, const char *name,
                                                size_t name_len);
bool cbm_cargo_project_qn(const CBMCargoManifest *manifest, const char *qn);
bool cbm_cargo_reachable_from(const CBMCargoManifest *manifest, const CBMCargoCrate *caller,
                              const char *target_qn);
bool cbm_cargo_qn_reachable(const CBMCargoManifest *manifest, const char *caller_qn,
                            const char *target_qn);

#endif /* CBM_LSP_RUST_CARGO_H */
