
/*
 * registry.c — Function/Method/Class registry for call resolution.
 *
 * Indexes all callable symbols by qualified name and simple name.
 * Resolution uses a prioritized strategy chain:
 *   1. Import map lookup
 *   2. Same-module match
 *   3. Unique name (single candidate project-wide)
 *   4. Suffix match with import distance scoring
 */
#include "foundation/constants.h"

enum { REG_INIT_CAP = 16, REG_MIN_CANDIDATES = 3, REG_RESOLVED = 1, REG_SUFFIX_ALLOC = 2 };
/* Names with more registered definitions than this are unresolvable by name
 * alone: candidate_count_penalty already floors their confidence to ~3/count
 * (<= 0.006 at 256), so the emitted edge is noise — while the candidate walk
 * (reachability + scoring per candidate, re-done per file) is the dominant
 * resolution cost on identifier-dense repos. On the Linux kernel, 274 names
 * exceed 256 candidates ("list_head" 7188, "flags" 5520, "dev" 4374, ...) and
 * accounted for ~900 s of the 987 s usage-resolution CPU. Bail out early. */
enum { REG_MAX_CANDIDATES = 256 };
#define REG_FULL_CONF 1.0
#define REG_HALF_PENALTY 0.5

#define DEFAULT_CONFIDENCE 0.5
#include "pipeline/pipeline.h"
#include "pipeline/pipeline_internal.h"
#include "pipeline/lsp_resolve.h"
#include "cbm.h"               /* cbm_label_is_relation — the resolve-time relation veto */
#include "discover/discover.h" /* cbm_language_is_build_config */
#include "foundation/compat.h" /* CBM_TLS */
#include "foundation/hash_table.h"
#include "foundation/arena.h"
#include "foundation/log.h"
#include "foundation/dyn_array.h"
#include "foundation/mem_core.h"
#include "foundation/platform.h"
#include "helpers.h"      /* cbm_is_test_file */
#include "lsp/lsp_work.h" /* CBM_LSP_WORK: a counter in test builds only */
#include "callable_sig.h" /* cbm_qn_callable_base_len_named: overloads share the name key */
#include "yyjson/yyjson.h"

#include <ctype.h>
#include <math.h>
#include <stdio.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

/* Confidence score → human-readable band label. */
#define CONF_BAND_HIGH 0.7
#define CONF_BAND_MEDIUM 0.45
#define CONF_BAND_SPECULATIVE 0.25

const char *cbm_confidence_band(double score) {
    if (score >= CONF_BAND_HIGH) {
        return "high";
    }
    if (score >= CONF_BAND_MEDIUM) {
        return "medium";
    }
    if (score >= CONF_BAND_SPECULATIVE) {
        return "speculative";
    }
    return "";
}

/* ── Resolution confidence scores ────────────────────────────────── */
/* Strategy 1: import_map — direct import → high confidence */
#define CONF_IMPORT_MAP 0.95
#define CONF_IMPORT_MAP_SUFFIX 0.85
/* Strategy 2: same_module — same file/package → high confidence */
#define CONF_SAME_MODULE 0.90
/* Python lexical scope — a def bound in an enclosing function (LEGB) */
#define CONF_LEXICAL_SCOPE 0.95
/* Strategy 3: unique_name — only one candidate project-wide */
#define CONF_UNIQUE_NAME 0.75
/* Strategy 4: suffix_match — multiple candidates, filtered */
#define CONF_SUFFIX_MATCH 0.55
/* Fuzzy fallback: lower confidence */
#define CONF_FUZZY_SINGLE 0.40
#define CONF_FUZZY_MULTI 0.30
/* Candidate count penalty cap */
#define CANDIDATE_PENALTY_CAP 3.0

/* ── Internal types ──────────────────────────────────────────────── */

/* Array of QN strings for byName index, with each entry's test verdict beside
 * it. The verdict is the extractor's, handed to cbm_registry_add by the caller
 * that already computed it from the file path and the definition's attributes;
 * it is stored rather than derived, so every entry always has one. Field order
 * and names match CBM_DYN_ARRAY(char *) so cbm_da_push works on it. */
typedef struct {
    char **items;
    int count;
    int cap;
    uint8_t *is_test; /* the caller's verdict for items[i], one byte per entry */
    int is_test_cap;
    /* Language of the file that defined items[i] (a CBMLanguage; CBM_LANG_COUNT
     * = unknown, compatible with every caller), one byte per entry. Grown in
     * lockstep with is_test, so is_test_cap bounds it too. */
    uint8_t *lang;
    bool has_rust_type; /* one of them is a type of a Rust file */
} qn_array_t;

typedef struct {
    uint64_t defaults;
    uint8_t count;
    char selector[];
} swift_signature_t;
typedef struct swift_owner swift_owner_t;
struct swift_owner {
    const char *qn;
    const char *path;
    const char *module;
    const char *module_name;
    const char *manifest;
    const char *imports;
    bool declaration;
    swift_owner_t *primary;
    swift_owner_t *members;
    swift_owner_t *next_member;
    swift_owner_t *next_path;
    swift_owner_t *next;
};

typedef struct {
    CBMArena arena;
    const cbm_registry_t *registry;
    cbm_pkg_entries_t targets;
    CBMHashTable *by_source_root;
    CBMHashTable *by_manifest_root;
    CBMHashTable *by_target_name;
    cbm_pkg_entry_t ambiguous_target;
    CBMHashTable *by_qn;
    CBMHashTable *by_path;
    CBMHashTable *by_module_path;
    CBMHashTable *return_types;
    swift_owner_t *types;
} swift_owners_t;
_Static_assert(CBM_LANG_COUNT <= UINT8_MAX, "CBMLanguage must fit the per-entry lang byte");

/* VB.NET member-access ownership: the memoized Inherits closure of one
 * class — its own name leaf plus every base-name leaf reachable through
 * base_classes, unresolved base names included. Built once per registry by
 * cbm_registry_build_vb_base_closures, which runs before the resolve phase
 * turns the registry read-only (parallel workers share it). Each leaf
 * carries its Inherits distance from the cached class (own leaf = 0, a
 * direct base = 1, …): the VB member lookup binds the NEAREST Shadows /
 * Overrides member up the chain, so resolvers rank candidates by it. */
enum { VB_BASE_LEAF_CAP = 64, VB_BASE_LEAF_LEN = 128, VB_BASE_WALK_DEPTH = 32 };
typedef struct {
    char (*leaves)[VB_BASE_LEAF_LEN]; /* heap array, count entries */
    uint8_t *depths;                  /* Inherits distance per leaf */
    int count;
    bool truncated; /* a cap stopped the walk: users must fail open */
    /* Every base a class in the chain STATES names a class-like def in the
     * index. False when any stated base is outside the index (a framework
     * class, typically): the hierarchy cannot be read further there, so a
     * receiver of this type may name an <Extension()> by name alone
     * (review #3402: `form.ScaleClientSize` with the extension taking
     * Control, two inheritance hops above the stated Form). */
    bool bases_complete;
} vb_base_closure_t;

struct cbm_registry {
    /* Interned label strings (<=~30 distinct labels; owned here, freed in
     * _free). The exact map's VALUES point into this pool instead of one
     * strdup per registered definition (~8.5M strdups on the kernel). */
    char *label_pool[64];
    int label_pool_n;
    /* exact: qualifiedName → label string (heap-owned copies) */
    CBMHashTable *exact;

    /* byName: simpleName → qn_array_t* (heap-owned) */
    CBMHashTable *by_name;
    /* An update's graph: each name's candidates then stand in the order of
     * their files' paths (cbm_registry_keep_path_order). NULL in a full index,
     * which registers in that order. Borrowed. */
    const cbm_gbuf_t *path_order;
    CBMHashTable *swift_signatures; /* borrowed exact-map keys; owned values */
    CBMHashTable *swift_overloads;  /* base callable QN -> overloads */
    swift_owners_t *swift_owners;
    /* Definitions only typed rules reach (cbm_registry_add_typed_only): borrowed
     * exact-map keys; created on the first one. */
    CBMHashTable *typed_only;
    CBMHashTable *shared_members; /* cbm_registry_note_shared_member; keys as above */
    /* VB.NET: ASCII-folded name -> the by_name spelling it was registered
     * under (key and value owned). Filled only by VB.NET definitions and read
     * only by a VB.NET lookup that found nothing under its own spelling, so
     * no other language sees it (vb_canonical_callee). */
    CBMHashTable *vb_folded;
    /* Definitions an index file made (cbm_registry_note_stem_owner): borrowed
     * exact-map key -> owned index_owner_t. Created on the first one; read by
     * the same-module lookup under an index file's scope. */
    CBMHashTable *index_owned;
    /* A Scala companion object (CBM_SCALA_OBJECT_QN_SUFFIX) is registered: the
     * lookups that read `Owner.m` as `Owner#object.m` run only then, so every
     * registry without one resolves exactly as before. */
    bool scala_object_fences;
    CBMHashTable *scope_names;
    CBMHashTable *file_scope_defs;
    /* VB.NET: class QN -> its memoized Inherits closure (vb_base_closure_t,
     * key and value owned). NULL until cbm_registry_build_vb_base_closures
     * runs; the VB ownership walk falls back to a bounded live walk then. */
    CBMHashTable *vb_base_closures;
    /* VB.NET: "classQN|foldedMember" -> the member's declared type, for
     * Field/Property defs (key and value owned). The chain receiver marker
     * ("<chain>T.M", CBMVbCallReceiver.receiver_type) resolves through it.
     * NULL until
     * cbm_registry_build_vb_base_closures runs. */
    CBMHashTable *vb_member_types;
    /* VB.NET: extension method QN -> its first parameter's declared type
     * ("" when unstated; key and value owned). A receiver-typed call that no
     * instance member answers may still name an <Extension()> candidate
     * (review #3402). NULL until cbm_registry_build_vb_base_closures runs. */
    CBMHashTable *vb_extensions;
    /* VB.NET: folded module-global name -> its declared type (key and value
     * owned). A Module's members are implicitly Shared and visible
     * unqualified project-wide, so a bare receiver the file does not bind
     * (`p.SourceFile` with `Public p As New Project` in another file's
     * Module) types through this index (review #3402). NULL until
     * cbm_registry_build_vb_base_closures runs. */
    CBMHashTable *vb_module_globals;
};

/* ── Helpers ─────────────────────────────────────────────────────── */

/* Extract the last path segment from a QN. Returns pointer into s.
 * Recognizes both '.' (most langs) and Rust/C++ '::' separators, so a
 * scoped callee like "lib::square" yields "square" rather than the whole
 * scoped path (which never matches the by-name index). */
static const char *simple_name(const char *qn) {
    const char *dot = strrchr(qn, '.');
    const char *seg = dot ? dot + SKIP_ONE : qn;
    static const char conversion[] = "operator ";
    const char *op = strstr(seg, conversion);
    if (op && (op == seg || (op - seg >= 2 && op[-1] == ':' && op[-2] == ':'))) {
        return op;
    }
    /* Find the last "::" and, if it sits after the last '.', use the
     * segment following it. */
    const char *colons = NULL;
    for (const char *p = qn; (p = strstr(p, "::")) != NULL; p += 2) {
        colons = p;
    }
    if (colons && colons + 2 > seg) {
        seg = colons + 2;
    }
    return seg;
}

/* A Scala companion object is `<Owner>#object` (CBM_SCALA_OBJECT_QN_SUFFIX,
 * cbm.h); source spells it `Owner`. The length of a QN segment without that
 * trailing fence (unchanged when it has none). */
enum { OBJECT_FENCE_LEN = sizeof(CBM_SCALA_OBJECT_QN_SUFFIX) - 1 };
static size_t seg_len_without_object_fence(const char *seg, size_t len) {
    if (len > OBJECT_FENCE_LEN &&
        memcmp(seg + len - OBJECT_FENCE_LEN, CBM_SCALA_OBJECT_QN_SUFFIX, OBJECT_FENCE_LEN) == 0) {
        return len - OBJECT_FENCE_LEN;
    }
    return len;
}

/* Length of the object fence at `s` when one ends a segment there (followed by
 * '.' or the end of the QN), else 0. */
static size_t object_fence_at(const char *s) {
    return strncmp(s, CBM_SCALA_OBJECT_QN_SUFFIX, OBJECT_FENCE_LEN) == 0 &&
                   (s[OBJECT_FENCE_LEN] == '.' || s[OBJECT_FENCE_LEN] == '\0')
               ? OBJECT_FENCE_LEN
               : 0;
}

/* Order two QNs as if no segment carried an object fence, so the fence's '#'
 * (which sorts before '.') does not reorder a tie between unrelated
 * candidates: `Signed.abs` still precedes
 * `Signed#object.forAdditiveCommutativeGroup.abs`, as `Signed.abs` preceded
 * `Signed.forAdditiveCommutativeGroup.abs` before the fence existed. Two QNs
 * equal without their fences (`X.m`, `X#object.m`) order by fence count, the
 * class member first: a call through a value reaches instance members. */
static int qn_cmp_without_object_fence(const char *a, const char *b) {
    int fences_a = 0;
    int fences_b = 0;
    for (;;) {
        size_t fa = object_fence_at(a);
        size_t fb = object_fence_at(b);
        if (fa) {
            a += fa;
            fences_a++;
        }
        if (fb) {
            b += fb;
            fences_b++;
        }
        if (fa || fb) {
            continue;
        }
        if (*a != *b || *a == '\0') {
            break;
        }
        a++;
        b++;
    }
    if (*a != *b) {
        return (unsigned char)*a < (unsigned char)*b ? -1 : 1;
    }
    return fences_a - fences_b;
}

/* Extract everything before the last dot. Returns heap-allocated string. */

/* Count common dot-separated prefix segments. One pass over the shared prefix:
 * the same answer as measuring each segment of both strings with strchr and
 * strlen and comparing them, which walked every candidate's whole name per
 * call (the scaling lane's x3.4, waste sanitizer 2026-09-17). */
static int common_prefix_len(const char *a, const char *b) {
    if (!a || !b) {
        return 0;
    }
    int count = 0;
    size_t i = 0;
    while (a[i] != '\0' && b[i] != '\0') { /* a segment starts here in both */
        while (a[i] == b[i] && a[i] != '.' && a[i] != '\0') {
            i++;
        }
        bool a_ends = a[i] == '.' || a[i] == '\0';
        bool b_ends = b[i] == '.' || b[i] == '\0';
        if (!a_ends || !b_ends) {
            break; /* the segments differ in content or in length */
        }
        count++;
        if (a[i] == '\0' || b[i] == '\0') {
            break; /* one name stops here: no further segment to compare */
        }
        i++; /* both stand on '.': step into the next segment */
    }
    return count;
}

enum { REG_TEST_PENALTY = 1000 };

/* A directory segment that, by name alone, holds test doubles: Go's generated
 * fake clientsets and listers (pkg/client/.../fake), mock packages, and the
 * testing / testutil helper packages. Whole segments only, compared exactly. */
static bool test_double_dir_segment(const char *seg, size_t len) {
    static const char *const dirs[] = {"fake", "mock", "mocks", "testing", "testutil"};
    for (size_t i = 0; i < sizeof(dirs) / sizeof(dirs[0]); i++) {
        if (strlen(dirs[i]) == len && memcmp(seg, dirs[i], len) == 0) {
            return true;
        }
    }
    return false;
}

/* `base` is a Go file named `prefix`*.go. */
static bool go_file_with_prefix(const char *base, const char *prefix) {
    static const char go_ext[] = ".go";
    size_t blen = strlen(base);
    size_t plen = strlen(prefix);
    size_t elen = sizeof(go_ext) - SKIP_ONE;
    return blen >= plen + elen && strncmp(base, prefix, plen) == 0 &&
           strcmp(base + blen - elen, go_ext) == 0;
}

bool cbm_registry_test_double_path(const char *rel_path) {
    if (!rel_path) {
        return false;
    }
    const char *seg = rel_path;
    for (const char *slash = strchr(seg, '/'); slash; slash = strchr(seg, '/')) {
        if (test_double_dir_segment(seg, (size_t)(slash - seg))) {
            return true;
        }
        seg = slash + SKIP_ONE;
    }
    /* `seg` is the file name now. */
    return go_file_with_prefix(seg, "mock_") || go_file_with_prefix(seg, "fake_");
}

/* The stored test verdicts. index_under_name drops an entry it cannot record a
 * verdict for, so this covers every entry of a non-empty bucket. */
static const uint8_t *qn_test_flags(const qn_array_t *arr) {
    return arr->is_test;
}

/* The stored candidate languages. Both side arrays grow together and share
 * is_test_cap, and index_under_name drops an entry that does not fit both, so
 * this covers every entry of a non-empty bucket too. */
static const uint8_t *qn_lang_flags(const qn_array_t *arr) {
    return arr->lang;
}

/* Score a candidate for tiebreaking. Higher = better.
 * Layer 1: Non-test code preferred over test code (+1000)
 * Layer 2: Namespace proximity via common prefix length (+plen)
 * `is_test` is the verdict stored for this candidate at registration. */
static int candidate_score(const char *candidate_qn, const char *module_qn, bool is_test) {
    int score = 0;
    if (!is_test) {
        score += REG_TEST_PENALTY;
    }
    score += common_prefix_len(candidate_qn, module_qn);
    return score;
}

/* How plainly a candidate is something a call can target, lower = better: a
 * function or method; then any other definition (a class for a constructor
 * call, a macro, a type); then a candidate whose label is unknown; last a
 * variable or field, which a call reaches only when it holds a function. */
enum {
    REG_RANK_CALLABLE = 0,
    REG_RANK_OTHER_DEF = 1,
    REG_RANK_UNKNOWN = 2,
    REG_RANK_DATA = 3,
};

static int callable_rank(const cbm_registry_t *r, const char *qn) {
    const char *label = r ? cbm_registry_label_of(r, qn) : NULL;
    if (!label) {
        return REG_RANK_UNKNOWN;
    }
    if (strcmp(label, "Function") == 0 || strcmp(label, "Method") == 0) {
        return REG_RANK_CALLABLE;
    }
    if (strcmp(label, "Variable") == 0 || strcmp(label, "Field") == 0) {
        return REG_RANK_DATA;
    }
    return REG_RANK_OTHER_DEF;
}

/* A .NET reference assembly (`src/libraries/<Asm>/ref/<Asm>.cs`) declares an
 * assembly's public surface with `throw null` bodies in one shallow file; a
 * call that could equally mean the implementation means the implementation.
 * C# only: elsewhere a `ref` directory is an ordinary name. */
static bool csharp_reference_stub(const char *qn, uint8_t lang) {
    return lang == CBM_LANG_CSHARP && strstr(qn, ".ref.") != NULL;
}

/* Total order among candidates that tie on candidate_score. The registry's
 * by-name bucket is in registration order, which follows the file list; a
 * tie broken by bucket position made the resolved target a function of
 * that order (kernel: 632 CALLS edges differed between two indexes of the
 * same tree, `dev_name` flipping between twenty same-named struct fields
 * and unresolved, `sg_set_buf` between include/linux and tools/virtio).
 * The rule, a pure function of the candidate set (O9):
 *   1. the more plainly callable candidate (`dev_name` the function over the
 *      struct fields; Kotlin `where(...)` the method over the property);
 *   2. for C#, an implementation over a reference-assembly stub;
 *   3. the lexicographically smaller QN (include/linux over tools/virtio).
 * Nesting depth is deliberately not a criterion: "least nested wins" sent
 * django's `Model.objects.filter` to the template `Library.filter`, one
 * segment shallower than `QuerySet.filter` (2026-10-10 audit). */
static bool candidate_outranks_on_tie(const cbm_registry_t *r, const char *candidate,
                                      uint8_t candidate_lang, const char *best, uint8_t best_lang) {
    int ck = callable_rank(r, candidate);
    int bk = callable_rank(r, best);
    if (ck != bk) {
        return ck < bk;
    }
    bool cs = csharp_reference_stub(candidate, candidate_lang);
    bool bs = csharp_reference_stub(best, best_lang);
    if (cs != bs) {
        return !cs;
    }
    if (r->scala_object_fences) {
        int order = qn_cmp_without_object_fence(candidate, best);
        if (order != 0) {
            return order < 0;
        }
    }
    return strcmp(candidate, best) < 0;
}

/* Pick candidate with highest composite score (test-deprioritization + namespace
 * proximity), ties settled by candidate_outranks_on_tie. `is_test_flags` are
 * the candidates' stored test verdicts, always given: every by-name entry has
 * one, and a filtered subset carries its own copies. `lang_flags` are their
 * languages, or NULL when the caller has none. `caller_test`: the reference
 * comes from test or test-double code, which may use test code as freely as
 * real code, so no candidate takes the test penalty and proximity alone ranks
 * (kafka: a clients test's `new MockTime()` binds the clients test helper,
 * not a same-named class in a test-support module). Production references
 * keep the full penalty. */
static const char *best_by_import_distance(const cbm_registry_t *r, const char **candidates,
                                           const uint8_t *is_test_flags, const uint8_t *lang_flags,
                                           int count, const char *module_qn, bool caller_test) {
    const char *best = NULL;
    uint8_t best_lang = (uint8_t)CBM_LANG_COUNT;
    int best_score = CBM_NOT_FOUND;
    for (int i = 0; i < count; i++) {
        int score =
            candidate_score(candidates[i], module_qn, is_test_flags[i] != 0 && !caller_test);
        uint8_t lang = lang_flags ? lang_flags[i] : (uint8_t)CBM_LANG_COUNT;
        if (score > best_score ||
            (score == best_score && best &&
             candidate_outranks_on_tie(r, candidates[i], lang, best, best_lang))) {
            best_score = score;
            best = candidates[i];
            best_lang = lang;
        }
    }
    return best;
}

/* ── Per-file is_import_reachable memoization cache ───────────────
 *
 * The hot path on kubernetes spends ~50% of resolve_calls CPU in
 * is_import_reachable's O(candidates × imports × strstr) scan. The
 * SAME candidate_qn is re-evaluated dozens of times per file because
 * the same callee_name appears in multiple call sites and each lookup
 * re-checks all candidates for that name.
 *
 * Cache life-cycle is per-FILE (because import_vals changes between
 * files). resolve_file_calls calls _begin at file entry and _end at
 * file exit. Thread-local so each worker has its own cache without
 * contention. */
static CBM_TLS CBMHashTable *_reach_cache = NULL;
/* The cache's key copies live in one per-file arena, released with the cache:
 * a strdup per memoized candidate was 12.5 M malloc + free pairs on the Go
 * corpus (waste sanitizer, 2026-09-17). Keys are still copies -- the public
 * cbm_registry_is_import_reachable may be handed a caller's buffer. */
static CBM_TLS CBMArena _reach_keys;
static CBM_TLS bool _reach_keys_live = false;
/* The arena opens on the first memoized key, with a small first block that
 * doubles: opened eagerly at the 64 KB default, the per-file arenas were 1.4 GB
 * of cumulative allocation on the Go corpus, almost all of it never written
 * (waste sanitizer, 2026-09-17). */
enum { REACH_KEYS_FIRST_BLOCK = 4096 };

/* Sentinels stored as values in the cache. NULL means "not cached".
 * We need two distinct non-NULL pointers to encode true/false. */
#define REACH_CACHE_TRUE ((void *)(uintptr_t)1)
#define REACH_CACHE_FALSE ((void *)(uintptr_t)2)

void cbm_registry_reach_cache_begin(int estimated_capacity) {
    if (_reach_cache) {
        /* Defensive: caller forgot to call _end. Clear and reuse. */
        cbm_ht_clear(_reach_cache);
        if (_reach_keys_live) {
            cbm_arena_reset(&_reach_keys);
        }
        return;
    }
    if (estimated_capacity < 16)
        estimated_capacity = 16;
    _reach_cache = cbm_ht_create((uint32_t)estimated_capacity);
}

void cbm_registry_reach_cache_end(void) {
    if (!_reach_cache)
        return;
    cbm_ht_free(_reach_cache);
    _reach_cache = NULL;
    if (_reach_keys_live) {
        cbm_arena_destroy(&_reach_keys);
        _reach_keys_live = false;
    }
}

/* ── Per-file import-map prefix → module-QN hash ──────────────────
 *
 * resolve_import_map does a linear strcmp scan over the per-file
 * import list for every call (and every usage, throw, rw, def). On
 * kubernetes typical files have 20-30 imports and ~200 calls. That's
 * 4000-6000 strcmps per file × 20K files = ~80M strcmps.
 *
 * Build a hash from prefix → module_qn ONCE per file at file entry.
 * Each lookup becomes O(1). Keys and values are BORROWED from the
 * caller's import_map — they outlive the cache scope. */
static CBM_TLS CBMHashTable *_import_map_cache = NULL;

/* The names the current file's imports bind through a path that starts inside
 * the project (cbm_registry_project_names_begin). Borrowed from the caller. */
static CBM_TLS const char *const *_project_names = NULL;
static CBM_TLS int _project_name_count = 0;

void cbm_registry_project_names_begin(const char *const *names, int count) {
    _project_names = names;
    _project_name_count = names ? count : 0;
}

void cbm_registry_project_names_end(void) {
    _project_names = NULL;
    _project_name_count = 0;
}

void cbm_registry_import_map_cache_begin(const char **keys, const char **vals, int count) {
    if (_import_map_cache) {
        cbm_ht_free(_import_map_cache);
        _import_map_cache = NULL;
    }
    if (!keys || !vals || count <= 0)
        return;
    _import_map_cache = cbm_ht_create((uint32_t)count * 2u + 8u);
    if (!_import_map_cache)
        return;
    for (int i = 0; i < count; i++) {
        if (keys[i] && vals[i]) {
            cbm_ht_set(_import_map_cache, keys[i], (void *)(uintptr_t)vals[i]);
        }
    }
}

void cbm_registry_import_map_cache_end(void) {
    if (!_import_map_cache)
        return;
    /* Keys/values borrowed from caller — no free callback needed. */
    cbm_ht_free(_import_map_cache);
    _import_map_cache = NULL;
}

/* ── Per-file full-result cache for cbm_registry_resolve ──────────
 *
 * THE big one: 98.7% of resolve_calls CPU on kubernetes lives inside
 * cbm_registry_resolve's strategy chain (suffix_match iterating
 * hundreds of candidates per common name like "Get"/"Add"/"New"
 * × 1M LSP-miss calls = ~800s of work).
 *
 * Since module_qn is CONSTANT per file, the resolution for a given
 * callee_name within a file is also constant — same name resolves
 * to the same QN every time. Cache the full cbm_resolution_t result
 * keyed by callee_name; first lookup does the full chain, repeats
 * are O(1). On K8s a typical file has ~200 calls but only ~50
 * unique callee_names → ~75% hit rate → ~75% of the resolve cost
 * eliminated. */
typedef struct {
    cbm_resolution_t res;
    size_t scope_len;        /* raw and Python-scoped requests may share one file cache */
    bool skip_members;       /* a C call and a C reference to the same name share it too */
    bool calls_path;         /* a call and a reference to the same name share it too */
    bool cs_keywords;        /* a C# call and a C# reference to the same name share it too */
    bool caller_test;        /* a test and a production function of one file share it too */
    CBMLanguage file_lang;   /* the index-scope owner check reads it (index_file_made) */
    const char *caller_file; /* the index-scope node check reads it (index_answer_is_callers) */
} resolve_cache_entry_t;

static CBM_TLS CBMHashTable *_resolve_cache = NULL;

/* The calling file and its graph (cbm_registry_caller_file_begin). */
static CBM_TLS const cbm_gbuf_t *_caller_graph = NULL;
static CBM_TLS const char *_caller_file = NULL;

/* JS/TS: the names by which the calling file's imports bind a whole module, built on the
 * first question (js_import_is_module) and borrowed from the file's result. */
static CBM_TLS CBMHashTable *_js_module_names = NULL;
static CBM_TLS const CBMFileResult *_js_module_names_of = NULL;
/* And whether a name is imported straight from its target (cbm_js_imports_straight_from). */
static CBM_TLS CBMHashTable *_js_straight = NULL;
/* What the calling file's imports say of a definition (pick_imports_say), by its QN,
 * which the graph owns, and the aliases they give (alias_named_by), by the import's. */
static CBM_TLS CBMHashTable *_pick_imports = NULL;
static CBM_TLS CBMHashTable *_pick_aliases = NULL;

static void js_module_names_drop(void) {
    cbm_ht_free(_js_module_names);
    _js_module_names = NULL;
    _js_module_names_of = NULL;
}

static void js_import_answers_drop(void) {
    js_module_names_drop();
    cbm_ht_free(_js_straight);
    _js_straight = NULL;
}

static void pick_imports_drop(void) {
    cbm_ht_free(_pick_imports);
    cbm_ht_free(_pick_aliases);
    _pick_imports = NULL;
    _pick_aliases = NULL;
}

void cbm_registry_caller_file_begin(const cbm_gbuf_t *gbuf, const char *rel_path) {
    js_import_answers_drop();
    pick_imports_drop();
    _caller_graph = rel_path ? gbuf : NULL;
    _caller_file = gbuf ? rel_path : NULL;
}

void cbm_registry_caller_file_end(void) {
    js_import_answers_drop();
    pick_imports_drop();
    _caller_graph = NULL;
    _caller_file = NULL;
}

/* Whether an index-scope answer may stand: its node lies in the declared
 * calling file. Without a declaration the owner record alone decides. */
static bool index_answer_is_callers(const char *qualified_name) {
    if (!_caller_graph || !_caller_file) {
        return true;
    }
    const cbm_gbuf_node_t *node = cbm_gbuf_find_by_qn(_caller_graph, qualified_name);
    return node && node->file_path && strcmp(node->file_path, _caller_file) == 0;
}
/* Entries are malloc'd; keys are strdup'd. Both freed in _end. */

static void resolve_cache_free_entry(const char *key, void *val, void *ud) {
    (void)ud;
    free((char *)key);
    free(val);
}

void cbm_registry_resolve_cache_begin(int estimated_capacity) {
    if (_resolve_cache) {
        cbm_ht_foreach(_resolve_cache, resolve_cache_free_entry, NULL);
        cbm_ht_free(_resolve_cache);
        _resolve_cache = NULL;
    }
    if (estimated_capacity < 32)
        estimated_capacity = 32;
    _resolve_cache = cbm_ht_create((uint32_t)estimated_capacity);
}

void cbm_registry_resolve_cache_end(void) {
    if (!_resolve_cache)
        return;
    cbm_ht_foreach(_resolve_cache, resolve_cache_free_entry, NULL);
    cbm_ht_free(_resolve_cache);
    _resolve_cache = NULL;
}

/* Whether the dotted name `part` stands in `qn`. A Java or Kotlin import names
 * the declaration itself, so there it counts by whole segments: `p.Order` stands
 * in `x.p.Order.id`, not in `x.p.OrderItem.id`. In other languages the value is
 * mostly a file or a folder, and a name that only starts alike often shares the
 * module with the imported one: comparing whole segments there loses more right
 * calls than it keeps wrong ones out, in Rust above all. */
static bool import_part_of(const char *qn, const char *part, CBMLanguage lang) {
    const char *at = strstr(qn, part);
    if (lang != CBM_LANG_JAVA && lang != CBM_LANG_KOTLIN) {
        return at != NULL;
    }
    size_t len = strlen(part);
    for (; at && len > 0; at = strstr(at + SKIP_ONE, part)) {
        if ((at == qn || at[-SKIP_ONE] == '.') && (at[len] == '.' || at[len] == '\0')) {
            return true;
        }
    }
    return false;
}

/* Check if candidate's module prefix appears in import map values.
 * Uses stack buffer to avoid malloc/free per call in hot resolution loop.
 * `lang`: the language of the importing file. */
static bool import_parts_meet(const char *candidate_qn, const char *const *import_vals,
                              int import_count, CBMLanguage lang) {
    char cand_mod[CBM_SZ_512];
    const char *last = strrchr(candidate_qn, '.');
    if (last) {
        size_t len = (size_t)(last - candidate_qn);
        if (len >= sizeof(cand_mod)) {
            len = sizeof(cand_mod) - SKIP_ONE;
        }
        memcpy(cand_mod, candidate_qn, len);
        cand_mod[len] = '\0';
    } else {
        snprintf(cand_mod, sizeof(cand_mod), "%s", candidate_qn);
    }
    for (int i = 0; i < import_count; i++) {
        if (import_part_of(cand_mod, import_vals[i], lang) ||
            import_part_of(import_vals[i], cand_mod, lang)) {
            return true;
        }
    }
    return false;
}

/* import_parts_meet, kept per calling file.
 * Per-file memoization via TLS cache: repeated lookups of the same
 * candidate_qn (same name appears in many call sites) become O(1)
 * after the first computation. `lang`: the language of the importing file. */
static bool is_import_reachable(const char *candidate_qn, const char **import_vals,
                                int import_count, CBMLanguage lang) {
    if (_reach_cache) {
        void *cached = cbm_ht_get(_reach_cache, candidate_qn);
        if (cached == REACH_CACHE_TRUE)
            return true;
        if (cached == REACH_CACHE_FALSE)
            return false;
    }

    bool reachable = import_parts_meet(candidate_qn, import_vals, import_count, lang);

    if (_reach_cache) {
        if (!_reach_keys_live) {
            cbm_arena_init_sized(&_reach_keys, REACH_KEYS_FIRST_BLOCK);
            _reach_keys_live = true;
        }
        char *kdup = cbm_arena_strdup(&_reach_keys, candidate_qn);
        if (kdup) {
            cbm_ht_set(_reach_cache, kdup, reachable ? REACH_CACHE_TRUE : REACH_CACHE_FALSE);
        }
    }
    return reachable;
}

/* Scale confidence inversely with candidate count. */
static double candidate_count_penalty(double base, int count) {
    if (count <= REG_MIN_CANDIDATES) {
        return base;
    }
    return base * fmin(REG_FULL_CONF, CANDIDATE_PENALTY_CAP / (double)count);
}

static cbm_resolution_t empty_result(void) {
    cbm_resolution_t r = {0};
    return r;
}

/* ── Perl builtin guard (#459 follow-up: call-graph noise) ──────────
 * Curated subset of perlfunc core builtins. When a Perl CALL resolves
 * only by the generic short-name matcher (no LSP, no import, after the
 * same-module/name-lookup chain), a builtin name like `push`/`shift`/
 * `keys` must NOT be wired to a project sub that merely shares the name
 * — that is virtually always a false positive. A genuine intra-project
 * call is resolved by earlier (LSP/textual) stages before this guard.
 * MUST stay sorted ASCII-ascending for bsearch. */
static const char *const PERL_BUILTINS[] = {
    "abs",       "atan2",   "binmode", "bless",     "caller",   "chdir",    "chmod",   "chomp",
    "chop",      "chown",   "chr",     "chroot",    "close",    "closedir", "cos",     "defined",
    "delete",    "die",     "do",      "each",      "eof",      "eval",     "exec",    "exists",
    "exit",      "fork",    "gmtime",  "goto",      "grep",     "hex",      "index",   "int",
    "join",      "keys",    "last",    "lc",        "lcfirst",  "length",   "local",   "localtime",
    "log",       "lstat",   "map",     "mkdir",     "my",       "next",     "oct",     "open",
    "opendir",   "ord",     "our",     "pop",       "pos",      "print",    "printf",  "push",
    "quotemeta", "rand",    "read",    "readdir",   "readline", "redo",     "ref",     "rename",
    "require",   "return",  "reverse", "rindex",    "rmdir",    "say",      "scalar",  "seek",
    "shift",     "sin",     "sleep",   "sort",      "splice",   "split",    "sprintf", "sqrt",
    "srand",     "stat",    "substr",  "system",    "time",     "uc",       "ucfirst", "undef",
    "unlink",    "unshift", "values",  "wantarray", "warn",     "write",
};

static int perl_builtin_cmp(const void *key, const void *elem) {
    return strcmp((const char *)key, *(const char *const *)elem);
}

/* True if `name` is one of the curated Perl core builtins. Used to suppress
 * generic-resolver CALLS edges from Perl builtin invocations to project subs
 * that happen to share the builtin's name. Perl-scoped: callers gate on the
 * file language so no other language's resolution is affected. */
bool cbm_perl_is_builtin(const char *name) {
    if (!name || !name[0]) {
        return false;
    }
    return bsearch(name, PERL_BUILTINS, sizeof(PERL_BUILTINS) / sizeof(PERL_BUILTINS[0]),
                   sizeof(PERL_BUILTINS[0]), perl_builtin_cmp) != NULL;
}

/* Decide whether a *resolved* Perl call edge is generic-resolver noise that
 * should be suppressed (#476). Returns true only for Perl, only for a builtin
 * invocation or a method call, and only when the registry landed the match via
 * a WEAK short-name strategy. High-confidence import/same-module strategies
 * (same_module, import_map, import_map_suffix) are KEPT so a genuine same-file
 * or imported call to a builtin-named sub still resolves — only the weak
 * short-name guesses (suffix_match, unique_name) are dropped. `strategy` is the
 * cbm_resolution_t.strategy of a non-empty match;
 * NULL/empty (no match) returns false. Pure + side-effect-free so the
 * suppression contract is unit-testable without a full pipeline. */
bool cbm_perl_suppress_generic_match(bool is_perl, bool is_method, const char *callee_name,
                                     const char *strategy) {
    if (!is_perl) {
        return false;
    }
    if (!(is_method || cbm_perl_is_builtin(callee_name))) {
        return false;
    }
    if (!strategy || !strategy[0]) {
        return false;
    }
    if (strcmp(strategy, "same_module") == 0 || strcmp(strategy, "import_map") == 0 ||
        strcmp(strategy, "import_map_suffix") == 0) {
        return false; /* high-confidence import/same-module match — keep the genuine edge */
    }
    return true; /* weak short-name match (suffix_match / unique_name / …) → drop */
}

/* Dynamic-language analogue of the Perl guard above (#592/#606/#1276
 * direction; precedent #477). A member call `x.foo()` reaches the weak textual
 * cascade ONLY when the language's LSP could not resolve the receiver type —
 * type-resolved calls win via lsp_* strategies before the registry runs.
 * Binding such a call to a project symbol by a weak short-name strategy
 * fabricates a CALLS edge (`re.test()` -> SalesforceRestClient.test,
 * `accelerator.print()` -> MockAccelerator.print). Drop ONLY the weak
 * strategies; keep import/same-module/qualified-tail matches and every lsp_*
 * strategy. Uses an EXPLICIT drop-list (not keep-list + default-drop) because
 * the parallel resolver runs lsp_* strategies through the same guard variable —
 * a default-drop would silently kill lsp_ts_method. Pure + side-effect-free so
 * the contract is unit-testable without a full pipeline.
 *
 * `enabled` is the CALLER's per-language gate, deliberately kept OUT of this
 * helper: the guard applies only to the language set each call site enumerates
 * (today Python plus the JS/TS family including ArkTS). Widening it is a
 * per-language decision made at the call sites in pass_calls.c and
 * pass_parallel.c, which MUST stay in lockstep — a gate added to only one of
 * them diverges the sequential and parallel resolvers. */
/* The weak short-name strategies that actually reach the call-resolution
 * guards: the registry's suffix_match / unique_name and the receiver-name
 * pick's field_type_hint. "fuzzy" is listed as defensive insurance only —
 * cbm_registry_fuzzy_resolve is not wired into the sequential/parallel resolvers
 * today, so it never reaches these helpers, but naming it keeps a future wiring
 * from silently reintroducing the noise. Everything else — same_module /
 * import_map / import_map_suffix / qualified_suffix / callee_suffix /
 * service_pattern / lsp_* — is a receiver- or import-aware match and is KEPT.
 *
 * Shared by BOTH weak-call guards below so the drop-list exists exactly once: a
 * list that drifted between the member guard and the local-binding guard would
 * make the two disagree about what "weak" means. */
static bool weak_short_name_strategy(const char *strategy) {
    if (!strategy || !strategy[0]) {
        return false;
    }
    return strcmp(strategy, "suffix_match") == 0 || strcmp(strategy, "unique_name") == 0 ||
           strcmp(strategy, "field_type_hint") == 0 || strcmp(strategy, "fuzzy") == 0;
}

/* Both resolvers set aside an LSP answer that names the calling definition
 * itself, so that an import can still bind a same-named callee in another
 * module (#3484: `launchd::status()` called from a `status()` of its own). But
 * such an answer is usually right: a recursive call, or an overload calling
 * another overload, which the graph keeps as one node. The name chain's answer
 * may then replace it only when something besides the bare name explains it:
 * an import (import_map, import_map_suffix), a qualified path
 * (qualified_suffix, php_psr4, php_namespace_path), the language's scope rules
 * (lexical_scope) or the receiver's declared type (vb_receiver_type,
 * vb_receiver_member, vb_extension, vb_self_member). A callee written as a
 * path (`launchd::status`, `meilisearch_types::document_formats::read_json`)
 * names its module or type too, whatever strategy found it, except when the
 * path starts at `Self`: `Self::area()` is the caller's own type, a delegation
 * to another of its methods or the recursion itself. A pick by name alone
 * would bind the recursion or the delegation to some other class's method
 * with that name: the weak strategies above, and same_module, which here
 * finds another class of the caller's own file (one header full of matchers,
 * each with a MatchAndExplain). Then the LSP answer stands. */
bool cbm_registry_self_target_fallback_explained(const char *strategy, const char *callee_name) {
    if (!strategy || !strategy[0]) {
        return false;
    }
    if (!weak_short_name_strategy(strategy) && strcmp(strategy, "same_module") != 0) {
        return true;
    }
    return callee_name && strstr(callee_name, "::") != NULL &&
           strncmp(callee_name, "Self::", sizeof("Self::") - 1) != 0;
}

bool cbm_suppress_weak_member_match(bool enabled, bool is_method, const char *strategy) {
    if (!enabled || !is_method) {
        return false;
    }
    return weak_short_name_strategy(strategy);
}

/* F# has no type-aware member resolution, and every type member is a Method:
 * `x.ToString()` on an int would bind some project type's
 * `override this.ToString()` by name alone, and `xs.Add 1` on a List some
 * project type's `member this.Add`. A member call named like a member every
 * .NET value has, or like a standard collection, delegate or writer member
 * (Add, Remove, GetEnumerator, Invoke, Write: not one right guess among 70 in
 * F# projects), is not bound by a short-name guess. Contains keeps its guess:
 * most of those are right. */
bool cbm_fsharp_suppress_dotnet_member(bool enabled, const char *callee_name,
                                       const char *strategy) {
    static const char *const members[] = {
        "ToString",      "Equals",   "GetHashCode",     "Dispose", "GetType",
        "CompareTo",     "Finalize", "MemberwiseClone", "Add",     "Remove",
        "GetEnumerator", "Invoke",   "Write",
    };
    const char *dot = enabled && callee_name ? strrchr(callee_name, '.') : NULL;
    if (!dot || !weak_short_name_strategy(strategy)) {
        return false;
    }
    for (size_t i = 0; i < sizeof(members) / sizeof(members[0]); i++) {
        if (strcmp(dot + 1, members[i]) == 0) {
            return true;
        }
    }
    return false;
}

/* The name that ends at `end`: its length. */
static size_t name_before(const char *start, const char *end) {
    const char *at = end;
    while (at > start && (isalnum((unsigned char)at[-1]) || at[-1] == '_')) {
        at--;
    }
    return (size_t)(end - at);
}

/* The name `T` that a path `a::T::f` leads through: where it ends, NULL without a path, as
 * in `f` and `x.f`. Its length is 0 where a type is written out (`Vec<u8>::f`). */
static const char *path_through(const char *callee, size_t *len) {
    const char *end = callee ? simple_name(callee) : NULL;
    if (!end || end == callee || end[-1] != ':') {
        return NULL;
    }
    while (end > callee && end[-1] == ':') {
        end--;
    }
    *len = name_before(callee, end);
    return end;
}

static bool names_rust_type(const cbm_registry_t *r, const char *name, size_t len) {
    char key[CBM_SZ_256];
    if (len == 0 || len >= sizeof(key)) {
        return false;
    }
    memcpy(key, name, len);
    key[len] = '\0';
    const qn_array_t *named = cbm_ht_get(r->by_name, key);
    return named && named->has_rust_type;
}

/* Whether the path `m::T::f` can lead to the method `method_qn` through a type `T` that is
 * named like a module: the method's owner has the name (also a type without a node, of a
 * dependency or written by a macro, as in `impl Ext for timeval`), or a type of the project
 * has it (an alias of the owner). */
static bool path_meets_method(const cbm_registry_t *r, const char *callee, const char *method_qn) {
    size_t len = 0;
    const char *end = path_through(callee, &len);
    const char *owner_end = strrchr(method_qn, '.');
    if (!end || len == 0 || !owner_end) {
        return false;
    }
    bool owner =
        name_before(method_qn, owner_end) == len && strncmp(owner_end - len, end - len, len) == 0;
    return owner || names_rust_type(r, end - len, len);
}

/* Whether the path `a::M::f` can lead to the function `function_qn` through a module `M`
 * that is named like a type: it starts in this crate, or one of its names is one of the
 * function's own path. A module inside a file has no part in that path, so `M` need not be
 * there itself. Where a type has the name `M` too, only a name in upper case tells:
 * `store::Store::f()` is no function of store. */
static bool path_meets_function(const cbm_registry_t *r, const char *callee,
                                const char *function_qn) {
    size_t through = 0;
    const char *leaf = path_through(callee, &through);
    const char *qn_end = strrchr(function_qn, '.');
    if (!leaf || through == 0 || !qn_end) {
        return false;
    }
    bool type = names_rust_type(r, leaf - through, through);
    for (const char *at = callee; at < leaf;) {
        size_t len = 0;
        while (isalnum((unsigned char)at[len]) || at[len] == '_') {
            len++;
        }
        if (len == 0) {
            at++;
            continue;
        }
        if (!type && ((len == 5 && strncmp(at, "crate", len) == 0) ||
                      (len == 5 && strncmp(at, "super", len) == 0) ||
                      (len == 4 && strncmp(at, "self", len) == 0))) {
            return true;
        }
        for (const char *seg = function_qn;
             seg < qn_end && (!type || isupper((unsigned char)*at));) {
            size_t seg_len = strcspn(seg, ".");
            if (seg_len == len && strncmp(seg, at, len) == 0) {
                return true;
            }
            seg += seg_len + SKIP_ONE;
        }
        at += len;
    }
    return false;
}

/* In PHP `count($xs)` never calls a method named count, and `$x->render()` never a
 * function render. The name chain knows no such border, so its answer of the other
 * kind is refused, whatever step found it. A veto, never a re-pick: the call stays
 * unresolved.
 *
 * Only a member's label refuses `f()`. A variable, a class and a function of one name
 * at the top level of one file share a QN, and the registry holds one label for the
 * three, so those labels decide nothing. A member's QN holds its class too; a function
 * shares it only where a file a/X.php stands beside a file a.php with a class X.
 *
 * A path in Rust is read as one through a module or a type by lower and upper case. The
 * project can say otherwise: `raw_db::open()` is a method where raw_db is a type, and
 * `Gpu::Queue::submit()` a function where the function is in Gpu. Not seen, and refused:
 * a type that a `use` renames to lower case, a module that one renames to upper case, and
 * an upper-case module inside a file whose own path has no name of the call's. */
bool cbm_call_names_other_kind(const cbm_registry_t *r, const CBMCall *call,
                               const char *target_qn) {
    const char *label =
        call->call_form == CBM_CALL_FORM_OTHER ? NULL : cbm_registry_label_of(r, target_qn);
    if (!label) {
        return false;
    }
    bool function = strcmp(label, "Function") == 0;
    switch (call->call_form) {
    case CBM_CALL_FORM_FUNCTION:
        if (strcmp(label, "Method") != 0) {
            return strcmp(label, "Field") == 0;
        }
        return !path_meets_method(r, call->callee_name, target_qn);
    case CBM_CALL_FORM_MEMBER:
        if (!function) {
            return strcmp(label, "Field") == 0;
        }
        return !path_meets_function(r, call->callee_name, target_qn);
    default:
        return function;
    }
}

/* ── Python builtin-type members ─────────────────────────────────────────
 * Methods of Python's builtin types (str, bytes, list, dict, set, file objects)
 * plus the builtin functions that appear as attribute calls. Like PERL_BUILTINS
 * this is a fact about the LANGUAGE, not about corpus fashion: a member call
 * whose name is a builtin's own method — `parts.extend(...)`, `line.strip()`,
 * `d.items()` — is that builtin's method whenever the receiver is untyped, so a
 * project symbol that merely shares the spelling must not bind. MUST stay
 * sorted ASCII-ascending for bsearch. */
static const char *const PYTHON_BUILTIN_MEMBERS[] = {
    "add",        "append",       "capitalize",
    "casefold",   "center",       "clear",
    "close",      "copy",         "count",
    "decode",     "difference",   "discard",
    "encode",     "endswith",     "expandtabs",
    "extend",     "fileno",       "find",
    "flush",      "format",       "get",
    "index",      "insert",       "intersection",
    "isalnum",    "isalpha",      "isdecimal",
    "isdigit",    "isidentifier", "islower",
    "isnumeric",  "isprintable",  "isspace",
    "istitle",    "isupper",      "issubset",
    "issuperset", "items",        "join",
    "keys",       "ljust",        "lower",
    "lstrip",     "partition",    "pop",
    "popitem",    "print",        "read",
    "readable",   "readline",     "readlines",
    "remove",     "replace",      "reverse",
    "rfind",      "rindex",       "rjust",
    "rpartition", "rsplit",       "rstrip",
    "seek",       "setdefault",   "sort",
    "split",      "splitlines",   "startswith",
    "strip",      "swapcase",     "symmetric_difference",
    "tell",       "title",        "truncate",
    "union",      "update",       "upper",
    "values",     "writable",     "write",
    "writelines", "zfill",
};

static int python_builtin_member_cmp(const void *key, const void *elem) {
    return strcmp((const char *)key, *(const char *const *)elem);
}

bool cbm_python_is_builtin_member(const char *name) {
    if (!name || !name[0]) {
        return false;
    }
    return bsearch(name, PYTHON_BUILTIN_MEMBERS,
                   sizeof(PYTHON_BUILTIN_MEMBERS) / sizeof(PYTHON_BUILTIN_MEMBERS[0]),
                   sizeof(PYTHON_BUILTIN_MEMBERS[0]), python_builtin_member_cmp) != NULL;
}

/* The member guard's one exemption. A Python member call whose receiver could
 * not be typed still carries real evidence when three facts line up: the callee
 * name has exactly ONE definition in the whole project (strategy unique_name),
 * the receiver is an attribute chain rooted at self/cls — an object the class
 * owns, not a parameter handed in — and the name is not a builtin type's own
 * method. `self.compiler.apply_converters()` names the only apply_converters in
 * django and nothing else it could mean exists. Measured on django/django
 * (v0.10.8 → v0.11.0 A/B, 2026-09-16): the unconditional guard dropped 800 such
 * self-rooted edges, every sampled one a real call in the source. A bare
 * parameter receiver (`accelerator.backward()`, #1276's own case) carries no
 * ownership evidence and stays suppressed, as does every builtin-member name
 * (`self.parts.extend()`). Python only: the JS/TS family keeps the TS-LSP trade
 * recorded in the resolution probe. Pure; unit-tested in test_registry.c. */
bool cbm_weak_member_unique_name_exempt(bool is_python, bool receiver_is_self_attribute,
                                        const char *callee_name, const char *strategy) {
    if (!is_python || !receiver_is_self_attribute) {
        return false;
    }
    if (!strategy || strcmp(strategy, "unique_name") != 0) {
        return false;
    }
    if (!callee_name || !callee_name[0]) {
        return false;
    }
    return !cbm_python_is_builtin_member(simple_name(callee_name));
}

/* Bare-call counterpart of the member guard above. A Python call `foo()` whose
 * callee identifier is bound as a parameter of an enclosing scope cannot be the
 * module-level `foo`: the parameter shadows it for the whole body. Binding such
 * a call to a project Function/Method by a weak short-name strategy fabricates
 * the edge by construction (`def _run_with_heavy_slot(run): run()` ->
 * SatoriLive.run).
 *
 * This is deliberately NOT keyed on the callee's spelling. A list of
 * "generic-looking" names (get / run / execute) asserts that certain spellings
 * are usually noise, which is a claim about corpus fashion rather than about
 * what the resolver knew — and it ages invisibly, because nothing fails when the
 * distribution shifts, the graph just quietly loses different edges. A parameter
 * binding is a fact about THIS file's scope, decidable outright.
 *
 * `enabled` is the caller's per-language gate. Both call sites, in
 * pass_calls.c and pass_parallel.c, take it from
 * cbm_weak_local_binding_guard_lang (just below), so the sequential and
 * parallel resolvers cannot diverge. Pure; unit-tested in test_registry.c. */
bool cbm_suppress_weak_local_binding_call(bool enabled, bool callee_is_locally_bound,
                                          const char *strategy) {
    if (!enabled || !callee_is_locally_bound) {
        return false;
    }
    return weak_short_name_strategy(strategy);
}

/* The languages whose CBMCall.callee_is_locally_bound this guard reads: Python
 * for a parameter (#1912), and the JS family for a parameter or a local that
 * names no definition (`const submit = useCallback(...)`, an array-pattern
 * element; #1355). Dart sets the flag too, for its site hook (site_bind.c),
 * not for this guard. One list for both resolvers. */
bool cbm_weak_local_binding_guard_lang(CBMLanguage lang) {
    return lang == CBM_LANG_PYTHON || lang == CBM_LANG_JAVASCRIPT || lang == CBM_LANG_TYPESCRIPT ||
           lang == CBM_LANG_TSX || lang == CBM_LANG_ARKTS;
}

/* `level(i)` where a local or a parameter binds `level`, in a language that
 * indexes with parentheses: an element read. No strategy can make it a call, so
 * unlike the guard above this one does not ask how the target was found. */
bool cbm_suppress_paren_index_call(CBMLanguage lang, bool callee_is_locally_bound) {
    return callee_is_locally_bound && cbm_lang_indexes_with_parens(lang);
}

/* A module specifier that names a path inside the indexed tree ("./x", "../x",
 * "/abs/x", and on Windows "C:\x", "C:/x", "\\server\share\x") rather than an
 * external package. Package specifiers are everything else — "drizzle-orm",
 * "rxjs/operators", "@scope/pkg". Windows paths must count as in-tree here:
 * pr-smoke runs this pipeline on Windows, and misclassifying a drive-letter or
 * UNC specifier as "external" is exactly the false-external edge this guard
 * exists to prevent (#1355). */
static bool specifier_is_relative(const char *module_path) {
    if (!module_path || !module_path[0]) {
        return false;
    }
    if (module_path[0] == '.' || module_path[0] == '/') {
        return true;
    }
    /* UNC share: \\server\share\... */
    if (module_path[0] == '\\' && module_path[1] == '\\') {
        return true;
    }
    /* Drive-letter absolute path: C:\repo\... or C:/repo/... */
    if (isalpha((unsigned char)module_path[0]) && module_path[1] == ':' &&
        (module_path[2] == '\\' || module_path[2] == '/')) {
        return true;
    }
    return false;
}

/* True when the specifier names a package that the indexed tree DECLARES —
 * a workspace sibling, not a third-party dependency. `indexed_packages` is the
 * pipeline's package map, keyed by the `name` of every manifest found in the
 * tree (package.json, go.mod, Cargo.toml, ...), so a pnpm/npm/cargo workspace
 * registers each of its own packages here.
 *
 * The key is the bare package name, so a subpath specifier is walked back one
 * slash at a time: "drizzle-orm/pg-core" -> "drizzle-orm". Scoped names keep
 * their leading segment ("@scope/pkg/sub" -> "@scope/pkg" -> "@scope").
 *
 * Deliberately a NAME test, not a resolution test. A workspace package usually
 * points `main`/`module` at a build artifact ("./index.cjs") that is not
 * checked in, so asking whether the entry file exists in the graph answers
 * "no" for exactly the monorepos this has to protect. Whether the tree claims
 * the name is decidable from the manifest alone. */
static bool specifier_names_indexed_package(const CBMHashTable *indexed_packages,
                                            const char *module_path) {
    if (!indexed_packages || !module_path || !module_path[0]) {
        return false;
    }
    if (cbm_ht_has(indexed_packages, module_path)) {
        return true;
    }
    char buf[CBM_SZ_512];
    if (strlen(module_path) >= sizeof(buf)) {
        return false;
    }
    snprintf(buf, sizeof(buf), "%s", module_path);
    for (char *slash = strrchr(buf, '/'); slash != NULL; slash = strrchr(buf, '/')) {
        *slash = '\0';
        if (cbm_ht_has(indexed_packages, buf)) {
            return true;
        }
    }
    return false;
}

/* True when the specifier is a package PATH the indexed tree itself DECLARES.
 * `declared_packages` is the pipeline's namespace map, keyed by the
 * dot-normalized `package` / `namespace` / `use` declaration of every indexed
 * file (cbm_pipeline_namespace_map_build), so this is the JVM/CLR/PHP
 * counterpart of the manifest-name test above: those languages have no
 * specifier shape that separates in-tree from third-party, and their manifests
 * (pom.xml, build.gradle) name artifacts, not packages.
 *
 * A package-path specifier names a member inside a package, so the trailing
 * segment is walked off one at a time, exactly like the namespace-map lookup in
 * cbm_pipeline_resolve_import_node: `org.jetbrains.exposed.v1.tests.shared
 * .assertEquals` -> `org.jetbrains.exposed.v1.tests.shared`, which Exposed's
 * own Assert.kt declares, so the call keeps its edge. `java.net.URL` walks to
 * `java.net` then `java`, which no project file declares, so it stays external
 * and the guard still cuts its bind to an in-tree `URL` class.
 *
 * Separator normalization mirrors the map builder's: PHP writes `\`, some
 * grammars `::` or `/`. NULL disables the check. */
static bool specifier_names_declared_package(const CBMHashTable *declared_packages,
                                             const char *module_path) {
    if (!declared_packages || !module_path || !module_path[0]) {
        return false;
    }
    char buf[CBM_SZ_512];
    if (strlen(module_path) >= sizeof(buf)) {
        return false;
    }
    snprintf(buf, sizeof(buf), "%s", module_path);
    char *brace = strchr(buf, '{');
    if (brace) {
        *brace = '\0'; /* grouped import — the prefix is the package */
    }
    char *alias = strstr(buf, " as ");
    if (alias) {
        *alias = '\0';
    }
    for (char *p = buf; *p; p++) {
        if (*p == '\\' || *p == ':' || *p == '/') {
            *p = '.';
        }
    }
    /* Collapse the empty segments "::" just produced, then strip glob/
     * separator noise off the tail. */
    for (;;) {
        char *dd = strstr(buf, "..");
        if (!dd) {
            break;
        }
        memmove(dd, dd + 1, strlen(dd + 1) + 1);
    }
    size_t len = strlen(buf);
    while (len > 0 && (buf[len - 1] == '*' || buf[len - 1] == '.' || buf[len - 1] == ' ')) {
        buf[--len] = '\0';
    }
    if (buf[0] == '\0') {
        return false;
    }
    if (cbm_ht_has(declared_packages, buf)) {
        return true;
    }
    /* The walk has no floor, and that is a deliberate false-NEGATIVE: once the
     * tree declares `com.example`, EVERY specifier under `com.example.**` reads
     * as in-tree, including a third-party library that happens to publish under
     * a declared prefix. Such a call keeps the same-name fallback it has on
     * main, so the cost is a fabricated edge this guard could have removed —
     * never a real edge lost. Stopping earlier would need a rule for where a
     * package path ends and a type begins, and getting that wrong fails the
     * other way. Pinned by external_import_shadow_declared_prefix_is_permissive
     * in test_registry.c. */
    for (char *dot = strrchr(buf, '.'); dot != NULL; dot = strrchr(buf, '.')) {
        *dot = '\0';
        if (cbm_ht_has(declared_packages, buf)) {
            return true;
        }
    }
    return false;
}

static bool import_map_binds(const char **import_map_keys, int import_map_count,
                             const char *local_name) {
    if (!import_map_keys || import_map_count <= 0) {
        return false;
    }
    for (int i = 0; i < import_map_count; i++) {
        if (import_map_keys[i] && strcmp(import_map_keys[i], local_name) == 0) {
            return true;
        }
    }
    return false;
}

/* #1355: a bare call whose name the calling file binds to an EXTERNAL package
 * import must not fall back to a project-wide same-name guess.
 *
 * `import { eq } from "drizzle-orm"` binds `eq` in this file's scope. When the
 * package is not part of the indexed tree it materializes no IMPORTS edge, so
 * the import map has no entry, strategies 1-2 miss, and strategy 3/4 attach
 * `eq(users.id, id)` to whatever project symbol happens to share the simple
 * name — a CALLS edge into an unrelated local helper. The explicit import
 * statement is positive evidence, taken from the caller's own source, that the
 * identifier does NOT denote that symbol.
 *
 * Fires only when ALL of:
 *   - the callee is a BARE identifier: member (`x.foo()`) and package/namespace
 *     qualified callees are the receiver-aware guards' business, not this one;
 *   - the match came from a project-wide guess (suffix_match / unique_name;
 *     field_type_hint / fuzzy listed for the same defensive reason as the TS/JS
 *     guard) — every import-, receiver- or module-aware strategy is KEPT;
 *   - the file imports that exact local name from a NON-RELATIVE specifier;
 *   - no import-map key binds the name, i.e. that import resolved to nothing in
 *     the graph. A name the map does bind already had its chance at strategy 1
 *     and is import-aware by construction.
 *
 * Relative specifiers are deliberately excluded: they name a path inside the
 * indexed tree, so a missing IMPORTS edge is an in-project resolution gap and
 * the same-name fallback can still be right. A name imported from both a
 * relative and a package specifier keeps the edge — the relative binding wins
 * the tie explicitly, so the outcome does not depend on import order.
 *
 * `indexed_packages` extends that same reasoning to workspace monorepos, where
 * a BARE specifier also names in-tree code: `import { eq } from "drizzle-orm"`
 * inside the drizzle-orm repository is a sibling package, not a dependency. A
 * specifier the tree's own manifests claim is treated exactly like a relative
 * one. NULL disables the check and restores the specifier-shape-only contract.
 *
 * `declared_packages` closes the same hole for the package-path languages,
 * where NO specifier shape says in-tree: `import
 * org.jetbrains.exposed.v1.tests.shared.assertEquals` is spelled exactly like
 * `import kotlin.test.assertEquals`, and only the tree's own `package`
 * declarations tell them apart. It is permissive by construction — any
 * specifier UNDER a declared package prefix counts as in-tree, see the note on
 * the walk — so it can leave a fabricated edge in place, never remove a real
 * one. NULL disables the check.
 *
 * Pure + side-effect-free so the contract is unit-testable without a pipeline. */
bool cbm_suppress_external_import_shadow(const char *callee_name, const char *strategy,
                                         const CBMImportArray *file_imports,
                                         const char **import_map_keys, int import_map_count,
                                         const CBMHashTable *indexed_packages,
                                         const CBMHashTable *declared_packages) {
    if (!callee_name || !callee_name[0] || !strategy || !strategy[0]) {
        return false;
    }
    if (strcmp(strategy, "suffix_match") != 0 && strcmp(strategy, "unique_name") != 0 &&
        strcmp(strategy, "field_type_hint") != 0 && strcmp(strategy, "fuzzy") != 0) {
        return false;
    }
    if (strchr(callee_name, '.') != NULL || strstr(callee_name, "::") != NULL) {
        return false;
    }
    if (!file_imports || file_imports->count <= 0) {
        return false;
    }
    if (import_map_binds(import_map_keys, import_map_count, callee_name)) {
        return false;
    }
    bool external_binding = false;
    for (int i = 0; i < file_imports->count; i++) {
        const CBMImport *imp = &file_imports->items[i];
        if (!imp->local_name || !imp->module_path || strcmp(imp->local_name, callee_name) != 0) {
            continue;
        }
        if (imp->function_scope) {
            continue; /* a def's own import never enters the file-wide import map */
        }
        if (specifier_is_relative(imp->module_path) ||
            specifier_names_indexed_package(indexed_packages, imp->module_path) ||
            specifier_names_declared_package(declared_packages, imp->module_path)) {
            return false; /* an in-tree binding for this name — never suppress */
        }
        external_binding = true;
    }
    return external_binding;
}

const char *cbm_go_external_import_path(const char *package, const CBMImportArray *file_imports,
                                        const char **import_map_keys, int import_map_count,
                                        const CBMHashTable *indexed_packages) {
    if (!package || !package[0] || !indexed_packages) {
        return NULL;
    }
    const char *path = package;
    for (int i = 0; file_imports && i < file_imports->count; i++) {
        const CBMImport *imp = &file_imports->items[i];
        if (!imp->local_name || !imp->module_path ||
            (strcmp(imp->local_name, package) != 0 && strcmp(imp->module_path, package) != 0)) {
            continue;
        }
        if (import_map_binds(import_map_keys, import_map_count, imp->local_name)) {
            return NULL;
        }
        path = imp->module_path;
        break;
    }
    return specifier_names_indexed_package(indexed_packages, path) ? NULL : path;
}

bool cbm_go_suppress_weak_method_match(bool is_go, bool is_method, const char *strategy,
                                       double confidence) {
    /* Go analog of the TS/JS guard above, same failure class: a selector call
     * whose receiver the Go LSP could not type reaches the registry and a bare
     * short-name strategy binds it to an arbitrary same-named project symbol
     * (`f.Close()` on an os.File -> a project `Close`, suffix_match over 15
     * candidates). Built on the shared drop-list so "weak" means one thing
     * for every guard; Go narrows it in one place only (unique_name below).
     * field_type_hint stays weak: it is a guess by the receiver's NAME, not
     * a declared-type lookup (cbm_registry_receiver_name_lang leaves Go out; a typed field call
     * such as lrp_go_s8's `s.repo.Find()` resolves through the Go LSP). */
    if (!is_go || !is_method || !weak_short_name_strategy(strategy)) {
        return false;
    }
    if (strcmp(strategy, "unique_name") != 0) {
        return true; /* suffix_match, field_type_hint, fuzzy */
    }
    /* unique_name is dropped only when PENALIZED: resolve_name_lookup scales
     * CONF_UNIQUE_NAME by DEFAULT_CONFIDENCE exactly when the lone candidate
     * is not reachable through the caller's imports — the stdlib/vendor
     * hijack shape (`io.Copy` -> a project `Copy`). An unpenalized
     * unique_name target sits inside the caller's import closure (or the
     * file has no imports, e.g. a same-package call) and must be kept —
     * dropping it kills genuinely-typed lone-candidate calls that never
     * enter the field-type-hint upgrade (candidate_count == 1). */
    return confidence < CONF_UNIQUE_NAME;
}

bool cbm_go_suppress_bare_init_bind(bool is_go, bool is_member, const char *name,
                                    const char *strategy, const char *target_label) {
    /* The Go spec gives `init` no binding in the package block: the
     * identifier declares init functions and nothing else, and "init
     * functions cannot be referred to from anywhere in a program". A method
     * or a field named init is reached only through a selector (`x.init()`,
     * `e.init`), which arrives here as is_member and is left alone. So a
     * BARE `init` is always a local name: a closure (`init :=
     * func(ctx) {...}; init(ctx)`, 22 kubernetes e2e storage suites), a
     * parameter (`func sum(init func() ref.Val)`), or the `package init`
     * clause of a directory named init. None of them is a project node.
     *
     * Every Go Function named init is a package init (no other package-level
     * `init` can be declared), so that target is refused for every registry
     * strategy. Before #1915 the flat QN made same_module bind the bare name
     * to its own package's init; after it, the per-file QN misses there and
     * the name fallback binds unrelated init methods instead. A Method or
     * Field namesake is refused when only the name found it (the shared weak
     * drop-list), which is how every such edge was minted. lsp_* answers are
     * untouched: the sequential resolver emits them before its registry
     * guards run, so refusing one here would split the two resolvers.
     *
     * Go-gated: elsewhere `init` is an ordinary name. A bare `init()` in a
     * Java, C#, C++, Kotlin or Ruby method calls the class's own method, and
     * a C, Python or JS `init` function is called by its bare name. */
    if (!is_go || is_member || !name || strcmp(name, "init") != 0 || !target_label) {
        return false;
    }
    if (strategy && strncmp(strategy, "lsp_", strlen("lsp_")) == 0) {
        return false;
    }
    if (strcmp(target_label, "Function") == 0) {
        return true;
    }
    if (strcmp(target_label, "Method") == 0 || strcmp(target_label, "Field") == 0) {
        return weak_short_name_strategy(strategy);
    }
    return false;
}

static bool go_is_test_file_path(const char *path) {
    if (!path) {
        return false;
    }
    const size_t suffix_len = strlen("_test.go");
    size_t len = strlen(path);
    return len >= suffix_len && strcmp(path + len - suffix_len, "_test.go") == 0;
}

bool cbm_go_suppress_non_test_to_test(CBMLanguage lang, const char *caller_file,
                                      const char *target_file, const char *strategy) {
    /* Go's go/build model compiles *_test.go files only into the package's
     * test binary: a non-*_test.go file can never reference any definition
     * declared in a *_test.go file (same package or cross-package).
     * lsp_* answers are untouched: the sequential resolver emits them before
     * its registry guards run (so refusing one here would split seq/parallel),
     * and dropping a sole-mock lsp_interface_resolve without falling back to
     * lsp_interface_dispatch would lose the interface call. */
    if (lang != CBM_LANG_GO || !caller_file || !caller_file[0] || !target_file || !target_file[0]) {
        return false;
    }
    if (strategy && strncmp(strategy, "lsp_", strlen("lsp_")) == 0) {
        return false;
    }
    return go_is_test_file_path(target_file) && !go_is_test_file_path(caller_file);
}

bool cbm_python_suppress_guess_into_tests(CBMLanguage lang, bool caller_is_test,
                                          const char *target_file, const char *strategy) {
    return lang == CBM_LANG_PYTHON && !caller_is_test && target_file && target_file[0] &&
           weak_short_name_strategy(strategy) && cbm_is_test_file(target_file, lang);
}

/* Import-binding counterpart of the parameter guard above (#2127). An import
 * binds the identifier for the whole module; when that import is external it
 * never materializes, and the chain falls through to project-wide short-name
 * strategies (`from unittest.mock import patch; patch()` -> a REST view's
 * `PkgConfigView.patch`). The caller decides whether the binding contradicts
 * the target (cbm_python_import_binding_contradicts: a SCOPE FACT about this
 * file, not a spelling list); only weak strategies are dropped, so import_map /
 * same_module / lsp_* edges are untouched. Pure; unit-tested in test_registry.c. */
bool cbm_suppress_weak_import_bound_call(bool enabled, bool import_binding_contradicts,
                                         const char *strategy) {
    if (!enabled || !import_binding_contradicts) {
        return false;
    }
    return weak_short_name_strategy(strategy);
}

static bool js_ts_family(CBMLanguage lang) {
    return lang == CBM_LANG_JAVASCRIPT || lang == CBM_LANG_TYPESCRIPT || lang == CBM_LANG_TSX ||
           lang == CBM_LANG_ARKTS;
}

bool cbm_registry_resolve_require_member(const cbm_registry_t *r, const CBMCall *call,
                                         CBMLanguage lang, const CBMImportArray *imports,
                                         const char **import_map_keys, const char **import_map_vals,
                                         int import_map_count, cbm_resolution_t *res) {
    if (!js_ts_family(lang) || !r || !call || !call->callee_name || !imports ||
        strpbrk(call->callee_name, ".:")) {
        return false;
    }
    const CBMImport *bound = NULL;
    for (int i = 0; i < imports->count && !bound; i++) {
        const CBMImport *imp = &imports->items[i];
        if (imp->kind == CBM_IMPORT_KIND_REQUIRE_MEMBER && imp->member && imp->local_name &&
            strcmp(imp->local_name, call->callee_name) == 0) {
            bound = imp;
        }
    }
    if (!bound) {
        return false;
    }
    *res = empty_result();
    if (call->callee_is_locally_bound) {
        return true;
    }
    for (int i = 0; i < import_map_count && import_map_keys && import_map_vals; i++) {
        char qn[CBM_SZ_512];
        if (!import_map_keys[i] || strcmp(import_map_keys[i], call->callee_name) != 0 ||
            snprintf(qn, sizeof(qn), "%s.%s", import_map_vals[i], bound->member) >=
                (int)sizeof(qn)) {
            continue;
        }
        const char *stored = cbm_ht_get_key(r->exact, qn);
        if (stored) {
            *res = (cbm_resolution_t){stored, "import_map", CONF_IMPORT_MAP, REG_RESOLVED};
            break;
        }
    }
    return true;
}

bool cbm_registry_resolve_require_exports(const cbm_registry_t *r, const CBMCall *call,
                                          CBMLanguage lang, const CBMImportArray *imports,
                                          const char **import_map_keys,
                                          const char **import_map_vals, int import_map_count,
                                          cbm_resolution_t *res) {
    if (!js_ts_family(lang) || !r || !call || !call->callee_name || !imports ||
        call->callee_is_locally_bound || strpbrk(call->callee_name, ".:")) {
        return false;
    }
    bool bound = false;
    for (int i = 0; i < imports->count && !bound; i++) {
        const CBMImport *imp = &imports->items[i];
        bound = imp->kind == CBM_IMPORT_KIND_DEFAULT && !imp->member &&
                !imp->local_name_synthesized && imp->local_name &&
                strcmp(imp->local_name, call->callee_name) == 0;
    }
    for (int i = 0; bound && i < import_map_count && import_map_keys && import_map_vals; i++) {
        char qn[CBM_SZ_512];
        if (!import_map_keys[i] || strcmp(import_map_keys[i], call->callee_name) != 0 ||
            snprintf(qn, sizeof(qn), "%s." CBM_CJS_EXPORTS_NAME, import_map_vals[i]) >=
                (int)sizeof(qn)) {
            continue;
        }
        const char *stored = cbm_ht_get_key(r->exact, qn);
        if (stored) {
            *res = (cbm_resolution_t){stored, "import_map", CONF_IMPORT_MAP, REG_RESOLVED};
            return true;
        }
    }
    return false;
}

/* ── Same-module bound-receiver guard (#1128) ─────────────────────────────
 * Strategy 2 (same_module) looks a callee up in its own module twice: first the
 * whole callee (`Api.get` -> <module>.Api.get), then the name after the first
 * separator (`axios.get` -> <module>.get). The second lookup drops the
 * receiver, so a member call binds a module-level definition only because this
 * file happens to define one with the member's name: `axios.get(url)` in a file
 * with its own `function get()` became a 0.90 CALLS edge to that function. The
 * weak-member guard above deliberately keeps same_module, so this class needs a
 * guard of its own.
 *
 * Refusing every non-self receiver is wrong for this family: methods of an
 * object literal (`const context = { push() {} }`) and functions assigned onto
 * an object (`Translator.create = function create() {}`) are stored as plain
 * module-level functions, so `context.push()` reaching the module's `push`
 * through this lookup is usually right (2026-10-19 measurement on vuejs/core
 * and NodeBB). So the binding is refused only when the caller's own source
 * says the receiver is something else:
 *   - an import of this file: an ES `import` (default, namespace or named) or a
 *     CommonJS `const x = require(...)`, read from the file's import list;
 *   - an AMD dependency: a parameter of the factory passed to
 *     `define([...], function (dep) {...})` or `require([...], ...)`. AMD
 *     dependencies are not imports (they mint no IMPORTS edges), so the
 *     extractor's walk decides it per call (CBMCall.receiver_is_amd_dependency);
 *   - a builtin global of the JS runtime (`console.log`, `Math.max`,
 *     `JSON.parse`, `Object.keys`, `process.exit`, ...).
 * Only the receiver-dropping lookup is refused. When the whole callee matched
 * (`search.init()` -> <scope>.search.init: in NodeBB's chats.js that is the
 * AMD dependency's own module) the receiver is part of what matched. A local
 * name an import statement only synthesizes from its path (side-effect import,
 * re-export, `require('x').y`) binds nothing and does not count.
 * Self receivers (`this`/`super`) never reach it: the extractor leaves those
 * calls unflagged (is_method false). CommonJS `exports.get()` and
 * `module.exports.get()` name this module and are in neither list.
 *
 * It is a call-site suppressor, not a change to the strategy chain: the chain
 * also resolves type references, field types, reads/writes, SQL lineage and
 * the cross-LSP pass, for every language at once. Like the guards above it only
 * marks the plain-CALLS fall-through for dropping, so service and route edges
 * are unchanged. The language list lives here and both call sites read it
 * through this helper, so pass_calls.c and pass_parallel.c cannot drift: the
 * JS/TS family plus the hosts whose <script> bodies are JS/TS (the weak-member
 * guard's set without Python). Go must never join: its receiver methods carry
 * flat QNs that only this lookup reaches. */
static bool same_module_receiver_guard_lang(CBMLanguage lang) {
    return js_ts_family(lang) || lang == CBM_LANG_HTML || lang == CBM_LANG_VUE ||
           lang == CBM_LANG_SVELTE || lang == CBM_LANG_ASTRO;
}

/* Builtin globals of the JS runtime (ECMAScript, browser, Node/CommonJS). Like
 * PERL_BUILTINS a fact about the language, not about corpus fashion. MUST stay
 * sorted ASCII-ascending for bsearch. */
static const char *const JS_BUILTIN_GLOBALS[] = {
    "Array",    "ArrayBuffer",    "Atomics",     "BigInt",
    "Boolean",  "Buffer",         "DataView",    "Date",
    "Error",    "Intl",           "JSON",        "Map",
    "Math",     "Number",         "Object",      "Promise",
    "Proxy",    "Reflect",        "RegExp",      "Set",
    "String",   "Symbol",         "URL",         "WeakMap",
    "WeakSet",  "WebAssembly",    "console",     "document",
    "global",   "globalThis",     "history",     "localStorage",
    "location", "navigator",      "performance", "process",
    "require",  "sessionStorage", "window",
};

/* Identifier bytes: ASCII letters, digits, `_`, `$`, and every byte of a
 * multi-byte UTF-8 sequence (a non-ASCII identifier is still one name). */
enum { JS_FIRST_NON_ASCII_BYTE = 0x80 };

static bool js_identifier_byte(unsigned char c) {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' ||
           c == '$' || c >= JS_FIRST_NON_ASCII_BYTE;
}

/* Length of the identifier that roots `callee` when a member access (`.` or
 * `?.`) follows it, else 0: `axios.get` -> 5, `a.b.c` -> 1, `_store().get` ->
 * 0 (a call result is not a binding). The registry splits the callee at this
 * same first separator. */
static size_t js_receiver_root_len(const char *callee) {
    size_t n = 0;
    while (js_identifier_byte((unsigned char)callee[n])) {
        n++;
    }
    if (n == 0 || (callee[0] >= '0' && callee[0] <= '9')) {
        return 0;
    }
    if (callee[n] == '.' || (callee[n] == '?' && callee[n + SKIP_ONE] == '.')) {
        return n;
    }
    return 0;
}

static bool js_builtin_global(const char *root, size_t len) {
    char key[CBM_SZ_32];
    if (len >= sizeof(key)) {
        return false; /* longer than every table entry */
    }
    memcpy(key, root, len);
    key[len] = '\0';
    return bsearch(key, JS_BUILTIN_GLOBALS,
                   sizeof(JS_BUILTIN_GLOBALS) / sizeof(JS_BUILTIN_GLOBALS[0]),
                   sizeof(JS_BUILTIN_GLOBALS[0]), python_builtin_member_cmp) != NULL;
}

/* Per-file scan: imports.count is a file-local number, never the corpus, so
 * this stays O(file) per call (the Python receiver check does the same). A
 * synthesized local (side-effect import, re-export, `require('x').y`) is the
 * path's last segment, not a name the file binds: `require('node:stream')`
 * must not make every `stream` parameter read as the stream module. */
static bool receiver_bound_by_import(const CBMImportArray *imports, const char *root, size_t len) {
    if (!imports) {
        return false;
    }
    for (int i = 0; i < imports->count; i++) {
        const CBMImport *imp = &imports->items[i];
        if (imp->local_name && !imp->local_name_synthesized &&
            strncmp(imp->local_name, root, len) == 0 && imp->local_name[len] == '\0') {
            return true;
        }
    }
    return false;
}

/* True when the same_module hit kept the receiver: the whole-callee lookup
 * matched `<scope>.search.init` for `search.init()`, so the receiver is part of
 * what matched, not dropped. That lookup is never this guard's business. */
static bool same_module_hit_kept_receiver(const char *callee_name, const char *resolved_qn) {
    size_t clen = strlen(callee_name);
    size_t qlen = strlen(resolved_qn);
    return qlen > clen && resolved_qn[qlen - clen - SKIP_ONE] == '.' &&
           strcmp(resolved_qn + (qlen - clen), callee_name) == 0;
}

bool cbm_suppress_same_module_bound_receiver(CBMLanguage lang, bool is_method,
                                             const char *callee_name, const char *resolved_qn,
                                             const char *strategy,
                                             const CBMImportArray *file_imports,
                                             bool receiver_is_amd_dependency) {
    if (!same_module_receiver_guard_lang(lang) || !is_method) {
        return false;
    }
    if (!strategy || strcmp(strategy, "same_module") != 0) {
        return false;
    }
    if (!callee_name || !resolved_qn || same_module_hit_kept_receiver(callee_name, resolved_qn)) {
        return false;
    }
    size_t len = js_receiver_root_len(callee_name);
    if (len == 0) {
        return false; /* no identifier receiver: `_store().get`, a bare call */
    }
    return receiver_is_amd_dependency || js_builtin_global(callee_name, len) ||
           receiver_bound_by_import(file_imports, callee_name, len);
}

/* C and C++ are one family for cross-language checks: .h maps to CBM_LANG_CPP
 * in the extension table, so a .c file referencing a symbol declared in its
 * own header would otherwise read as a language boundary. */
static bool c_cpp_family(CBMLanguage lang) {
    return lang == CBM_LANG_C || lang == CBM_LANG_CPP;
}

/* ── Cross-language resolution compatibility ─────────────────────────
 * A name-based registry guess (qualified_suffix / unique_name / suffix_match)
 * carries no import or type evidence, so its answer only stands when the
 * caller's language can actually call the target by that name
 * (cbm_registry_name_guess_vetoed). same_module joins them: module QNs drop
 * the extension, so tests/x.c and tests/x.py share one module, and a call in
 * the C file found the Python function by name inside it. Families are the interop
 * groups the resolvers already honour, plus the well-known interop pairs:
 *   - JS family: JS/TS/TSX/ArkTS (the #725 and #1928 guards) and the script
 *     hosts whose calls ARE JS/TS (HTML/Vue/Svelte/Astro, the weak-member
 *     guard's embedded-script set; QML embeds JS and imports .js files).
 *   - C family: C/C++ (.h maps to C++, the #1928 guard), plus CUDA and ObjC,
 *     which call C/C++ declarations from shared headers directly.
 *   - JVM: Java/Kotlin/Scala/Groovy call each other's classes directly (the
 *     JVM cross-file LSP pairs Java with Kotlin).
 *   - .NET: C#/F#. PHP: PHP/Blade. Go: Go/templ (templ compiles to Go).
 *     Lua: Lua/Luau/Teal. BEAM: Erlang/Elixir/Gleam. Shell: Bash/Zsh.
 *     SQL: SQL/PL-SQL. Salesforce: Apex/SOQL/SOSL. HDL: Verilog/SystemVerilog.
 *     CFML: tag and script dialects. ObjectScript: UDL/routine/export.
 *   - Swift additionally calls the C family (C and ObjC headers import into
 *     Swift as native declarations), and Python calls ObjectScript (IRIS
 *     Embedded Python, iris.cls(...), #1260) and back.
 * Every other language is its own family. An unknown language on either side
 * (CBM_LANG_COUNT) is compatible with everything: without evidence, no filter.
 * The languages are the DETECTED languages of the calling file and of the
 * defining file (not a filename guess: .m is MATLAB by extension but ObjC by
 * content), so full, parallel and incremental registries agree. */
enum {
    XL_FAM_NONE = 0,
    XL_FAM_JS,
    XL_FAM_C,
    XL_FAM_JVM,
    XL_FAM_DOTNET,
    XL_FAM_PHP,
    XL_FAM_GO,
    XL_FAM_LUA,
    XL_FAM_BEAM,
    XL_FAM_SHELL,
    XL_FAM_SQL,
    XL_FAM_SALESFORCE,
    XL_FAM_HDL,
    XL_FAM_CFML,
    XL_FAM_OBJECTSCRIPT,
};

static int xl_family(CBMLanguage lang) {
    switch (lang) {
    case CBM_LANG_JAVASCRIPT:
    case CBM_LANG_TYPESCRIPT:
    case CBM_LANG_TSX:
    case CBM_LANG_ARKTS:
    case CBM_LANG_HTML:
    case CBM_LANG_VUE:
    case CBM_LANG_SVELTE:
    case CBM_LANG_ASTRO:
    case CBM_LANG_QML:
        return XL_FAM_JS;
    case CBM_LANG_C:
    case CBM_LANG_CPP:
    case CBM_LANG_CUDA:
    case CBM_LANG_OBJC:
        return XL_FAM_C;
    case CBM_LANG_JAVA:
    case CBM_LANG_KOTLIN:
    case CBM_LANG_SCALA:
    case CBM_LANG_GROOVY:
        return XL_FAM_JVM;
    case CBM_LANG_CSHARP:
    case CBM_LANG_FSHARP:
    case CBM_LANG_VISUALBASIC:
        return XL_FAM_DOTNET;
    case CBM_LANG_PHP:
    case CBM_LANG_BLADE:
        return XL_FAM_PHP;
    case CBM_LANG_GO:
    case CBM_LANG_TEMPL:
        return XL_FAM_GO;
    case CBM_LANG_LUA:
    case CBM_LANG_LUAU:
    case CBM_LANG_TEAL:
        return XL_FAM_LUA;
    case CBM_LANG_ERLANG:
    case CBM_LANG_ELIXIR:
    case CBM_LANG_GLEAM:
        return XL_FAM_BEAM;
    case CBM_LANG_BASH:
    case CBM_LANG_ZSH:
        return XL_FAM_SHELL;
    case CBM_LANG_SQL:
    case CBM_LANG_PLSQL:
        return XL_FAM_SQL;
    case CBM_LANG_APEX:
    case CBM_LANG_SOQL:
    case CBM_LANG_SOSL:
        return XL_FAM_SALESFORCE;
    case CBM_LANG_VERILOG:
    case CBM_LANG_SYSTEMVERILOG:
        return XL_FAM_HDL;
    case CBM_LANG_CFML:
    case CBM_LANG_CFSCRIPT:
        return XL_FAM_CFML;
    case CBM_LANG_OBJECTSCRIPT_UDL:
    case CBM_LANG_OBJECTSCRIPT_ROUTINE:
    case CBM_LANG_OBJECTSCRIPT_EXPORT:
        return XL_FAM_OBJECTSCRIPT;
    default:
        return XL_FAM_NONE;
    }
}

bool cbm_lang_resolution_compatible(CBMLanguage caller, CBMLanguage target) {
    if (caller < 0 || caller >= CBM_LANG_COUNT || target < 0 || target >= CBM_LANG_COUNT) {
        return true; /* unknown on either side: no evidence to filter on */
    }
    if (caller == target) {
        return true;
    }
    int cf = xl_family(caller);
    int tf = xl_family(target);
    if (cf != XL_FAM_NONE && cf == tf) {
        return true;
    }
    /* Swift imports C and ObjC headers as native declarations. IRIS Embedded
     * Python and ObjectScript call each other's classes by name
     * (iris.cls("Pkg.A").Run(), #1260). */
    return (caller == CBM_LANG_SWIFT && tf == XL_FAM_C) ||
           (target == CBM_LANG_SWIFT && cf == XL_FAM_C) ||
           (caller == CBM_LANG_PYTHON && tf == XL_FAM_OBJECTSCRIPT) ||
           (target == CBM_LANG_PYTHON && cf == XL_FAM_OBJECTSCRIPT);
}

/* Synthetic definition sources minted by a language's own LSP layer
 * (py_builtins.c, kotlin_builtins.c). They have no real file to detect, but
 * their language is a fact of the injecting LSP. */
CBMLanguage cbm_registry_synthetic_path_language(const char *file_path) {
    if (!file_path) {
        return CBM_LANG_COUNT;
    }
    if (strcmp(file_path, "<python-builtins>") == 0) {
        return CBM_LANG_PYTHON;
    }
    if (strcmp(file_path, "<kotlin-builtins>") == 0) {
        return CBM_LANG_KOTLIN;
    }
    return CBM_LANG_COUNT;
}

static const char *path_basename(const char *path) {
    if (!path || !path[0]) {
        return path;
    }
    const char *slash = strrchr(path, '/');
#ifdef _WIN32
    const char *bslash = strrchr(path, '\\');
    if (bslash && (!slash || bslash > slash)) {
        slash = bslash;
    }
#endif
    return slash ? slash + 1 : path;
}

/* Build and configuration languages have no cross-language call semantics: a
 * Makefile's `$(eval ...)` or a CMake `function(...)` names nothing in a C
 * file, so a bare-name bind into another language is always a collision
 * (2026-09-16 probe: kernel Makefile targets bound to `sk_psock.eval`). */
static bool build_config_language(CBMLanguage lang) {
    return cbm_language_is_build_config(lang); /* the language registry's list */
}

bool cbm_suppress_cross_language_suffix_match(CBMLanguage caller_lang, const char *target_file_path,
                                              const char *strategy) {
    /* Two same-named symbols in different languages: suffix_match picks one
     * winner by import-distance and attaches every bare-name call to it
     * (#725, Bash/Python main, JS/Python commit). unique_name is the
     * candidates==1 case (#1572) and is not this guard — except for a build
     * or configuration caller, where even a unique match into another
     * language is a collision by construction. */
    if (!strategy) {
        return false;
    }
    bool config_caller = build_config_language(caller_lang);
    if (strcmp(strategy, "suffix_match") != 0 &&
        !(config_caller && strcmp(strategy, "unique_name") == 0)) {
        return false;
    }
    if (caller_lang == CBM_LANG_COUNT || !target_file_path || !target_file_path[0]) {
        return false;
    }
    CBMLanguage target_lang = cbm_language_for_indexed_filename(path_basename(target_file_path));
    if (target_lang == CBM_LANG_COUNT) {
        return false;
    }
    if (caller_lang == target_lang) {
        return false;
    }
    if (js_ts_family(caller_lang) && js_ts_family(target_lang)) {
        return false;
    }
    return true;
}

bool cbm_suppress_cross_language_ref(CBMLanguage caller_lang, const char *target_file_path) {
    /* #1928: USAGE / WRITES / READS analog of the CALLS guard above. A
     * variable or field reference resolved by the short-name registry must
     * not cross a language boundary: unlike CALLS, a reference edge carries
     * no import-closure evidence at all — a Go test's local `event` and an
     * eBPF C probe's automatic `event` share nothing but the spelling, so
     * EVERY registry strategy is a bare-name guess here and none is exempt.
     * LSP-backed semantic references resolve before the registry fallback
     * and never reach this predicate, which is where a genuine cross-language
     * binding (a future cgo resolver) would live. The JS/TS family keeps its
     * exemption (.js/.ts/.d.ts pairs legitimately share symbols), and C/C++
     * count as one family (.h maps to CBM_LANG_CPP). */
    if (caller_lang == CBM_LANG_COUNT || !target_file_path || !target_file_path[0]) {
        return false;
    }
    /* A .bas/.ctl/.dsr/.pag names no language, yet one in the graph is VB6
     * (or, rarely, a shebang script, which this answer also calls VB6): another
     * language stays out of it (#721). */
    CBMLanguage target_lang = cbm_language_for_indexed_filename(path_basename(target_file_path));
    if (target_lang == CBM_LANG_COUNT) {
        return false;
    }
    if (caller_lang == target_lang) {
        return false;
    }
    if (js_ts_family(caller_lang) && js_ts_family(target_lang)) {
        return false;
    }
    if (c_cpp_family(caller_lang) && c_cpp_family(target_lang)) {
        return false;
    }
    return true;
}

/* VB.NET: the member half of a member-access (`x.Count`, `list.Add`) is not
 * a name in any project-wide scope — the receiver's type owns it. A weak
 * name-only pick must not bind it to a Field (or a Variable: VB enum members
 * are Variables). A receiver that names the candidate's owner (a qualified
 * reference `RMHomeConst.ADD`, or the caller's own class for a self receiver)
 * keeps its bind — that verdict is computed by the caller, which has the
 * graph for the INHERITS walk. Bare references keep their binds: VB Modules
 * open their members (TZ member-access-resolution, rules R1/R3). */
bool cbm_vb_suppress_member_field_ref(bool is_member_access, const char *target_label,
                                      const char *strategy, bool receiver_owns_candidate) {
    if (!is_member_access || receiver_owns_candidate) {
        return false;
    }
    if (!target_label ||
        (strcmp(target_label, "Field") != 0 && strcmp(target_label, "Variable") != 0)) {
        return false;
    }
    return weak_short_name_strategy(strategy);
}

bool cbm_vb6_same_file_ref(CBMLanguage caller_lang, const char *caller_rel,
                           const char *target_file_path) {
    /* A VB6 reference into the caller's own file: that file is VB6 (it is the
     * caller's), whatever its name says to cbm_suppress_cross_language_ref (a
     * .cls reads as Apex, a .frm as FORM), so the reference crosses no
     * language boundary. Only the same file: a reference into another .cls
     * or .frm is still judged by its name (#2564). */
    return caller_lang == CBM_LANG_VB6 && caller_rel && target_file_path &&
           strcmp(caller_rel, target_file_path) == 0;
}

bool cbm_suppress_bare_field_ref(CBMLanguage lang, bool is_member_access,
                                 const char *target_label) {
    /* #1942/#1962: a bare Go identifier can never denote a struct field —
     * field access is always a selector expression (x.f). The extractor
     * strips the receiver before the resolver runs (resolve_lhs_write_name
     * records the trailing field name; is_reference_node records the inner
     * field_identifier), so the reference TEXT is always dot-less and cannot
     * carry the distinction — the recorded is_member_access shape can. Only a
     * reference that was never the member half of a selector is refused a
     * Field bind.
     *
     * #2666: C has the same rule. A struct member is named only as the member
     * half of `a.b`, `a->b` or a designator `.b`, all recorded as
     * field_identifier; a bare C identifier (a macro argument such as
     * RUN_SELECTED_SUITE(mcp), a stray name in an unexpanded macro body) is
     * never one. The call path already drops a bare C call onto a Field
     * (cbm_call_onto_field_policy).
     *
     * Go- and C-gated: a C#/Java/C++/Python method body legitimately
     * references its own members bare (cp_reads_writes_cs_static_field pins
     * that shape as required), so a global veto would break those languages.
     * A `.h` is parsed as C++ and keeps that behavior. */
    if ((lang != CBM_LANG_GO && lang != CBM_LANG_C) || is_member_access || !target_label) {
        return false;
    }
    return strcmp(target_label, "Field") == 0;
}

/* Class templates whose objects are functions: `std::function<void()>`,
 * `std::move_only_function`, `absl::FunctionRef`, `llvm::function_ref`,
 * `fu2::unique_function`, `folly::Function`, `boost::signals2::signal`,
 * `etl::delegate`. */
static bool cpp_template_names_function(const char *name, size_t len) {
    static const char *const words[] = {"function", "delegate", "callback", "signal", "bind"};
    for (size_t w = 0; w < sizeof(words) / sizeof(words[0]); w++) {
        size_t n = strlen(words[w]);
        for (size_t i = 0; i + n <= len; i++) {
            if (strncasecmp(name + i, words[w], n) == 0) {
                return true;
            }
        }
    }
    return false;
}

/* Behind the `>` that closes the `<` at `p`, NULL without one. */
static const char *cpp_template_end(const char *p) {
    int depth = 0;
    for (; *p; p++) {
        depth += *p == '<';
        if (*p == '>' && --depth == 0) {
            return p + 1;
        }
    }
    return NULL;
}

bool cbm_cpp_field_type_callable(const char *type_text) {
    if (!type_text || !type_text[0]) {
        return true;
    }
    static const char *const qualifiers[] = {"const",  "volatile", "mutable",
                                             "static", "inline",   "constexpr"};
    static const char *const numbers[] = {"bool",  "char",   "short",  "int",     "long",
                                          "float", "double", "signed", "unsigned"};
    const char *p = type_text;
    for (;;) {
        while (*p == ' ') {
            p++;
        }
        size_t n = strcspn(p, " <(*&");
        bool skipped = false;
        for (size_t i = 0; i < sizeof(qualifiers) / sizeof(qualifiers[0]); i++) {
            if (strlen(qualifiers[i]) == n && strncmp(p, qualifiers[i], n) == 0) {
                p += n;
                skipped = true;
                break;
            }
        }
        if (skipped) {
            continue;
        }
        /* Whatever the type starts with, a parameter list outside the template
         * arguments makes it a function pointer: `int (*)(void)`. */
        int depth = 0;
        for (const char *q = p; *q; q++) {
            if (*q == '<') {
                depth++;
            } else if (*q == '>') {
                depth--;
            } else if (*q == '(' && depth == 0) {
                return true;
            }
        }
        if (p[n] == '<') {
            /* `Traits<int>::Callback` is a plain name again, and of a text that was
             * cut off nobody knows how it goes on. */
            const char *q = cpp_template_end(p + n);
            return !q || strstr(q, "::") || cpp_template_names_function(p, n);
        }
        for (size_t i = 0; i < sizeof(numbers) / sizeof(numbers[0]); i++) {
            if (strlen(numbers[i]) == n && strncmp(p, numbers[i], n) == 0) {
                return false;
            }
        }
        return true;
    }
}

cbm_field_call_policy_t cbm_call_onto_field_policy(CBMLanguage caller_lang, const char *callee_text,
                                                   const char *target_label,
                                                   const char *target_file_path,
                                                   const char *caller_qn, const char *target_qn,
                                                   const char *strategy) {
    return cbm_call_onto_field_policy_from(caller_lang, NULL, callee_text, target_label,
                                           target_file_path, caller_qn, target_qn, strategy);
}

cbm_field_call_policy_t cbm_call_onto_field_policy_from(
    CBMLanguage caller_lang, const char *caller_rel, const char *callee_text,
    const char *target_label, const char *target_file_path, const char *caller_qn,
    const char *target_qn, const char *strategy) {
    /* The short-name registry holds Field nodes, so a call spelled like some
     * struct member can resolve onto that Field. Three shapes are decided here:
     *   - a caller in another language: nothing but the spelling connects a
     *     Bash `command` or a Python `sorted()` to a C struct member. The
     *     unique_name exemption of the CALLS guard (#1572) is about functions;
     *     for a Field the #1928 reference rule applies, with its JS/TS and
     *     C/C++ family exemptions;
     *   - a bare C call (`socket(...)`, a function-pointer parameter
     *     `want(x)`): a bare C name is never a struct member;
     *   - a C or C++ member call (`cb.close(ctx)`, `text.size()`): the type of
     *     the object decides which struct's member is called, never the
     *     member name alone. The C LSP publishes owners in both modes.
     * A bare C++ call keeps its resolution from a method of the member's class
     * (a method body reaches its own members without a selector), and a
     * qualified one when its qualifier is that class (`Box::handler(x)`);
     * `handle(x)` in another class or `std::string(x)` names no member.
     * Every other language keeps its resolution. */
    /* VB6 writes array indexing like a call too (`x = items(1)`), and a VB6
     * call never names data: a parenthesised name that lands on a module
     * Variable (an array, or an enum member) or on a Type's Field reads it.
     * It calls nothing and references the data, as VB.NET's Field case below.
     * VB6 module variables are Variables, not Fields, so both labels count.
     * Data of the caller's own file is VB6 whatever the file's name says
     * (cbm_vb6_same_file_ref). */
    if (caller_lang == CBM_LANG_VB6 && target_label &&
        (strcmp(target_label, "Variable") == 0 || strcmp(target_label, "Field") == 0)) {
        return cbm_suppress_cross_language_ref(caller_lang, target_file_path) &&
                       !cbm_vb6_same_file_ref(caller_lang, caller_rel, target_file_path)
                   ? CBM_FIELD_CALL_DROP
                   : CBM_FIELD_CALL_AS_USAGE;
    }
    if (!target_label || strcmp(target_label, "Field") != 0) {
        return CBM_FIELD_CALL_KEEP;
    }
    if (cbm_suppress_cross_language_ref(caller_lang, target_file_path)) {
        return CBM_FIELD_CALL_DROP;
    }
    /* VB.NET writes indexing like a call (`items(0)`, `Me.Cache(key)`), so a
     * parenthesised name that lands on a Field indexes it or reads a property:
     * it calls nothing, and it references the Field as C#'s `items[0]` does.
     * But a MEMBER-ACCESS call (`list.Add(x)`) that a weak name-only pick
     * (`suffix_match` & co.) landed on a Field is a phantom: the member is the
     * receiver type's business, not a project-wide name (TZ
     * member-access-resolution: CmHomeConstBase.ADD collected 6,115 bogus
     * USAGE edges). Bare names keep the indexing read; receiver- or
     * module-aware strategies keep theirs. */
    if (caller_lang == CBM_LANG_VISUALBASIC) {
        bool has_receiver = callee_text != NULL && strchr(callee_text, '.') != NULL;
        if (has_receiver && cbm_suppress_weak_member_match(true, true, strategy)) {
            return CBM_FIELD_CALL_DROP;
        }
        return CBM_FIELD_CALL_AS_USAGE;
    }
    if (caller_lang != CBM_LANG_C && caller_lang != CBM_LANG_CPP) {
        return CBM_FIELD_CALL_KEEP;
    }
    if (callee_text && (strchr(callee_text, '.') || strstr(callee_text, "->"))) {
        return CBM_FIELD_CALL_BY_OWNER;
    }
    if (caller_lang == CBM_LANG_C) {
        return CBM_FIELD_CALL_DROP;
    }
    const char *name_dot = target_qn ? strrchr(target_qn, '.') : NULL;
    const char *owner = NULL;
    size_t owner_len = 0;
    if (name_dot) {
        owner = name_dot;
        while (owner > target_qn && owner[-1] != '.') {
            owner--;
        }
        owner_len = (size_t)(name_dot - owner);
    }
    const char *colons = NULL;
    for (const char *p = callee_text; p && (p = strstr(p, "::")) != NULL; p += 2) {
        colons = p;
    }
    const char *scope = colons ? callee_text : caller_qn;
    const char *scope_end = colons ? colons : (caller_qn ? caller_qn + strlen(caller_qn) : NULL);
    for (const char *seg = scope; owner_len > 0 && seg && seg < scope_end;) {
        const char *sep = seg;
        while (sep < scope_end && *sep != '.' && *sep != ':') {
            sep++;
        }
        if ((size_t)(sep - seg) == owner_len && strncmp(seg, owner, owner_len) == 0 &&
            (!colons || sep == scope_end)) {
            return CBM_FIELD_CALL_KEEP;
        }
        seg = sep;
        while (seg < scope_end && (*seg == '.' || *seg == ':')) {
            seg++;
        }
    }
    return owner_len > 0 ? CBM_FIELD_CALL_DROP : CBM_FIELD_CALL_KEEP;
}

/* ---- C++ bare calls bound by name onto a class method (#3475) ----------
 *
 * In C++ a bare call `free(p)` names a class's member only from inside that
 * class, a class nested in it, or a class derived from it; a GoogleTest body
 * is a member of a class derived from its fixture. Bound by name alone
 * (unique_name, suffix_match) onto the Method of another class, the call names
 * a function it cannot reach. The edge is dropped only where every fact is
 * clean, and kept everywhere else:
 *   - the target, its owner (the type at exactly the owner QN) and the caller
 *     were parsed without an error in their lines (CBM_PROP_PARSE_UNCERTAIN),
 *     and the call is no constructor call;
 *   - the caller is a Function or Method node (not a File, Module or Class);
 *   - every enclosing scope of the caller that is a type, found by its exact
 *     QN, has no bases (no base_classes, no CBM_PROP_BASES_UNREAD), is no
 *     typedef, and is not the owner;
 *   - a Method needs its class found that way; a Function with no enclosing
 *     type is a free function, or a test body whose fixture
 *     (CBM_PROP_TEST_FIXTURE) is exactly one clean type, not the owner,
 *     derived only from GoogleTest's own classes; an owner in a `testing`
 *     namespace (GoogleTest vendored into the project) keeps.
 * QNs are split at '.' and "::" outside template brackets
 * (`Gen.IteratorImpl<Seq<I...>>.Advance`, `lib.Outer::State.State`). */

enum { CPP_QN_CAP = 1024 };

/* The parent of `qn` (its first *parent_len bytes) and its last segment
 * (*leaf): split at the last '.' or "::" outside template brackets. False
 * when there is none, or the brackets do not balance. */
static bool cpp_qn_split(const char *qn, size_t *parent_len, const char **leaf) {
    int depth = 0;
    size_t cut = 0;
    size_t skip = 0;
    for (size_t i = 0; qn[i]; i++) {
        if (qn[i] == '<') {
            depth++;
        } else if (qn[i] == '>' && depth > 0) {
            depth--;
        } else if (depth == 0 && qn[i] == '.') {
            cut = i;
            skip = SKIP_ONE;
        } else if (depth == 0 && qn[i] == ':' && qn[i + SKIP_ONE] == ':') {
            cut = i;
            skip = PAIR_LEN;
            i++;
        }
    }
    if (depth != 0 || cut == 0 || cut >= CPP_QN_CAP) {
        return false;
    }
    *parent_len = cut;
    *leaf = qn + cut + skip;
    return true;
}

/* The node at exactly the first `len` bytes of `qn`, or NULL. */
static const cbm_gbuf_node_t *cpp_node_at(const cbm_gbuf_t *gbuf, const char *qn, size_t len) {
    char buf[CPP_QN_CAP];
    if (len >= sizeof(buf)) {
        return NULL;
    }
    memcpy(buf, qn, len);
    buf[len] = '\0';
    return cbm_gbuf_find_by_qn(gbuf, buf);
}

static bool cpp_props_have(const cbm_gbuf_node_t *node, const char *quoted_key) {
    return node->properties_json && strstr(node->properties_json, quoted_key);
}

/* A type the rule may reason about: no typedef, no bases of any kind, parsed
 * clean. */
static bool cpp_clean_baseless_type(const cbm_gbuf_node_t *node) {
    return node && cbm_label_is_type_like(node->label) && strcmp(node->label, "Type") != 0 &&
           !cpp_props_have(node, "\"base_classes\"") &&
           !cpp_props_have(node, "\"" CBM_PROP_BASES_UNREAD "\"") &&
           !cpp_props_have(node, "\"" CBM_PROP_PARSE_UNCERTAIN "\"");
}

/* A test body's fixture (`fixture`, the macro's first argument) is clean: one
 * type of that name, parsed clean, not the owner, and every base one of
 * GoogleTest's own (`testing::Test`, `testing::TestWithParam<...>`). */
static bool cpp_clean_fixture(const cbm_gbuf_t *gbuf, const char *fixture, const char *owner_qn) {
    const cbm_gbuf_node_t **nodes = NULL;
    int count = 0;
    const cbm_gbuf_node_t *type = NULL;
    if (cbm_gbuf_find_by_name(gbuf, fixture, &nodes, &count) != 0) {
        return false;
    }
    for (int i = 0; i < count; i++) {
        if (nodes[i] && cbm_label_is_type_like(nodes[i]->label)) {
            if (type) {
                return false; /* two types of that name */
            }
            type = nodes[i];
        }
    }
    if (!type || !type->qualified_name || strcmp(type->qualified_name, owner_qn) == 0 ||
        strcmp(type->label, "Type") == 0 || cpp_props_have(type, "\"" CBM_PROP_BASES_UNREAD "\"") ||
        cpp_props_have(type, "\"" CBM_PROP_PARSE_UNCERTAIN "\"")) {
        return false;
    }
    if (!cpp_props_have(type, "\"base_classes\"")) {
        return true;
    }
    yyjson_doc *doc = yyjson_read(type->properties_json, strlen(type->properties_json), 0);
    yyjson_val *bases = doc ? yyjson_obj_get(yyjson_doc_get_root(doc), "base_classes") : NULL;
    bool clean = bases != NULL;
    size_t bi;
    size_t bmax;
    yyjson_val *bval;
    yyjson_arr_foreach(bases, bi, bmax, bval) {
        const char *b = yyjson_get_str(bval);
        const char *g = b ? strstr(b, "testing::") : NULL;
        /* `public ::testing::Test`, `testing::TestWithParam<int>` */
        clean = clean && g && (g == b || g[-1] == ' ' || g[-1] == ':') &&
                (strcmp(g, "testing::Test") == 0 ||
                 strncmp(g, "testing::TestWithParam<", strlen("testing::TestWithParam<")) == 0 ||
                 strncmp(g, "testing::WithParamInterface<",
                         strlen("testing::WithParamInterface<")) == 0);
    }
    yyjson_doc_free(doc);
    return clean;
}

bool cbm_cpp_suppress_bare_method_call(const cbm_gbuf_t *gbuf, CBMLanguage caller_lang,
                                       const char *module_qn, const char *callee_text,
                                       const char *target_label, const char *caller_qn,
                                       const char *target_qn, const char *strategy) {
    if (!gbuf || (caller_lang != CBM_LANG_CPP && caller_lang != CBM_LANG_CUDA) || !callee_text ||
        !target_label || !caller_qn || !target_qn || !strategy || !module_qn) {
        return false;
    }
    if (strcmp(target_label, "Method") != 0) {
        return false;
    }
    if (strcmp(strategy, "unique_name") != 0 && strcmp(strategy, "suffix_match") != 0) {
        return false;
    }
    if (strchr(callee_text, '.') || strstr(callee_text, "->") || strstr(callee_text, "::")) {
        return false;
    }

    /* The target, and its owner: a clean type at exactly the owner QN. */
    size_t owner_len = 0;
    const char *method = NULL;
    const char *owner_leaf = NULL;
    size_t unused = 0;
    if (!cpp_qn_split(target_qn, &owner_len, &method)) {
        return false;
    }
    const cbm_gbuf_node_t *target = cbm_gbuf_find_by_qn(gbuf, target_qn);
    const cbm_gbuf_node_t *owner = cpp_node_at(gbuf, target_qn, owner_len);
    if (!target || cpp_props_have(target, "\"" CBM_PROP_PARSE_UNCERTAIN "\"") || !owner ||
        !owner->qualified_name || !cbm_label_is_type_like(owner->label) ||
        cpp_props_have(owner, "\"" CBM_PROP_PARSE_UNCERTAIN "\"") ||
        !cpp_qn_split(owner->qualified_name, &unused, &owner_leaf) ||
        strcmp(owner_leaf, method) == 0 || strstr(owner->qualified_name, ".testing.") ||
        strstr(owner->qualified_name, ".testing::")) {
        /* unclear, a constructor call `Reader(...)`, or GoogleTest's own class
         * in a project that carries it (a test body is a member of one) */
        return false;
    }

    /* The caller: a clean Function or Method node. */
    const cbm_gbuf_node_t *caller = cbm_gbuf_find_by_qn(gbuf, caller_qn);
    if (!caller || !caller->label ||
        (strcmp(caller->label, "Function") != 0 && strcmp(caller->label, "Method") != 0) ||
        cpp_props_have(caller, "\"" CBM_PROP_PARSE_UNCERTAIN "\"")) {
        return false;
    }

    /* Every enclosing scope inside the module: a type must be clean and base-less
     * and not the owner; anything else (a namespace) has no members to reach. */
    size_t mod_len = strlen(module_qn);
    if (strncmp(caller_qn, module_qn, mod_len) != 0 || caller_qn[mod_len] != '.') {
        return false;
    }
    int classes = 0;
    size_t len = strlen(caller_qn);
    const char *leaf = NULL;
    char scope[CPP_QN_CAP];
    if (len >= sizeof(scope)) {
        return false;
    }
    memcpy(scope, caller_qn, len + SKIP_ONE);
    while (cpp_qn_split(scope, &len, &leaf) && len > mod_len) {
        scope[len] = '\0';
        if (len == owner_len && strncmp(scope, target_qn, owner_len) == 0) {
            return false; /* inside the owner, or a class nested in it */
        }
        const cbm_gbuf_node_t *node = cbm_gbuf_find_by_qn(gbuf, scope);
        if (node && cbm_label_is_type_like(node->label)) {
            if (!cpp_clean_baseless_type(node)) {
                return false;
            }
            classes++;
        }
    }
    if (classes > 0) {
        return true;
    }
    if (strcmp(caller->label, "Function") != 0) {
        return false; /* a method whose class is not found by its exact QN */
    }
    if (!cpp_props_have(caller, "\"" CBM_PROP_TEST_FIXTURE "\"")) {
        return true; /* a free function */
    }
    yyjson_doc *doc = yyjson_read(caller->properties_json, strlen(caller->properties_json), 0);
    const char *fixture =
        doc ? yyjson_get_str(yyjson_obj_get(yyjson_doc_get_root(doc), CBM_PROP_TEST_FIXTURE))
            : NULL;
    char owner_qn[CPP_QN_CAP];
    memcpy(owner_qn, target_qn, owner_len);
    owner_qn[owner_len] = '\0';
    bool drop = fixture && fixture[0] && cpp_clean_fixture(gbuf, fixture, owner_qn);
    yyjson_doc_free(doc);
    return drop;
}

bool cbm_c_arrow_member_call(CBMLanguage caller_lang, const char *callee_text) {
    if (caller_lang != CBM_LANG_C && caller_lang != CBM_LANG_CPP) {
        return false;
    }
    return callee_text != NULL && strstr(callee_text, "->") != NULL;
}

bool cbm_c_member_rule_file(CBMLanguage lang, const char *rel_path) {
    if (lang == CBM_LANG_C) {
        return true;
    }
    if (lang != CBM_LANG_CPP || !rel_path) {
        return false;
    }
    size_t len = strlen(rel_path);
    return len > PAIR_LEN && strcmp(rel_path + len - PAIR_LEN, ".h") == 0;
}

bool cbm_c_member_binds_by_owner(bool is_c, bool is_member_access) {
    /* The member half of `a.b` / `a->b` is not a name in any C scope: only the
     * type of `a` gives `b` a meaning. Handing the bare `b` to the short-name
     * registry bound whichever Field (or function, or variable) was called
     * `b` -- on this repository 9,150 USAGE and 2,810 WRITES edges onto
     * Fields, 3,976 of the USAGE edges on a name several structs share. Such a
     * reference binds through the C LSP's field-owner rows; an object the LSP
     * could not type binds only a member name that is unique in the project
     * (cbm_registry_unique_field_qn), never one of several.
     *
     * C-gated like the Go rule above: a C++ or Objective-C method body
     * reaches its own members without a selector, and a member access
     * without a published owner keeps the existing resolution there. */
    return is_c && is_member_access;
}

bool cbm_java_suppress_call_to_data_member(bool is_java, const char *target_label) {
    /* A Java call expression never names data. `p.x()` is a method invocation
     * whatever `x` spells elsewhere in the tree, so a CALLS edge into a
     * Variable or a Field is a spelling collision and not a call.
     *
     * The bind is reached when the type-aware resolver finds no method to
     * return: a record's accessors are implicit, so `record Point(double x,
     * double y, double z)` declares no `x()` for java_lookup_method to find,
     * and every `p.x()` falls through to the short-name registry — which
     * matches the first `x` anywhere in the project, typically an unrelated
     * class's private field. Measured on a 600-file Java tree (2026-09-22):
     * 278 of 2444 CALLS edges landed on fields that way, and the callers of
     * one four-field class absorbed every record read in the project.
     *
     * Java-gated, like the Go guard above, because the veto is only sound
     * where no callable name can be anything but a method: Kotlin properties
     * hold function values (`val f: () -> Unit; f()`) and C has function
     * pointers, so both legitimately call through data. */
    if (!is_java || !target_label) {
        return false;
    }
    return strcmp(target_label, "Variable") == 0 || strcmp(target_label, "Field") == 0;
}

bool cbm_call_never_names_data(CBMLanguage lang) {
    /* VB.NET's Variables are enum members, and an enum member is never
     * called: `Refresh()` in a Form calls Form.Refresh, not the `Refresh`
     * member of some enum the short-name registry finds. Measured on
     * staxrip/staxrip: 249 of 6,455 VB.NET CALLS edges landed on an enum
     * member that way. A VB.NET call that lands on a Field never gets here:
     * cbm_call_onto_field_policy has already made it a USAGE of the Field
     * (indexing, or a delegate field invoked like a call). VB6 is decided
     * there too: its calls onto a Variable or Field are USAGEs (indexing). */
    return lang == CBM_LANG_JAVA || lang == CBM_LANG_VISUALBASIC;
}

/* ── Lifecycle ──────────────────────────────────────────────────── */

cbm_registry_t *cbm_registry_new(void) {
    cbm_registry_t *r = calloc(CBM_ALLOC_ONE, sizeof(cbm_registry_t));
    if (!r) {
        return NULL;
    }
    r->exact = cbm_ht_create(CBM_SZ_1K);
    r->by_name = cbm_ht_create(CBM_SZ_512);
    return r;
}

static void free_label(const char *key, void *value, void *ud) {
    (void)ud;
    (void)value; /* interned in the registry's label_pool */
    free((void *)key);
}

static void free_qn_array(const char *key, void *value, void *ud) {
    (void)ud;
    qn_array_t *arr = value;
    if (arr) {
        /* items borrow the exact map's keys — freed there, not here */
        cbm_free(CBM_MEM_CLASS_DYN_ARRAY, arr->is_test);
        cbm_free(CBM_MEM_CLASS_DYN_ARRAY, arr->lang);
        cbm_da_free(arr);
        free(arr);
    }
    free((void *)key);
}

static void free_swift_signature(const char *key, void *value, void *ud) {
    (void)key;
    (void)ud;
    cbm_free(CBM_MEM_CLASS_OTHER, value);
}

/* An index-owner record; its key is borrowed from the exact map. */
static void free_index_owner(const char *key, void *value, void *ud) {
    (void)key;
    (void)ud;
    cbm_free(CBM_MEM_CLASS_OTHER, value);
}

static void free_swift_overloads(const char *key, void *value, void *ud) {
    (void)ud;
    qn_array_t *overloads = value;
    cbm_da_free(overloads);
    cbm_free(CBM_MEM_CLASS_OTHER, overloads);
    cbm_free(CBM_MEM_CLASS_OTHER, (void *)key);
}

static void free_vb_folded(const char *key, void *value, void *ud) {
    (void)ud;
    cbm_free(CBM_MEM_CLASS_OTHER, value);
    cbm_free(CBM_MEM_CLASS_OTHER, (void *)key);
}

static void free_vb_base_closure(const char *key, void *value, void *ud) {
    (void)ud;
    vb_base_closure_t *bc = value;
    if (bc) {
        cbm_free(CBM_MEM_CLASS_OTHER, bc->leaves);
        cbm_free(CBM_MEM_CLASS_OTHER, bc->depths);
        cbm_free(CBM_MEM_CLASS_OTHER, bc);
    }
    cbm_free(CBM_MEM_CLASS_OTHER, (void *)key);
}

static void swift_owners_free(swift_owners_t *index) {
    if (!index) {
        return;
    }
    cbm_ht_free(index->by_qn);
    cbm_ht_free(index->by_path);
    cbm_ht_free(index->by_module_path);
    cbm_ht_free(index->return_types);
    cbm_ht_free(index->by_source_root);
    cbm_ht_free(index->by_manifest_root);
    cbm_ht_free(index->by_target_name);
    cbm_pkg_entries_free(&index->targets);
    cbm_arena_destroy(&index->arena);
    cbm_free(CBM_MEM_CLASS_OTHER, index);
}

void cbm_registry_free(cbm_registry_t *r) {
    if (!r) {
        return;
    }
    /* by_name first: its items borrow exact's keys. */
    cbm_ht_foreach(r->by_name, free_qn_array, NULL);
    cbm_ht_free(r->by_name);
    if (r->swift_signatures) {
        cbm_ht_foreach(r->swift_signatures, free_swift_signature, NULL);
        cbm_ht_free(r->swift_signatures);
    }
    if (r->swift_overloads) {
        cbm_ht_foreach(r->swift_overloads, free_swift_overloads, NULL);
        cbm_ht_free(r->swift_overloads);
    }
    swift_owners_free(r->swift_owners);
    cbm_ht_free(r->typed_only); /* keys borrowed from exact */
    cbm_ht_free(r->shared_members);
    if (r->index_owned) {
        cbm_ht_foreach(r->index_owned, free_index_owner, NULL);
        cbm_ht_free(r->index_owned); /* keys borrowed from exact */
    }
    if (r->vb_folded) {
        cbm_ht_foreach(r->vb_folded, free_vb_folded, NULL);
        cbm_ht_free(r->vb_folded);
    }
    if (r->scope_names) {
        cbm_ht_foreach(r->scope_names, free_vb_folded, NULL);
        cbm_ht_free(r->scope_names);
    }
    if (r->file_scope_defs) {
        cbm_ht_free(r->file_scope_defs);
    }
    if (r->vb_base_closures) {
        cbm_ht_foreach(r->vb_base_closures, free_vb_base_closure, NULL);
        cbm_ht_free(r->vb_base_closures);
    }
    /* Same owned-key/owned-value shape as vb_folded. */
    if (r->vb_member_types) {
        cbm_ht_foreach(r->vb_member_types, free_vb_folded, NULL);
        cbm_ht_free(r->vb_member_types);
    }
    if (r->vb_extensions) {
        cbm_ht_foreach(r->vb_extensions, free_vb_folded, NULL);
        cbm_ht_free(r->vb_extensions);
    }
    if (r->vb_module_globals) {
        cbm_ht_foreach(r->vb_module_globals, free_vb_folded, NULL);
        cbm_ht_free(r->vb_module_globals);
    }
    cbm_ht_foreach(r->exact, free_label, NULL);
    cbm_ht_free(r->exact);
    for (int i = 0; i < r->label_pool_n; i++) {
        free(r->label_pool[i]);
    }
    free(r);
}

/* ── Registration ────────────────────────────────────────────────── */

void cbm_registry_keep_path_order(cbm_registry_t *r, const cbm_gbuf_t *gbuf) {
    r->path_order = gbuf;
}

static const char *path_order_key(const cbm_registry_t *r, const char *qualified_name) {
    const cbm_gbuf_node_t *node = cbm_gbuf_find_by_qn(r->path_order, qualified_name);
    return node && node->file_path ? node->file_path : "";
}

/* Move the bucket's last entry behind those of its own file and of the files
 * whose paths come before (cbm_registry_keep_path_order). */
static void place_last_by_path(const cbm_registry_t *r, qn_array_t *arr) {
    int last = arr->count - SKIP_ONE;
    char *qn = arr->items[last];
    const char *path = path_order_key(r, qn);
    int lo = 0;
    int hi = last;
    while (lo < hi) {
        int mid = lo + ((hi - lo) / PAIR_LEN);
        if (strcmp(path_order_key(r, arr->items[mid]), path) <= 0) {
            lo = mid + SKIP_ONE;
        } else {
            hi = mid;
        }
    }
    if (lo == last) {
        return;
    }
    size_t moved = (size_t)(last - lo);
    uint8_t is_test = arr->is_test[last];
    uint8_t lang = arr->lang[last];
    memmove(&arr->items[lo + SKIP_ONE], &arr->items[lo], moved * sizeof(*arr->items));
    memmove(&arr->is_test[lo + SKIP_ONE], &arr->is_test[lo], moved);
    memmove(&arr->lang[lo + SKIP_ONE], &arr->lang[lo], moved);
    arr->items[lo] = qn;
    arr->is_test[lo] = is_test;
    arr->lang[lo] = lang;
}

/* Record `owned_qn` in the by-name bucket for `key`, keeping the bucket's
 * is_test and lang side arrays in step with its entries.
 *
 * No array dedup needed: cbm_registry_add's exact-map check guarantees the QN
 * is new, and it calls this at most once per distinct key. */
static void index_under_name(cbm_registry_t *r, const char *key, const char *owned_qn, bool is_test,
                             CBMLanguage lang) {
    qn_array_t *arr = cbm_ht_get(r->by_name, key);
    if (!arr) {
        arr = calloc(CBM_ALLOC_ONE, sizeof(qn_array_t));
        cbm_ht_set(r->by_name, strdup(key), arr);
    }
    int before = arr->count;
    cbm_da_push(arr, (char *)owned_qn);
    if (arr->count == before) {
        return; /* the name could not be recorded: no verdict to store */
    }
    if (arr->count > arr->is_test_cap) {
        int want = arr->cap > 0 ? arr->cap : arr->count;
        uint8_t *grown =
            cbm_realloc(CBM_MEM_CLASS_DYN_ARRAY, arr->is_test, (size_t)want * sizeof(uint8_t));
        if (grown) {
            arr->is_test = grown;
            uint8_t *grown_lang =
                cbm_realloc(CBM_MEM_CLASS_DYN_ARRAY, arr->lang, (size_t)want * sizeof(uint8_t));
            /* Both side arrays share is_test_cap: on failure it stays below
             * count, and the entry is dropped below. */
            if (grown_lang) {
                arr->lang = grown_lang;
                arr->is_test_cap = want;
            }
        }
    }
    if (arr->count > arr->is_test_cap) {
        /* The verdict can no longer be recomputed from the QN, so an entry
         * without one would be scored as non-test and outrank real code. Drop
         * it instead: one missing candidate beats a wrong winner. The language
         * shares is_test_cap, so the drop covers it as well. */
        arr->count = before;
        cbm_log_warn("registry.verdict_alloc_failed", "key", key);
        return;
    }
    arr->is_test[arr->count - SKIP_ONE] = is_test ? 1 : 0;
    arr->lang[arr->count - SKIP_ONE] =
        (uint8_t)(lang >= 0 && lang < CBM_LANG_COUNT ? lang : CBM_LANG_COUNT);
    if (r->path_order) {
        place_last_by_path(r, arr);
    }
}

static bool registry_label_is_callable(const char *label) {
    return label && (strcmp(label, "Function") == 0 || strcmp(label, "Method") == 0);
}

/* Length of the QN prefix the defs of the caller's file carry: its module QN
 * (cbm_pipeline_fqn_module), minus the trailing `__init__` / `index` segment
 * that symbol QNs drop (pkg/__init__.py defines proj.pkg.f). 0 when there is
 * no module QN or `qualified_name` does not extend that prefix. */
static size_t python_def_prefix_len(const char *module_qn, const char *qualified_name) {
    size_t n = cbm_fqn_module_symbol_scope_len(module_qn, CBM_LANG_PYTHON);
    if (n == 0 || !qualified_name || strncmp(qualified_name, module_qn, n) != 0 ||
        qualified_name[n] != '.') {
        return 0;
    }
    return n;
}

/* Whether `qualified_name` sits inside a def of its OWN file: only prefixes
 * strictly longer than `module_prefix_len` (cbm_pipeline_fqn_symbol_prefix_len
 * of the defining file) count. A package's __init__.py can define a function
 * whose QN equals a submodule's (poetry: layouts/__init__.py `def layout` vs
 * layouts/layout.py), so an unbounded walk read the submodule's classes as
 * that function's locals -- and the answer depended on which file registered
 * first. */
bool cbm_registry_qn_is_function_local(const cbm_registry_t *r, const char *qualified_name,
                                       size_t module_prefix_len) {
    char scope[CBM_SZ_512];
    size_t len = qualified_name ? strlen(qualified_name) : 0;
    size_t floor = module_prefix_len;
    if (!r || floor == 0 || len <= floor || len >= sizeof(scope) || qualified_name[floor] != '.') {
        return false;
    }
    memcpy(scope, qualified_name, len + SKIP_ONE);
    for (char *dot = strrchr(scope, '.'); dot && (size_t)(dot - scope) > floor;
         dot = strrchr(scope, '.')) {
        *dot = '\0';
        if (registry_label_is_callable(cbm_ht_get(r->exact, scope))) {
            return true;
        }
    }
    return false;
}

/* The registry's own copy of `label` (bounded set; linear scan is fine at this
 * size). NULL when the pool is exhausted. */
static const char *registry_intern_label(cbm_registry_t *r, const char *label) {
    const char *interned = NULL;
    for (int i = 0; i < r->label_pool_n; i++) {
        if (strcmp(r->label_pool[i], label) == 0) {
            interned = r->label_pool[i];
            break;
        }
    }
    if (!interned && r->label_pool_n < (int)(sizeof(r->label_pool) / sizeof(r->label_pool[0]))) {
        r->label_pool[r->label_pool_n] = strdup(label);
        interned = r->label_pool[r->label_pool_n];
        r->label_pool_n++;
    }
    return interned;
}

/* The value of a member signature in the typed_only set; any other definition
 * in it has its name there. */
static char registry_signature_mark;
#define REGISTRY_SIGNATURE ((void *)&registry_signature_mark)

/* Record `qualified_name` in the exact map. Returns the registry's owned copy
 * of the QN, or NULL when it is already registered or cannot be recorded. One
 * registered as a member signature so far counts as new and loses that mark
 * (cbm_registry_add_typed_only). */
static const char *registry_add_exact(cbm_registry_t *r, const char *qualified_name,
                                      const char *label) {
    /* Check for duplicate */
    const char *known = cbm_ht_get_key(r->exact, qualified_name);
    if (known) {
        if (!r->typed_only || cbm_ht_get(r->typed_only, known) != REGISTRY_SIGNATURE) {
            return NULL;
        }
        (void)cbm_ht_delete(r->typed_only, known);
    }

    const char *interned = registry_intern_label(r, label);
    if (!interned) {
        return NULL; /* pool exhausted (cannot happen with sane label sets) */
    }
    if (known) {
        cbm_ht_set(r->exact, known, (void *)interned);
        return known;
    }

    /* Store in exact map: QN → interned label. The key is the registry's ONE
     * owned copy of the QN; by_name borrows it (same lifetime) instead
     * of a second strdup — this pair of copies was ~280 MB on the kernel. */
    cbm_ht_set(r->exact, strdup(qualified_name), (void *)interned);
    return cbm_ht_get_key(r->exact, qualified_name);
}

/* Only the exact map stores a label: the name buckets and the other side tables
 * hold the QN, and read its label through the exact map. */
void cbm_registry_relabel(cbm_registry_t *r, const char *qualified_name, const char *from,
                          const char *to) {
    const char *have = cbm_registry_label_of(r, qualified_name);
    if (!have || !from || !to || strcmp(have, from) != 0) {
        return;
    }
    const char *interned = registry_intern_label(r, to);
    if (interned) {
        /* The owned key again: the name buckets borrow it. */
        cbm_ht_set(r->exact, cbm_ht_get_key(r->exact, qualified_name), (void *)interned);
    }
}

/* ── VB.NET case-insensitive names ───────────────────────────────── */

/* ASCII-fold the `len` bytes of `name` into `out` (`cap` bytes). False when
 * they do not fit. VB.NET identifiers are case-insensitive: `Calculate`,
 * `CALCULATE` and `calculate` name one symbol. */
static bool vb_fold(const char *name, size_t len, char *out, size_t cap) {
    if (!name || len + SKIP_ONE > cap) {
        return false;
    }
    for (size_t i = 0; i < len; i++) {
        unsigned char c = (unsigned char)name[i];
        out[i] = (char)(c >= 'A' && c <= 'Z' ? c - 'A' + 'a' : c);
    }
    out[len] = '\0';
    return true;
}

/* Record the by_name spelling of a VB.NET definition under its folded form.
 * Two spellings that fold alike (`Run`, `RUN`) keep the strcmp-smaller one,
 * so the table does not depend on registration order; folding keeps the
 * length, so the kept spelling is overwritten in place. */
static void vb_index_folded(cbm_registry_t *r, const char *spelling) {
    char folded[CBM_SZ_512];
    size_t len = strlen(spelling);
    if (!vb_fold(spelling, len, folded, sizeof(folded))) {
        return;
    }
    if (!r->vb_folded) {
        r->vb_folded = cbm_ht_create(CBM_SZ_512);
        if (!r->vb_folded) {
            return;
        }
    }
    char *have = cbm_ht_get(r->vb_folded, folded);
    if (have) {
        if (strcmp(spelling, have) < 0) {
            memcpy(have, spelling, len);
        }
        return;
    }
    char *key = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, folded);
    char *value = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, spelling);
    if (!key || !value) {
        if (key) {
            cbm_free(CBM_MEM_CLASS_OTHER, key);
        }
        if (value) {
            cbm_free(CBM_MEM_CLASS_OTHER, value);
        }
        return;
    }
    cbm_ht_set(r->vb_folded, key, value);
}

/* Respell each dot segment of a VB.NET `callee` the way a VB.NET definition
 * spells it (`helpers.format` -> `Helpers.Format`) into `out`; a segment no
 * definition folds to (a local variable) stays as written. False when nothing
 * changes or the result does not fit. */
static bool vb_canonical_callee(const cbm_registry_t *r, const char *callee, char *out,
                                size_t cap) {
    if (!r->vb_folded || !callee) {
        return false;
    }
    size_t o = 0;
    bool changed = false;
    const char *seg = callee;
    for (;;) {
        size_t len = strcspn(seg, ".");
        const char *dot = seg[len] == '.' ? seg + len : NULL;
        char folded[CBM_SZ_512];
        const char *canon = vb_fold(seg, len, folded, sizeof(folded))
                                ? (const char *)cbm_ht_get(r->vb_folded, folded)
                                : NULL;
        /* o < cap holds here, so cap - o - SKIP_ONE cannot wrap: room for the
         * segment plus its '.' or the terminating NUL. */
        if (len >= cap - o - SKIP_ONE) {
            return false;
        }
        if (canon && strncmp(canon, seg, len) != 0) {
            changed = true;
        }
        memcpy(out + o, canon ? canon : seg, len);
        o += len;
        if (!dot) {
            break;
        }
        out[o++] = '.';
        seg = dot + SKIP_ONE;
    }
    out[o] = '\0';
    return changed;
}

void cbm_registry_add(cbm_registry_t *r, const char *name, const char *qualified_name,
                      const char *label, bool is_test) {
    cbm_registry_add_lang_in_module(r, name, qualified_name, label, CBM_LANG_COUNT, 0, is_test);
}

void cbm_registry_add_lang(cbm_registry_t *r, const char *name, const char *qualified_name,
                           const char *label, CBMLanguage lang, bool is_test) {
    cbm_registry_add_lang_in_module(r, name, qualified_name, label, lang, 0, is_test);
}

/* Python nests defs: a def or class declared in a function body -- a closure,
 * an app factory's route handler, a local class and its methods -- is a local
 * of that function, and its QN extends the function's
 * (proj.mod.create_app.index). No code outside the function can name it, so it
 * stays out of the short-name index: the weak name strategies (unique_name,
 * suffix_match) must not offer django's per-test `class MyModelAdmin` or a
 * decorator's `def wrapper` to a caller in another function or file. The exact
 * map still holds it, for LSP targets and cbm_registry_resolve_lexical. One
 * file's defs register parent first, so the enclosing function is already in
 * the exact map when its locals arrive; the walk never leaves the symbol's own
 * file (`module_prefix_len`, cbm_pipeline_fqn_symbol_prefix_len of the defining
 * file; 0 = no local detection).
 * Gated to Python: probing every prefix of every symbol would cost a kernel
 * index seconds for nothing. */
void cbm_registry_add_lang_in_module(cbm_registry_t *r, const char *name,
                                     const char *qualified_name, const char *label,
                                     CBMLanguage lang, size_t module_prefix_len, bool is_test) {
    if (!r || !qualified_name || !label) {
        return;
    }
    if (lang == CBM_LANG_PYTHON &&
        cbm_registry_qn_is_function_local(r, qualified_name, module_prefix_len)) {
        (void)registry_add_exact(r, qualified_name, label);
        return;
    }
    const char *owned_qn = registry_add_exact(r, qualified_name, label);
    if (!owned_qn) {
        return;
    }
    size_t qn_len = strlen(owned_qn);
    if ((lang == CBM_LANG_C || lang == CBM_LANG_CPP || lang == CBM_LANG_CUDA) &&
        module_prefix_len > 0 && module_prefix_len < qn_len && owned_qn[module_prefix_len] == '.') {
        const char *last = strrchr(owned_qn, '.');
        if (last == owned_qn + module_prefix_len) {
            if (!r->file_scope_defs) {
                r->file_scope_defs = cbm_ht_create(CBM_SZ_1K);
            }
            if (r->file_scope_defs) {
                cbm_ht_set(r->file_scope_defs, owned_qn, (void *)owned_qn);
            }
        }
        for (const char *seg = owned_qn + module_prefix_len + SKIP_ONE; seg < last;) {
            const char *end = strchr(seg, '.');
            const char *args = memchr(seg, '<', (size_t)(end - seg));
            size_t seg_len = (size_t)((args ? args : end) - seg);
            char scope[CBM_SZ_256];
            if (seg_len > 0 && seg_len < sizeof(scope)) {
                memcpy(scope, seg, seg_len);
                scope[seg_len] = '\0';
                if (!r->scope_names) {
                    r->scope_names = cbm_ht_create(CBM_SZ_256);
                }
                if (r->scope_names && !cbm_ht_get(r->scope_names, scope)) {
                    char *key = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, scope);
                    char *value = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, scope);
                    if (key && value) {
                        cbm_ht_set(r->scope_names, key, value);
                    } else {
                        if (key) {
                            cbm_free(CBM_MEM_CLASS_OTHER, key);
                        }
                        if (value) {
                            cbm_free(CBM_MEM_CLASS_OTHER, value);
                        }
                    }
                }
            }
            seg = end + SKIP_ONE;
        }
    }

    /* Index the symbol under the QN's last dot segment, and additionally under
     * the name its caller passed when that segment carries a '#' fence.
     *
     * The derived key is the one every language has always used and it stays
     * unconditional, so a grammar whose QNs carry no '#' is byte-identical to
     * before this commit. The second key exists for one shape: a fenced tail is
     * a literal string no bare callee is ever written as. A QN such as
     * "proj.lib.add#cfg(test)" (Rust cfg twins were minted that way until they
     * became variants of one definition) would otherwise be filed under the
     * whole string "add#cfg(test)" — simple_name() has no '#' handling — where
     * no bare `add` callee could reach it.
     *
     * Gating on the fence rather than on the file's language is what makes
     * "unchanged for every other grammar" checkable instead of asserted. Every
     * by-name lookup keys through simple_name(), which splits on '.' and "::"
     * only, so a passed name that differs from the derived key by anything
     * OTHER than a fence is a key no lookup can reach: an HCL block's
     * "resource.aws_instance.web" and a TOML table's "tool.poetry.dependencies"
     * are both already indexed under the tail a reference spells, and adding
     * their dotted form would only widen the bucket the scorer walks.
     *
     * `name` is NULL or empty only for callers that have no symbol name to
     * give; those have the derived key and nothing else.
     *
     * A signature-qualified callable (#2061) is indexed by its bare `name` in
     * place of the derived key, so every overload shares one bucket; any other
     * QN keeps its historical last-segment key. */
    const char *derived = simple_name(qualified_name);
    const char *primary =
        name && cbm_qn_callable_base_len_named(owned_qn, name) < strlen(owned_qn) ? name : derived;
    index_under_name(r, primary, owned_qn, is_test, lang);
    if (lang == CBM_LANG_RUST && cbm_label_is_type_like(label)) {
        qn_array_t *named = cbm_ht_get(r->by_name, primary);
        if (named) {
            named->has_rust_type = true;
        }
    }
    if (lang == CBM_LANG_VISUALBASIC) {
        vb_index_folded(r, primary);
    }
    /* '#' is a QN fence; no extractor mints one for a REGISTERED definition
     * today (Rust cfg twins are variants of one plain QN; a C macro's QN ends in
     * "#macro", but Macro is no registry label, so it never gets here). A
     * grammar that starts
     * minting a '#' opts into this second key by doing so, whatever it means by
     * the fence: its symbols become reachable under the passed name as well,
     * and they share that name's bucket with everything else filed under it.
     * The passed name is compared with the key already written: a
     * signature-qualified callable is filed under `name` already, and its
     * capped suffix may carry a '#' of its own. */
    if (name && name[0] && strchr(derived, '#') && strcmp(name, primary) != 0) {
        index_under_name(r, name, owned_qn, is_test, lang);
    }
    if (lang == CBM_LANG_SCALA && !r->scala_object_fences) {
        size_t derived_len = strlen(derived);
        r->scala_object_fences = seg_len_without_object_fence(derived, derived_len) != derived_len;
    }
}

static void swift_index_overload(cbm_registry_t *r, const char *qn, const char *owned) {
    if (!r->swift_overloads) {
        r->swift_overloads = cbm_ht_create(CBM_SZ_512);
    }
    if (!r->swift_overloads) {
        return;
    }
    size_t base_len = cbm_qn_callable_base_len(qn);
    char *base = cbm_alloc(CBM_MEM_CLASS_OTHER, base_len + SKIP_ONE);
    if (!base) {
        return;
    }
    memcpy(base, qn, base_len);
    base[base_len] = '\0';
    qn_array_t *overloads = cbm_ht_get(r->swift_overloads, base);
    if (!overloads) {
        overloads = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*overloads));
        if (!overloads) {
            cbm_free(CBM_MEM_CLASS_OTHER, base);
            return;
        }
        cbm_ht_set(r->swift_overloads, base, overloads);
    } else {
        cbm_free(CBM_MEM_CLASS_OTHER, base);
    }
    for (int i = 0; i < overloads->count; i++) {
        if (overloads->items[i] == owned) {
            return;
        }
    }
    cbm_da_push(overloads, (char *)owned);
}

void cbm_registry_set_swift_signature(cbm_registry_t *r, const char *qualified_name,
                                      uint64_t default_mask, uint8_t param_count,
                                      const char *selector) {
    if (!r || !qualified_name) {
        return;
    }
    const char *owned = cbm_ht_get_key(r->exact, qualified_name);
    if (!owned) {
        return;
    }
    if (!r->swift_signatures) {
        r->swift_signatures = cbm_ht_create(CBM_SZ_512);
        if (!r->swift_signatures) {
            return;
        }
    }
    const char *text =
        selector ? selector : qualified_name + cbm_qn_callable_base_len(qualified_name);
    swift_signature_t *sig = cbm_alloc(CBM_MEM_CLASS_OTHER, sizeof(*sig) + strlen(text) + SKIP_ONE);
    if (!sig) {
        return;
    }
    sig->defaults = default_mask;
    sig->count = param_count;
    memcpy(sig->selector, text, strlen(text) + SKIP_ONE);
    cbm_free(CBM_MEM_CLASS_OTHER, cbm_ht_get(r->swift_signatures, owned));
    cbm_ht_set(r->swift_signatures, owned, sig);
    swift_index_overload(r, qualified_name, owned);
}

/* A generated member (a Java record's implicit accessor) is a definition the
 * source never spells: no call names it except through its owner's type. The
 * exact map holds it for the LSP targets and the import/same-module lookups,
 * as it holds a Python function's locals; the by-name index does not, so no
 * unique_name / suffix_match / field_type_hint / fuzzy guess can land on it. */
void cbm_registry_add_qn_only(cbm_registry_t *r, const char *qualified_name, const char *label) {
    if (!r || !qualified_name || !label) {
        return;
    }
    (void)registry_add_exact(r, qualified_name, label);
}

/* ── Name-strategy exclusion ─────────────────────────────────────────
 * A definition an extractor adds for typed rules alone (cbm.h
 * CBM_PROP_TYPED_ONLY) is reached through typed rules only. It is held in the exact
 * map, so a typed resolver's target resolves to its node, and in this set; it
 * is never in the short-name index, so unique_name, suffix_match,
 * qualified_suffix, field_type_hint and fuzzy never see it, and in the textual
 * strategies that read the exact map (import map, same module) a lookup that
 * lands on it is a miss, so each goes on to its own fallback
 * (import_map_suffix, the suffix retry). The name strategies therefore answer
 * exactly as they do without the node, in every language. A `signature` (a
 * TypeScript member declared without a body) yields to another file's definition
 * of its QN, whichever comes first (registry_add_exact): the graph keeps that
 * definition's node (graph_buffer.c gb_name_claim). */
void cbm_registry_add_typed_only(cbm_registry_t *r, const char *qualified_name, const char *label,
                                 bool signature) {
    if (!r || !qualified_name || !label) {
        return;
    }
    const char *owned = registry_add_exact(r, qualified_name, label);
    if (!owned) {
        return;
    }
    if (!r->typed_only) {
        r->typed_only = cbm_ht_create(CBM_SZ_64);
        if (!r->typed_only) {
            return;
        }
    }
    cbm_ht_set(r->typed_only, owned, signature ? REGISTRY_SIGNATURE : (void *)owned);
}

static bool registry_is_typed_only(const cbm_registry_t *r, const char *qualified_name) {
    return r->typed_only && qualified_name && cbm_ht_get(r->typed_only, qualified_name) != NULL;
}

/* An index-owner record: the makers of one QN, each its symbol scope length
 * and language, at most two, kept sorted (scope length, then language), so
 * the record is the same whatever order the routes register in. Two makers of
 * one QN (index.svelte and index.ts both defining `helper`) both stand; a
 * third distinct maker is the rare case the record cannot hold, and the two
 * smallest stay. One small owned record per QN an index file defines: few
 * exist, and it holds on any pointer width. */
enum { INDEX_OWNER_MAKERS = 2 };

typedef struct {
    size_t scope_len;
    CBMLanguage lang;
} index_maker_t;

typedef struct {
    int count;
    index_maker_t maker[INDEX_OWNER_MAKERS];
} index_owner_t;

static int index_maker_cmp(index_maker_t a, index_maker_t b) {
    if (a.scope_len != b.scope_len) {
        return a.scope_len < b.scope_len ? -1 : 1;
    }
    return a.lang == b.lang ? 0 : (a.lang < b.lang ? -1 : 1);
}

/* Insert `m` in sorted order; a full record keeps its smallest makers. */
static void index_owner_add(index_owner_t *o, index_maker_t m) {
    int at = 0;
    while (at < o->count && index_maker_cmp(o->maker[at], m) < 0) {
        at++;
    }
    if ((at < o->count && index_maker_cmp(o->maker[at], m) == 0) || at >= INDEX_OWNER_MAKERS) {
        return;
    }
    int last = o->count < INDEX_OWNER_MAKERS ? o->count : INDEX_OWNER_MAKERS - SKIP_ONE;
    for (int i = last; i > at; i--) {
        o->maker[i] = o->maker[i - SKIP_ONE];
    }
    o->maker[at] = m;
    if (o->count < INDEX_OWNER_MAKERS) {
        o->count++;
    }
}

void cbm_registry_note_stem_owner(cbm_registry_t *r, const char *qualified_name,
                                  const char *project, const char *rel_path, CBMLanguage lang) {
    const char *stem = NULL;
    size_t len = cbm_fqn_path_stem(rel_path, &stem);
    /* `__init__` is not recorded: a Python package's lookup keeps its one
     * scope unfiltered (lang_scope_len), and an index lookup must not take
     * what __init__.py made. */
    if (!r || !qualified_name || !cbm_fqn_stem_left_out(stem, len) || stem[0] == '_' || lang < 0 ||
        lang >= CBM_LANG_COUNT) {
        return;
    }
    size_t scope_len = cbm_pipeline_fqn_symbol_prefix_len(project, rel_path);
    const char *owned = cbm_ht_get_key(r->exact, qualified_name);
    if (!owned || scope_len == 0) {
        return;
    }
    if (!r->index_owned) {
        r->index_owned = cbm_ht_create(CBM_SZ_64);
        if (!r->index_owned) {
            return;
        }
    }
    index_owner_t *o = (index_owner_t *)cbm_ht_get(r->index_owned, owned);
    if (!o) {
        o = (index_owner_t *)cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*o));
        if (!o) {
            return;
        }
        cbm_ht_set(r->index_owned, owned, o);
    }
    index_owner_add(o, (index_maker_t){scope_len, lang});
}

/* Whether THIS index file made the definition `qn`: an index file whose
 * symbol scope is the caller's (`scope_len`: a deeper index file, such as
 * src/session/index.ts under src/index.ts's scope, never counts), in the
 * caller's language (any language when `lang` is unknown). The language
 * tells index.ts, index.svelte and index.css apart: same-stem files share
 * their module QN. */
static bool index_file_made(const cbm_registry_t *r, const char *qn, size_t scope_len,
                            CBMLanguage lang) {
    const index_owner_t *o =
        r->index_owned && qn ? (const index_owner_t *)cbm_ht_get(r->index_owned, qn) : NULL;
    bool any_lang = lang < 0 || lang >= CBM_LANG_COUNT;
    for (int i = 0; o && i < o->count; i++) {
        if (o->maker[i].scope_len == scope_len && (any_lang || o->maker[i].lang == lang)) {
            return true;
        }
    }
    return false;
}

bool cbm_def_props_typed_only(const char *const *extra_props) {
    for (const char *const *kv = extra_props; kv && kv[0] && kv[SKIP_ONE]; kv += PAIR_LEN) {
        if (strcmp(kv[0], CBM_PROP_TYPED_ONLY) == 0 &&
            strcmp(kv[SKIP_ONE], CBM_TYPED_ONLY_TRUE) == 0) {
            return true;
        }
    }
    return false;
}

bool cbm_node_props_typed_only(const char *properties_json) {
    /* The key as the definition passes write it: "typed_only":"true". */
    return properties_json && strstr(properties_json, "\"" CBM_PROP_TYPED_ONLY
                                                      "\":\"" CBM_TYPED_ONLY_TRUE "\"") != NULL;
}

bool cbm_node_props_shared_member(const char *properties_json) {
    return properties_json && strstr(properties_json, "\"" CBM_PROP_SHARED_MEMBER "\":") != NULL;
}

void cbm_registry_note_shared_member(cbm_registry_t *r, const char *qualified_name) {
    const char *owned = r && qualified_name ? cbm_ht_get_key(r->exact, qualified_name) : NULL;
    if (!owned) {
        return;
    }
    r->shared_members = r->shared_members ? r->shared_members : cbm_ht_create(CBM_SZ_64);
    if (r->shared_members) {
        cbm_ht_set(r->shared_members, owned, (void *)owned);
    }
}

#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
static _Atomic uint64_t g_shared_member_work; /* questions, and bytes read for them */
uint64_t cbm_registry_test_shared_member_work(void) {
    return atomic_load_explicit(&g_shared_member_work, memory_order_relaxed);
}
#define SHARED_MEMBER_WORK(n) \
    atomic_fetch_add_explicit(&g_shared_member_work, (uint64_t)(n), memory_order_relaxed)
#else
#define SHARED_MEMBER_WORK(n) ((void)0)
#endif

/* Two files can define one qualified name; the node is that of one of them, on every
 * route, and its mark counts. */
bool cbm_registry_is_shared_member(const cbm_registry_t *r, const cbm_gbuf_t *graph,
                                   const char *qualified_name) {
    if (!r || !r->shared_members || !qualified_name ||
        !cbm_ht_get(r->shared_members, qualified_name)) {
        return false;
    }
    const cbm_gbuf_node_t *node = cbm_gbuf_find_by_qn(graph, qualified_name);
    SHARED_MEMBER_WORK(SKIP_ONE +
                       (node && node->properties_json ? strlen(node->properties_json) : 0));
    return node && cbm_node_props_shared_member(node->properties_json);
}

bool cbm_def_props_signature(const char *const *extra_props) {
    for (const char *const *kv = extra_props; kv && kv[0] && kv[SKIP_ONE]; kv += PAIR_LEN) {
        if (strcmp(kv[0], CBM_PROP_GENERATED) == 0 && strcmp(kv[SKIP_ONE], "signature") == 0) {
            return true;
        }
    }
    return false;
}

bool cbm_node_props_signature(const char *properties_json) {
    return properties_json &&
           strstr(properties_json, "\"" CBM_PROP_GENERATED "\":\"signature\"") != NULL;
}

bool cbm_def_props_generated(const char *const *extra_props) {
    for (const char *const *kv = extra_props; kv && kv[0] && kv[SKIP_ONE]; kv += PAIR_LEN) {
        if (strcmp(kv[0], CBM_PROP_GENERATED) == 0) {
            return true;
        }
    }
    return false;
}

bool cbm_node_props_generated(const char *properties_json) {
    /* The key as the definition passes write it: "generated":"<value>". */
    return properties_json && strstr(properties_json, "\"" CBM_PROP_GENERATED "\":\"") != NULL;
}

/* ── Lookup ──────────────────────────────────────────────────────── */

bool cbm_registry_exists(const cbm_registry_t *r, const char *qn) {
    if (!r || !qn) {
        return false;
    }
    return cbm_ht_get(r->exact, qn) != NULL;
}

const char *cbm_registry_label_of(const cbm_registry_t *r, const char *qn) {
    if (!r || !qn) {
        return NULL;
    }
    return cbm_ht_get(r->exact, qn);
}

const char *cbm_registry_value_target(const cbm_registry_t *r, const char *qn) {
    const char *label = cbm_registry_label_of(r, qn);
    if (!label || strcmp(label, "Method") != 0) {
        return qn;
    }
    char twin[CBM_SZ_1K];
    int n = snprintf(twin, sizeof(twin), "%s#field", qn);
    if (n < 0 || (size_t)n >= sizeof(twin)) {
        return qn;
    }
    const char *owned = cbm_ht_get_key(r->exact, twin);
    return owned ? owned : qn;
}

bool cbm_registry_field_beside_method(const cbm_registry_t *r, const char *qn, const char *name) {
    static const char fence[] = "#field";
    if (!r || !qn || !name) {
        return false;
    }
    size_t len = strlen(qn);
    size_t name_len = strlen(name);
    size_t fence_len = sizeof(fence) - 1;
    char twin[CBM_SZ_1K];
    if (len <= fence_len + name_len || len - fence_len >= sizeof(twin) ||
        strcmp(qn + len - fence_len, fence) != 0) {
        return false;
    }
    size_t twin_len = len - fence_len;
    if (qn[twin_len - name_len - 1] != '.' ||
        strncmp(qn + twin_len - name_len, name, name_len) != 0) {
        return false;
    }
    memcpy(twin, qn, twin_len);
    twin[twin_len] = '\0';
    const char *label = cbm_registry_label_of(r, twin);
    return label && strcmp(label, "Method") == 0;
}

/* Python evaluates a class statement's bases in the namespace of the body
 * that encloses it. For a class nested in a class, a bare base naming a class
 * defined EARLIER in that same class body is that sibling
 * (`class IntegrityError(DatabaseError)` in sqlalchemy's asyncpg adapter),
 * whatever same-named classes the project has elsewhere. A sibling defined
 * later is not bound yet when the base is evaluated. Exact lookups only. */
const char *cbm_registry_resolve_python_class_body_base(const cbm_registry_t *r,
                                                        const cbm_gbuf_t *gb, const char *class_qn,
                                                        const char *base, CBMLanguage lang) {
    if (lang != CBM_LANG_PYTHON || !r || !gb || !class_qn || !base || !base[0] ||
        strchr(base, '.')) {
        return NULL;
    }
    const char *dot = strrchr(class_qn, '.');
    if (!dot || dot == class_qn) {
        return NULL;
    }
    char sibling[CBM_SZ_1K];
    int enclosing_len = (int)(dot - class_qn);
    int n = snprintf(sibling, sizeof(sibling), "%.*s", enclosing_len, class_qn);
    if (n < 0 || (size_t)n >= sizeof(sibling) ||
        !cbm_label_is_type_like(cbm_registry_label_of(r, sibling))) {
        return NULL; /* not nested in a class body (module level, or a def) */
    }
    n = snprintf(sibling, sizeof(sibling), "%.*s.%s", enclosing_len, class_qn, base);
    if (n < 0 || (size_t)n >= sizeof(sibling) || strcmp(sibling, class_qn) == 0) {
        return NULL;
    }
    const char *owned = cbm_ht_get_key(r->exact, sibling);
    /* The base is spelled by its name: never a definition only typed rules
     * reach (CBM_PROP_TYPED_ONLY). */
    if (!owned || !cbm_label_is_type_like(cbm_registry_label_of(r, owned)) ||
        registry_is_typed_only(r, owned)) {
        return NULL;
    }
    const cbm_gbuf_node_t *cls = cbm_gbuf_find_by_qn(gb, class_qn);
    const cbm_gbuf_node_t *sib = cbm_gbuf_find_by_qn(gb, owned);
    if (!cls || !sib || !cls->file_path || !sib->file_path ||
        strcmp(cls->file_path, sib->file_path) != 0 || sib->start_line >= cls->start_line) {
        return NULL;
    }
    return owned;
}

int cbm_registry_find_by_name(const cbm_registry_t *r, const char *name, const char ***out,
                              int *count) {
    if (!r || !out || !count) {
        return CBM_NOT_FOUND;
    }
    qn_array_t *arr = cbm_ht_get(r->by_name, name);
    if (arr && arr->count > 0) {
        *out = (const char **)arr->items;
        *count = arr->count;
    } else {
        *out = NULL;
        *count = 0;
    }
    return 0;
}

const char *cbm_registry_unique_field_qn(const cbm_registry_t *r, const char *member_name) {
    /* A member name that exactly one Field in the whole project carries names
     * that Field without any choice being made. This is what an untyped C
     * member access may still bind: the defect in bare-name member resolution
     * was the arbitrary pick among SEVERAL same-named members (kernel: 359,236
     * of the edges a typed-only rule dropped were onto such a unique name).
     * Only Fields are candidates -- a function or variable of the same name
     * can never be what `a.b` means -- and two of them bind nothing. */
    const char **qns = NULL;
    int count = 0;
    if (!member_name || cbm_registry_find_by_name(r, member_name, &qns, &count) != 0 || !qns) {
        return NULL;
    }
    const char *only = NULL;
    for (int i = 0; i < count; i++) {
        const char *label = qns[i] ? cbm_registry_label_of(r, qns[i]) : NULL;
        if (!label || strcmp(label, "Field") != 0) {
            continue;
        }
        if (only) {
            return NULL;
        }
        only = qns[i];
    }
    return only;
}

bool cbm_registry_has_type_named(const cbm_registry_t *r, const char *name) {
    if (!r || !name || !name[0]) {
        return false;
    }
    const char **qns = NULL;
    int count = 0;
    cbm_registry_find_by_name(r, name, &qns, &count);
    for (int i = 0; i < count; i++) {
        if (cbm_label_is_type_like(cbm_registry_label_of(r, qns[i]))) {
            return true;
        }
    }
    return false;
}

int cbm_registry_size(const cbm_registry_t *r) {
    return r ? (int)cbm_ht_count(r->exact) : 0;
}

/* ── Resolution ──────────────────────────────────────────────────── */

static const char *import_map_lookup(const char *name, const char **keys, const char **vals,
                                     int count) {
    if (!keys || !vals || count <= 0)
        return NULL;
    if (_import_map_cache)
        return (const char *)cbm_ht_get(_import_map_cache, name);
    for (int i = 0; i < count; i++) {
        if (keys[i] && strcmp(keys[i], name) == 0)
            return vals[i];
    }
    return NULL;
}

/* Strategy 1: Import map lookup (exact → suffix fallback) */
static cbm_resolution_t resolve_import_map(const cbm_registry_t *r, const char *prefix,
                                           const char *suffix, const char **keys, const char **vals,
                                           int map_count) {
    if (!keys || !vals || map_count <= 0) {
        return empty_result();
    }
    /* A wildcard import (`import pkg._`, `import pkg.*`, `from m import *`)
     * binds no local name: its "*" entry only makes the package
     * import-reachable for the strategies below. Scala operators are method
     * calls, so `a * b` has the callee "*" and must not bind to the
     * wildcard's target (#2360). */
    if (strcmp(prefix, "*") == 0) {
        return empty_result();
    }

    const char *resolved = import_map_lookup(prefix, keys, vals, map_count);
    if (!resolved) {
        return empty_result();
    }

    /* Build candidate: resolved.suffix or resolved.prefix.
     * When the callee has a dot ("pkg.Func"), prefix="pkg" is the import key
     * and suffix="Func" is the function name, so the target QN is
     * resolved.Func. When the callee is bare ("requireAdmin"), prefix IS the
     * function name and suffix is NULL, so the target QN must be
     * resolved.requireAdmin — not just resolved, which would point at the
     * module node and miss the function entirely. */
    /* Direct hit ONLY for suffix-less callees (an aliased direct-symbol
     * import called bare: `from m import f as g; g()` — #875/#979; Yui
     * `import execute as bridge_execute`). With a suffix present
     * (`imported.method()`), returning the bare base here would swallow
     * the suffix and bind the call to the imported symbol's own node
     * (a Variable/Class/module) instead of base.method — exactly the
     * mis-resolution the comment above warns about. That regressed
     * django-scale graphs by ~11K CALLS/TESTS edges (Signal.send calls
     * degraded to edges onto the signal variables themselves). #1000 */
    if (!suffix || !suffix[0]) {
        const char *direct = cbm_ht_get_key(r->exact, resolved);
        if (direct && !registry_is_typed_only(r, direct)) {
            return (cbm_resolution_t){direct, "import_map", CONF_IMPORT_MAP, REG_RESOLVED};
        }
    }
    char candidate[CBM_SZ_512];
    const char *stored_key = NULL;
    /* Scala: an import binds the class, but `Owner.m()` on the class's name is
     * a call into its companion object, Owner#object -- tried first, because
     * the term `Owner` is the object even where the class has a same-named
     * member (cats `Chain.concat(a, b)` is the object's, not Chain#concat). */
    if (r->scala_object_fences && suffix && suffix[0]) {
        int n = snprintf(candidate, sizeof(candidate), "%s" CBM_SCALA_OBJECT_QN_SUFFIX ".%s",
                         resolved, suffix);
        stored_key =
            n > 0 && n < (int)sizeof(candidate) ? cbm_ht_get_key(r->exact, candidate) : NULL;
        /* A typed-only companion member is a miss, as below. */
        if (stored_key && !registry_is_typed_only(r, stored_key)) {
            return (cbm_resolution_t){stored_key, "import_map", CONF_IMPORT_MAP, REG_RESOLVED};
        }
    }
    if (suffix && suffix[0]) {
        snprintf(candidate, sizeof(candidate), "%s.%s", resolved, suffix);
    } else {
        snprintf(candidate, sizeof(candidate), "%s.%s", resolved, prefix);
    }
    /* Use cbm_ht_get_key to get the persistent heap-owned key string. A
     * typed-only definition (cbm_registry_add_typed_only) is a miss here, as
     * if it were not defined: the suffix fallback below still runs. */
    stored_key = cbm_ht_get_key(r->exact, candidate);
    if (stored_key && !registry_is_typed_only(r, stored_key)) {
        return (cbm_resolution_t){stored_key, "import_map", CONF_IMPORT_MAP, REG_RESOLVED};
    }

    /* import_map_suffix fallback: find a QN starting with resolved+"." and
     * ending with "."+suffix. Any such QN's last segment equals the last
     * segment of suffix, so probe the by_name index and tail-check the (few)
     * candidates instead of cbm_ht_foreach over the WHOLE exact table — that
     * scan ran per unresolved call and dominated elasticsearch's resolve
     * phase (94% of samples: 700k-entry foreach + strlen per entry). */
    if (suffix && suffix[0]) {
        char resolved_dot[CBM_SZ_512];
        char dot_suffix[CBM_SZ_256];
        snprintf(resolved_dot, sizeof(resolved_dot), "%s.", resolved);
        snprintf(dot_suffix, sizeof(dot_suffix), ".%s", suffix);
        qn_array_t *arr = cbm_ht_get(r->by_name, simple_name(suffix));
        if (arr) {
            size_t rd_len = strlen(resolved_dot);
            size_t ds_len = strlen(dot_suffix);
            size_t r_len = strlen(resolved);
            for (int i = 0; i < arr->count; i++) {
                const char *qn = arr->items[i];
                size_t klen = strlen(qn);
                /* ... or under its companion object, resolved#object. */
                bool under_object =
                    r->scala_object_fences && klen >= r_len + OBJECT_FENCE_LEN + 1 + ds_len &&
                    strncmp(qn, resolved, r_len) == 0 &&
                    memcmp(qn + r_len, CBM_SCALA_OBJECT_QN_SUFFIX ".", OBJECT_FENCE_LEN + 1) == 0;
                if ((under_object ||
                     (klen >= rd_len + ds_len && strncmp(qn, resolved_dot, rd_len) == 0)) &&
                    strcmp(qn + klen - ds_len, dot_suffix) == 0) {
                    return (cbm_resolution_t){qn, "import_map_suffix", CONF_IMPORT_MAP_SUFFIX,
                                              REG_RESOLVED};
                }
            }
        }
    }
    return empty_result();
}

/* Exact same-module lookup without ever hashing a truncated candidate. The
 * long path uses the canonical short-name bucket, not heuristic name limits. */
static const char *same_module_candidate(const cbm_registry_t *r, const char *module_qn,
                                         size_t scope_len, const char *name) {
    if (!module_qn || !name)
        return NULL;
    size_t name_len = strlen(name);
    char candidate[CBM_SZ_512];
    if (scope_len < sizeof(candidate) && name_len < sizeof(candidate) - scope_len - 1) {
        memcpy(candidate, module_qn, scope_len);
        candidate[scope_len] = '.';
        memcpy(candidate + scope_len + 1, name, name_len + 1);
        /* A typed-only definition is a miss, as if it were not defined: the
         * suffix retry still runs (cbm_registry_add_typed_only). */
        const char *hit = cbm_ht_get_key(r->exact, candidate);
        return hit && !registry_is_typed_only(r, hit) ? hit : NULL;
    }
    qn_array_t *arr = (qn_array_t *)cbm_ht_get(r->by_name, simple_name(name));
    if (!arr)
        return NULL;
    for (int i = 0; i < arr->count; i++) {
        const char *qn = arr->items[i];
        if (!qn)
            continue;
        size_t qn_len = strlen(qn);
        if (qn_len > scope_len && qn_len - scope_len - 1 == name_len &&
            memcmp(qn, module_qn, scope_len) == 0 && qn[scope_len] == '.' &&
            memcmp(qn + scope_len + 1, name, name_len) == 0)
            return qn;
    }
    return NULL;
}

/* Compare the actual target file, including the directory of relative
 * imports. A bare package name alone cannot justify an arbitrary suffix hit. */
static bool js_module_matches(const char *rel, const char *path, const char *target) {
    if (!rel || !path || !*path || !target)
        return false;
    if (specifier_is_relative(path)) {
        const char *slash = strrchr(rel, '/');
        size_t prefix = slash ? (size_t)(slash - rel + 1) : 0;
        while (strncmp(path, "../", 3) == 0 || strcmp(path, "..") == 0) {
            if (!prefix)
                return false;
            --prefix;
            while (prefix && rel[prefix - 1] != '/')
                --prefix;
            path += path[2] ? 3 : 2;
        }
        if (strncmp(path, "./", 2) == 0)
            path += 2;
        if (strncmp(rel, target, prefix))
            return false;
        target += prefix;
    } else {
        target = path_basename(target);
    }
    size_t n = strlen(path);
    if (strncmp(target, path, n))
        return false;
    const char *tail = target + n;
    if (!*tail)
        return true;
    if (!strncmp(tail, "/index.", 7))
        tail += 6;
    else if (!n && !strncmp(tail, "index.", 6))
        tail += 5;
    return !strcmp(tail, ".js") || !strcmp(tail, ".ts") || !strcmp(tail, ".cjs") ||
           !strcmp(tail, ".mjs") || !strcmp(tail, ".tsx") || !strcmp(tail, ".jsx");
}

/* A bare `describe()` whose name nothing in the file binds is a global. It
 * never names a member: that takes a receiver, or a binding that holds the
 * member (`const { take } = api`). So no name guess stands on one (#1355). */
static bool js_unbound_call_names_member(const cbm_registry_t *r, const CBMCall *call,
                                         const cbm_resolution_t *res) {
    if (!call->js_callee_unbound || !weak_short_name_strategy(res->strategy)) {
        return false;
    }
    const char *label = cbm_registry_label_of(r, res->qualified_name);
    return label && (strcmp(label, "Method") == 0 || strcmp(label, "Field") == 0);
}

#if defined(CBM_ENABLE_TEST_SEAMS) && CBM_ENABLE_TEST_SEAMS
static _Atomic uint64_t g_js_module_name_work;
uint64_t cbm_registry_test_js_module_name_work(void) {
    return atomic_load_explicit(&g_js_module_name_work, memory_order_relaxed);
}
#define JS_MODULE_NAME_WORK() \
    atomic_fetch_add_explicit(&g_js_module_name_work, 1, memory_order_relaxed)
#else
#define JS_MODULE_NAME_WORK() ((void)0)
#endif

static bool js_binds_module(const CBMImport *imp) {
    return imp->local_name && !imp->is_default && (!imp->member || !imp->member[0]);
}

/* Whether an import of the file binds `local` to a whole module. Every import is looked at
 * once per file, not once per call; outside of a declared calling file, or without memory,
 * once per question. */
static bool js_import_is_module(const CBMFileResult *file, const char *local) {
    const CBMImportArray *imports = &file->imports;
    JS_MODULE_NAME_WORK();
    if (_caller_file && _js_module_names_of != file) {
        js_module_names_drop();
        _js_module_names = cbm_ht_create(CBM_SZ_16);
        bool ok = _js_module_names != NULL;
        for (int i = 0; ok && i < imports->count; i++) {
            const CBMImport *imp = &imports->items[i];
            JS_MODULE_NAME_WORK();
            if (js_binds_module(imp)) {
                cbm_ht_set(_js_module_names, imp->local_name, (void *)imp->local_name);
                ok = cbm_ht_has(_js_module_names, imp->local_name);
            }
        }
        _js_module_names_of = ok ? file : NULL;
    }
    if (_js_module_names_of == file) {
        return cbm_ht_has(_js_module_names, local);
    }
    for (int i = 0; i < imports->count; i++) {
        JS_MODULE_NAME_WORK();
        if (js_binds_module(&imports->items[i]) &&
            strcmp(imports->items[i].local_name, local) == 0) {
            return true;
        }
    }
    return false;
}

static bool js_has_straight_import(const char *project, const char *local, const char *target) {
    const cbm_gbuf_node_t *file = cbm_pipeline_file_node(_caller_graph, project, _caller_file);
    const cbm_gbuf_edge_t **edges = NULL;
    int count = 0;
    char binds[CBM_SZ_256];
    int n = snprintf(binds, sizeof(binds), "\"local_name\":\"%s\"", local);
    if (!file || n <= 0 || (size_t)n >= sizeof(binds) ||
        cbm_gbuf_find_edges_by_source_type(_caller_graph, file->id, "IMPORTS", &edges, &count) !=
            0) {
        return false;
    }
    for (int i = 0; i < count; i++) {
        JS_MODULE_NAME_WORK();
        const cbm_gbuf_node_t *to = cbm_gbuf_find_by_id(_caller_graph, edges[i]->target_id);
        if (to && to->file_path && strcmp(to->file_path, target) == 0 &&
            edges[i]->properties_json && strstr(edges[i]->properties_json, binds)) {
            return true;
        }
    }
    return false;
}

bool cbm_js_imports_straight_from(const char *project, const char *local, const char *target) {
    static const char yes[] = "y";
    static const char no[] = "n";
    if (!_caller_graph || !_caller_file || !local || !target) {
        return false;
    }
    JS_MODULE_NAME_WORK();
    _js_straight = _js_straight ? _js_straight : cbm_ht_create(CBM_SZ_16);
    const char *known = _js_straight ? cbm_ht_get(_js_straight, local) : NULL;
    if (!known) {
        known = js_has_straight_import(project, local, target) ? yes : no;
        if (_js_straight) {
            cbm_ht_set(_js_straight, local, (void *)known);
        }
    }
    return known == yes;
}

/* `Logger.create()` with the class Logger of the imported module: what the import map
 * finds beside Logger in that module is no member of it. */
static bool js_names_neighbour(const cbm_registry_t *r, const CBMCall *call,
                               const CBMFileResult *file, const cbm_resolution_t *res,
                               const char **keys, const char **vals, int count) {
    const char *dot = call->callee_name ? strchr(call->callee_name, '.') : NULL;
    size_t n = dot ? (size_t)(dot - call->callee_name) : 0;
    char local[CBM_SZ_256];
    if (n == 0 || n >= sizeof(local) || strncmp(res->strategy, "import_map", 10) != 0) {
        return false;
    }
    memcpy(local, call->callee_name, n);
    local[n] = '\0';
    const char *module = import_map_lookup(local, keys, vals, count);
    char own[CBM_SZ_512];
    int len = module ? snprintf(own, sizeof(own), "%s.%s", module, local) : 0;
    const char *label = len > 0 && (size_t)len < sizeof(own) ? cbm_registry_label_of(r, own) : NULL;
    if (!label || strcmp(label, "Class") != 0 ||
        (strncmp(res->qualified_name, own, (size_t)len) == 0 && res->qualified_name[len] == '.')) {
        return false;
    }
    /* not for the module itself, under the name of something in it */
    return !js_import_is_module(file, local);
}

/* By name: found in a file, in an import's module or in the project. */
bool cbm_registry_shared_member_by_name(const cbm_registry_t *r, const cbm_gbuf_t *graph,
                                        const cbm_resolution_t *res) {
    return res->strategy &&
           (weak_short_name_strategy(res->strategy) || strcmp(res->strategy, "same_module") == 0 ||
            strcmp(res->strategy, "qualified_suffix") == 0 ||
            strncmp(res->strategy, "import_map", 10) == 0) &&
           cbm_registry_is_shared_member(r, graph, res->qualified_name);
}

/* A file-level match cannot see a shadowing local. A destructured member
 * can keep a name guess only in its producer's own module (#3213). Never
 * veto a semantic answer, such as a method on a typed return value. */
bool cbm_js_binding_contradicts(const cbm_registry_t *r, CBMLanguage lang, const CBMCall *call,
                                const CBMFileResult *file, const cbm_gbuf_t *graph, const char *rel,
                                const cbm_resolution_t *res, const char **keys, const char **vals,
                                int count) {
    int index = call->js_producer_call;
    if (!js_ts_family(lang) || !res->qualified_name || !res->strategy) {
        return false;
    }
    if (js_unbound_call_names_member(r, call, res) ||
        js_names_neighbour(r, call, file, res, keys, vals, count)) {
        return true;
    }
    if (!index && !call->callee_is_locally_bound) {
        return false;
    }
    bool same_file = strcmp(res->strategy, "same_module") == 0;
    bool file_match = same_file || strcmp(res->strategy, "import_map") == 0 ||
                      strcmp(res->strategy, "import_map_suffix") == 0;
    const CBMCallArray *calls = &file->calls;
    if (call->js_loader && (file_match || weak_short_name_strategy(res->strategy))) {
        const cbm_gbuf_node_t *node = cbm_gbuf_find_by_qn(graph, res->qualified_name);
        if (!node || !node->file_path)
            return true;
        if (index < 0 && index >= -file->imports.count)
            return !js_module_matches(rel, file->imports.items[-index - 1].module_path,
                                      node->file_path);
        if (index > 0 && index <= calls->count)
            return !js_module_matches(rel, calls->items[index - 1].first_string_arg,
                                      node->file_path);
        for (int i = 0; i < file->imports.count; i++) {
            const CBMImport *imp = &file->imports.items[i];
            if (imp->local_name && !strcmp(imp->local_name, call->callee_name) &&
                js_module_matches(rel, imp->module_path, node->file_path))
                return false;
        }
        return true;
    }
    if (!index) {
        /* Keep the weak-name guard even when we know a local callback or import. */
        return file_match && !(same_file && call->js_local_target);
    }
    if (!file_match && !weak_short_name_strategy(res->strategy))
        return false;

    if (!calls || !calls->items || index < 1 || index > calls->count ||
        !calls->items[index - 1].callee_name)
        return true;
    const char *producer = calls->items[index - 1].callee_name;
    const char *module = import_map_lookup(producer, keys, vals, count);
    const char *dot = strrchr(res->qualified_name, '.');
    if (!dot)
        return true;
    size_t len = (size_t)(dot - res->qualified_name);
    if (module) {
        /* The producer's module, or the producer: an import through another file, or
         * under another name, holds the definition (pxc_ts_barrel_value). */
        size_t n = strlen(module);
        const char *leaf =
            n != len && cbm_registry_label_of(r, module) ? strrchr(module, '.') : NULL;
        n = leaf ? (size_t)(leaf - module) : n;
        return n != len || memcmp(res->qualified_name, module, len) != 0;
    }
    return !same_file || !same_module_candidate(r, res->qualified_name, len, producer);
}

/* Strategy 2: Same-module match. Scoring elsewhere retains the raw file QN. */
/* Under an index file's scope (`index_scope`: the directory, which sibling
 * files and packages share) a candidate stands only when this index file made
 * it; under any other scope every candidate stands, as before. */
static const char *same_module_owned(const cbm_registry_t *r, const char *module_qn,
                                     size_t scope_len, const char *name, bool index_scope,
                                     CBMLanguage file_lang) {
    const char *hit = same_module_candidate(r, module_qn, scope_len, name);
    return hit && (!index_scope || index_file_made(r, hit, scope_len, file_lang)) ? hit : NULL;
}

static cbm_resolution_t resolve_same_module(const cbm_registry_t *r, const char *callee_name,
                                            const char *suffix, const char *module_qn,
                                            size_t scope_len, bool index_scope,
                                            CBMLanguage file_lang) {
    /* Scala `Owner.m` in the declaring file: the member may live under the
     * companion object, Owner#object.m. Tried before the plain name, because
     * the term `Owner` is the object even where the class declares a
     * same-named member (cats `As.compose(that, this)` inside class As is the
     * object's compose). Each owner segment is tried once; a name too long for
     * the buffer is skipped. */
    const char *stored_key = NULL;
    for (const char *dot = r->scala_object_fences && callee_name ? strchr(callee_name, '.') : NULL;
         dot; dot = strchr(dot + SKIP_ONE, '.')) {
        char fenced[CBM_SZ_512];
        int n = snprintf(fenced, sizeof(fenced), "%.*s" CBM_SCALA_OBJECT_QN_SUFFIX "%s",
                         (int)(dot - callee_name), callee_name, dot);
        stored_key =
            n > 0 && n < (int)sizeof(fenced)
                ? same_module_owned(r, module_qn, scope_len, fenced, index_scope, file_lang)
                : NULL;
        if (stored_key)
            return (cbm_resolution_t){stored_key, "same_module", CONF_SAME_MODULE, REG_RESOLVED};
    }
    stored_key = same_module_owned(r, module_qn, scope_len, callee_name, index_scope, file_lang);
    if (!stored_key && suffix && suffix[0])
        stored_key = same_module_owned(r, module_qn, scope_len, suffix, index_scope, file_lang);
    if (stored_key)
        return (cbm_resolution_t){stored_key, "same_module", CONF_SAME_MODULE, REG_RESOLVED};
    return empty_result();
}

/* Strategy 4: multiple candidates with import filtering. `caller_test`: see
 * best_by_import_distance. */
static cbm_resolution_t resolve_multi_with_imports(const cbm_registry_t *r, const qn_array_t *arr,
                                                   const char *module_qn, const char **import_vals,
                                                   int import_count, CBMLanguage lang,
                                                   bool caller_test) {
    const char *filtered[CBM_SZ_256];
    uint8_t filtered_test[CBM_SZ_256];
    uint8_t filtered_lang[CBM_SZ_256];
    const uint8_t *flags = qn_test_flags(arr);
    const uint8_t *langs = qn_lang_flags(arr);
    int fcount = 0;
    for (int i = 0; i < arr->count && fcount < CBM_SZ_256; i++) {
        if (is_import_reachable(arr->items[i], import_vals, import_count, lang)) {
            filtered_test[fcount] = flags[i];
            filtered_lang[fcount] = langs[i];
            filtered[fcount] = arr->items[i];
            fcount++;
        }
    }
    if (fcount == SKIP_ONE) {
        double conf = candidate_count_penalty(CONF_SUFFIX_MATCH, arr->count);
        return (cbm_resolution_t){filtered[0], "suffix_match", conf, arr->count};
    }
    if (fcount > SKIP_ONE) {
        const char *best = best_by_import_distance(r, filtered, filtered_test, filtered_lang,
                                                   fcount, module_qn, caller_test);
        if (best) {
            double conf = candidate_count_penalty(CONF_SUFFIX_MATCH, fcount);
            return (cbm_resolution_t){best, "suffix_match", conf, fcount};
        }
    }
    /* No import-reachable — use all candidates with penalty */
    const char *best =
        best_by_import_distance(r, (const char **)arr->items, qn_test_flags(arr),
                                qn_lang_flags(arr), arr->count, module_qn, caller_test);
    if (best) {
        double conf = candidate_count_penalty(CONF_SUFFIX_MATCH * REG_HALF_PENALTY, arr->count);
        return (cbm_resolution_t){best, "suffix_match", conf, arr->count};
    }
    return empty_result();
}

/* Confidence for a full qualified-tail match (Strategy 3.5). A package- or
 * namespace-qualified callee that uniquely matches one candidate's full tail is
 * as trustworthy as a same-module hit. */
#define CONF_QUALIFIED_SUFFIX 0.90

/* qualified_suffix_match's second look at a candidate that carries a '#':
 * `qn` (qlen bytes) ends with the dotted callee (w bytes) at a segment
 * boundary once a Scala object fence is dropped from each candidate segment
 * before the last -- `Owner.make` names Owner#object.make. The last segment
 * is compared as it is, so a fenced definition (#field, #macro) never answers
 * a bare name. */
static bool object_fenced_tail_matches(const char *qn, size_t qlen, const char *dotted, size_t w) {
    const char *q_end = qn + qlen;
    const char *d_end = dotted + w;
    for (bool last = true;; last = false) {
        const char *q_seg = q_end;
        while (q_seg > qn && q_seg[-1] != '.') {
            q_seg--;
        }
        const char *d_seg = d_end;
        while (d_seg > dotted && d_seg[-1] != '.') {
            d_seg--;
        }
        size_t q_len = (size_t)(q_end - q_seg);
        if (!last) {
            q_len = seg_len_without_object_fence(q_seg, q_len);
        }
        size_t d_len = (size_t)(d_end - d_seg);
        if (q_len != d_len || memcmp(q_seg, d_seg, d_len) != 0) {
            return false;
        }
        if (d_seg == dotted) {
            return true; /* every callee segment matched at a segment boundary */
        }
        if (q_seg == qn) {
            return false; /* the callee has more segments than the candidate */
        }
        q_end = q_seg - SKIP_ONE;
        d_end = d_seg - SKIP_ONE;
    }
}

/* When a callee is package/namespace-qualified (Foo::Bar::sub or Foo.Bar.sub),
 * disambiguate among same-simple-name candidates by matching the FULL qualified
 * tail against each candidate QN at a segment boundary. Returns the sole
 * candidate whose QN equals or ends with ".<dotted-callee>", or NULL when zero
 * or several candidates match (the caller then falls back to bare-name scoring).
 *
 * Fixes qualified cross-file calls collapsing onto one namespace when the bare
 * symbol name is defined in several — e.g. Perl's Foo::Bar::run and Foo::Baz::run
 * both reduce to "run", so the bare-name scorer would route every caller to a
 * single winner. Language agnostic: callees with no separator return NULL and
 * leave behavior unchanged. */
/* True when `fenced` is `plain`'s companion-object twin: plain is `X.m` and
 * fenced is `X#object.m` (CBM_SCALA_OBJECT_QN_SUFFIX before the last segment). */
static bool object_twin_of(const char *fenced, const char *plain) {
    const char *last_dot = strrchr(plain, '.');
    if (!last_dot) {
        return false;
    }
    size_t owner_len = (size_t)(last_dot - plain);
    return strlen(fenced) == strlen(plain) + OBJECT_FENCE_LEN &&
           strncmp(fenced, plain, owner_len) == 0 &&
           memcmp(fenced + owner_len, CBM_SCALA_OBJECT_QN_SUFFIX, OBJECT_FENCE_LEN) == 0 &&
           strcmp(fenced + owner_len + OBJECT_FENCE_LEN, last_dot) == 0;
}

static const char *qualified_suffix_match(const qn_array_t *arr, const char *callee_name,
                                          const cbm_registry_t *skip_members_of) {
    /* Normalize "::" → "." so the tail composes with dotted candidate QNs. */
    char dotted[CBM_SZ_512];
    size_t w = 0;
    for (const char *s = callee_name; *s && w + SKIP_ONE < sizeof(dotted);) {
        if (s[0] == ':' && s[1] == ':') {
            dotted[w++] = '.';
            s += 2;
        } else {
            dotted[w++] = *s++;
        }
    }
    dotted[w] = '\0';
    /* Must be qualified (contain a '.') — a bare name matches every candidate
     * and carries no disambiguating signal. */
    if (!strchr(dotted, '.')) {
        return NULL;
    }
    const char *match = NULL;
    const char *second = NULL;
    for (int i = 0; i < arr->count; i++) {
        const char *qn = arr->items[i];
        size_t qlen = strlen(qn);
        const char *tail = qlen >= w ? qn + (qlen - w) : NULL;
        /* A lookup that cannot name a member leaves Field and Method
         * candidates out of the count, as candidates_without_members does. */
        if (skip_members_of) {
            const char *label = cbm_registry_label_of(skip_members_of, qn);
            if (label && (strcmp(label, "Field") == 0 || strcmp(label, "Method") == 0)) {
                continue;
            }
        }
        /* Segment boundary: tail is the whole QN or is preceded by '.'. */
        if (!(tail && strcmp(tail, dotted) == 0 && (tail == qn || tail[-1] == '.')) &&
            !(strchr(qn, '#') && object_fenced_tail_matches(qn, qlen, dotted, w))) {
            continue;
        }
        if (second) {
            return NULL; /* ambiguous — more than two qualified tails match */
        }
        if (match) {
            second = qn;
        } else {
            match = qn;
        }
    }
    if (!second) {
        return match;
    }
    /* Two matches are ambiguous unless they are a Scala class member and its
     * companion object's twin (X.m and X#object.m): a callee written `X.m`
     * names the object, so the object's member answers it (cats
     * `Free.compile(fk)` is object Free's compile, not Free#compile). */
    if (object_twin_of(second, match)) {
        return second;
    }
    if (object_twin_of(match, second)) {
        return match;
    }
    return NULL; /* ambiguous — more than one qualified tail matches */
}

/* True when the first segment of the dotted chain `dotted` is one of C#'s
 * built-in type keywords (int, string, bool, ...; nint and nuint since C# 9).
 * Closed list: these words are grammar, not a naming heuristic. `dynamic` is
 * not on it: the type has no static members, so `dynamic.X` is a variable
 * named `dynamic` and stays an ordinary lower-case value root. */
static bool cs_type_keyword_root(const char *dotted) {
    static const char *const keywords[] = {
        "bool",  "byte",   "char",  "decimal", "double", "float", "int",   "long",   "nint",
        "nuint", "object", "sbyte", "short",   "string", "uint",  "ulong", "ushort", "void",
    };
    const char *dot = strchr(dotted, '.');
    size_t len = dot ? (size_t)(dot - dotted) : strlen(dotted);
    for (size_t i = 0; i < sizeof(keywords) / sizeof(keywords[0]); i++) {
        if (strlen(keywords[i]) == len && strncmp(dotted, keywords[i], len) == 0) {
            return true;
        }
    }
    return false;
}

/* A dotted callee whose FIRST segment starts upper-case names a type — URLSession,
 * Calendar, JSONEncoder. That receiver chain is evidence the bare-name scorers
 * throw away, and throwing it away binds Foundation's URLSession.shared.data to
 * a project's own PickedFile.data: high confidence, and nothing in the graph
 * shows it is wrong. Require instead that the candidate's own parent segment
 * appears somewhere in the chain. Calendar.utcGregorian.startOfDayUTC resolving
 * to AuthDTOs.Calendar.startOfDayUTC passes, because Calendar is in the chain.
 *
 * Only an upper-case first segment is guarded here. A lower-case root names a
 * value (vm.load, http.Get, os.path.join) whose declared type the chain does
 * not show, so the chain proves nothing there and the call passes through
 * unchanged; on the CALLS path value_receiver_blind judges it instead. A
 * callee with no separator passes through as well.
 *
 * One exception, for C# CALLS only (#2121): C# spells its built-in types as
 * lower-case keywords, so in `int.TryParse` or `string.Join` the root names a
 * type and gets the same check (cs_type_keyword_root). `lang` is the calling
 * file's language on the CALLS path (cbm_registry_resolve_call_lang) and
 * CBM_LANG_COUNT on every other resolve. In Python, JS or Go these words are
 * ordinary identifiers, so a variable named `object` stays a value root there.
 *
 * Otherwise language agnostic by design: every language that writes receiver
 * chains gains the same protection. */
bool cbm_registry_scope_judgeable(const cbm_registry_t *r, const char *scope, size_t len,
                                  const char *candidate_qn) {
    char name[CBM_SZ_256];
    if (!r || !r->scope_names || !scope || !candidate_qn || len == 0 || len >= sizeof(name) ||
        (r->file_scope_defs && cbm_ht_get(r->file_scope_defs, candidate_qn))) {
        return false;
    }
    memcpy(name, scope, len);
    name[len] = '\0';
    if (!cbm_ht_get(r->scope_names, name)) {
        return false;
    }
    const qn_array_t *same = cbm_ht_get(r->by_name, name);
    for (int i = 0; same && i < same->count; i++) {
        if (cbm_label_is_type_like(cbm_registry_label_of(r, same->items[i]))) {
            return false;
        }
    }
    return true;
}

static bool receiver_chain_admits(const cbm_registry_t *r, const char *callee_name,
                                  const char *candidate_qn, CBMLanguage lang, bool std_scope_only,
                                  bool candidate_in_caller_file) {
    bool c_family = lang == CBM_LANG_C || lang == CBM_LANG_CPP || lang == CBM_LANG_CUDA;
    const char *root =
        callee_name[0] == ':' && callee_name[1] == ':' ? callee_name + 2 : callee_name;
    const char *root_end = root;
    int depth = 0;
    for (; *root_end; root_end++) {
        char c = *root_end;
        if (c == '<') {
            depth++;
        } else if (c == '>' && depth > 0) {
            depth--;
        } else if (depth == 0 && !(c == '_' || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') ||
                                   (c >= 'A' && c <= 'Z'))) {
            break;
        }
    }
    bool lower_scope = c_family && root_end > root && (*root < 'A' || *root > 'Z') &&
                       root_end[0] == ':' && root_end[1] == ':';
    bool std_root = lower_scope && root_end - root == 3 && strncmp(root, "std", 3) == 0;
    const char *root_args = memchr(root, '<', (size_t)(root_end - root));
    const char *access = strchr(root_end, '.');
    bool value_access = access != NULL;
    for (const char *s = root_end; value_access && s < access; s++) {
        value_access =
            *s != '(' && *s != '<' && !(s[0] == ':' && s[1] == ':' && s[2] >= 'A' && s[2] <= 'Z');
    }
    bool scope_qualified =
        lower_scope &&
        (std_root ||
         (!candidate_in_caller_file && !value_access &&
          cbm_registry_scope_judgeable(r, root, (size_t)((root_args ? root_args : root_end) - root),
                                       candidate_qn)));
    if (std_scope_only && !std_root) {
        return true;
    }
    depth = 0;
    /* Normalize "::" -> "." so the chain composes with dotted candidate QNs,
     * the same way qualified_suffix_match does. */
    char dotted[CBM_SZ_512];
    size_t w = 0;
    for (const char *s = callee_name; *s && w + SKIP_ONE < sizeof(dotted);) {
        if (scope_qualified && *s == '<') {
            depth++;
        } else if (scope_qualified && *s == '>' && depth > 0) {
            depth--;
        }
        if (depth == 0 && s[0] == ':' && s[1] == ':') {
            dotted[w++] = '.';
            s += 2;
        } else {
            dotted[w++] = *s++;
        }
    }
    dotted[w] = '\0';

    const char *chain = scope_qualified && dotted[0] == '.' ? dotted + SKIP_ONE : dotted;
    const char *last_dot = strrchr(chain, '.');
    if (!last_dot) {
        return true; /* bare name — no receiver chain to judge */
    }
    bool value_root = (chain[0] < 'A' || chain[0] > 'Z') &&
                      !(lang == CBM_LANG_CSHARP && cs_type_keyword_root(chain));
    if (!scope_qualified && value_root) {
        return true; /* lower-case root names a value, not a type */
    }
    /* A name written in capitals with underscores is a constant holding a
     * value, not a type: ISO_4217_URL.lower is a string's own method. JSON and
     * URL carry no underscore and stay guarded. */
    int has_underscore = 0;
    int all_caps = 1;
    for (size_t i = 0; chain[i] && chain[i] != '.'; i++) {
        if (chain[i] == '_') {
            has_underscore = 1;
        } else if (chain[i] >= 'a' && chain[i] <= 'z') {
            all_caps = 0;
            break;
        }
    }
    if (!scope_qualified && all_caps && has_underscore) {
        return true;
    }

    /* The candidate's ancestry: every segment before its final name. */
    const char *cand_last = strrchr(candidate_qn, '.');
    if (std_root) {
        const char *qual = last_dot;
        while (qual > chain && qual[-1] != '.') {
            qual--;
        }
        const char *parent = cand_last;
        while (parent && parent > candidate_qn && parent[-1] != '.') {
            parent--;
        }
        if (!parent || parent == cand_last) {
            return false;
        }
        const char *side[2] = {qual, parent};
        size_t side_len[2] = {(size_t)(last_dot - qual), (size_t)(cand_last - parent)};
        const char *args[2] = {memchr(qual, '<', side_len[0]), memchr(parent, '<', side_len[1])};
        size_t base_len[2] = {args[0] ? (size_t)(args[0] - qual) : side_len[0],
                              args[1] ? (size_t)(args[1] - parent) : side_len[1]};
        bool same_base = base_len[0] == base_len[1] && strncmp(qual, parent, base_len[0]) == 0;
        const char *seg_end = cand_last;
        for (const char *seg = parent;
             !same_base && !args[1] && seg > candidate_qn && seg[0] == '_' &&
             (seg[1] == '_' || (seg[1] >= 'A' && seg[1] <= 'Z')) &&
             cbm_registry_scope_judgeable(r, seg, (size_t)(seg_end - seg), candidate_qn);) {
            seg_end = seg - SKIP_ONE;
            seg = seg_end;
            while (seg > candidate_qn && seg[-1] != '.') {
                seg--;
            }
            same_base =
                base_len[0] == (size_t)(seg_end - seg) && strncmp(qual, seg, base_len[0]) == 0;
        }
        if (!same_base) {
            return false;
        }
        if (!args[0] || !args[1]) {
            return true;
        }
        size_t at[2] = {base_len[0], base_len[1]};
        for (;;) {
            for (int k = 0; k < 2; k++) {
                for (bool skipped = true; skipped;) {
                    size_t ident = at[k];
                    for (; ident < side_len[k]; ident++) {
                        char ch = side[k][ident];
                        if (!(ch == '_' || (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'z') ||
                              (ch >= 'A' && ch <= 'Z'))) {
                            break;
                        }
                    }
                    skipped = at[k] < side_len[k] && side[k][at[k]] == ' ';
                    if (skipped) {
                        at[k]++;
                    } else if (ident > at[k] && ident + 1 < side_len[k] && side[k][ident] == ':' &&
                               side[k][ident + 1] == ':') {
                        at[k] = ident + 2;
                        skipped = true;
                    }
                }
            }
            if (at[0] == side_len[0] || at[1] == side_len[1]) {
                return at[0] == side_len[0] && at[1] == side_len[1];
            }
            if (side[0][at[0]] != side[1][at[1]]) {
                return false;
            }
            at[0]++;
            at[1]++;
        }
    }
    if (!cand_last || cand_last == candidate_qn) {
        return true; /* top-level candidate — no ancestry to look for */
    }

    /* Walk the chain — every segment before the final callee name. A trailing
     * "()" is dropped so JSONEncoder().encode reads as JSONEncoder. A chain
     * segment admits the candidate when it names ANY segment of the candidate's
     * ancestry, not only the immediate parent: Settings.builder().putList binds
     * settings.Settings.Builder.putList because Settings owns Builder, and
     * RequestOptions.DEFAULT.toBuilder().setWarningsHandler binds
     * RequestOptions.Builder.setWarningsHandler the same way. Measured on
     * elastic/elasticsearch: the parent-only rule refused 9,473 unique-name
     * calls, most of them exactly these factory chains into a nested Builder.
     * A foreign root still finds nothing in the ancestry — Base64.getEncoder
     * does not admit DocOffsetsCodec.getEncoder, URLSession.shared.data does
     * not admit PickedFile.data — so the #1893 refusals hold. */
    for (const char *seg = chain; seg < last_dot;) {
        const char *end = strchr(seg, '.');
        size_t len = (size_t)(end - seg);
        if (len >= 2 && seg[len - 2] == '(' && seg[len - 1] == ')') {
            len -= 2; /* an empty "()" — JSONEncoder().encode names JSONEncoder */
        }
        const char *seg_args = scope_qualified ? (const char *)memchr(seg, '<', len) : NULL;
        if (seg_args) {
            len = (size_t)(seg_args - seg);
        }
        for (const char *anc = candidate_qn; anc < cand_last;) {
            const char *anc_end = strchr(anc, '.');
            /* A companion object Owner#object is written Owner in the chain. */
            size_t anc_len = seg_len_without_object_fence(anc, (size_t)(anc_end - anc));
            const char *anc_args = scope_qualified ? (const char *)memchr(anc, '<', anc_len) : NULL;
            if (anc_args) {
                anc_len = (size_t)(anc_args - anc);
            }
            if (anc_len == len && len > 0 && strncmp(seg, anc, len) == 0) {
                return true;
            }
            anc = anc_end + SKIP_ONE;
        }
        seg = end + SKIP_ONE;
    }
    return false;
}

/* A receiver ROOT that is the calling object or its class hierarchy: a call
 * through it names a member the caller's own class defines or inherits, so
 * its receiver is not unknown. `this_` and `_this` are the local aliases of
 * `this` generated protobuf code and compiled JavaScript use. Lower-case
 * spellings only; an upper-case root (Self, Me, MyBase) stays with
 * receiver_chain_admits as before. */
static bool self_receiver_root(const char *root, size_t len) {
    static const char *const roots[] = {"this",  "self",  "cls",   "super", "base",
                                        "$this", "$self", "this_", "_this"};
    for (size_t i = 0; i < sizeof(roots) / sizeof(roots[0]); i++) {
        if (strlen(roots[i]) == len && strncmp(root, roots[i], len) == 0) {
            return true;
        }
    }
    static const char labelled[] = "this@"; /* Kotlin's this@Outer */
    return len > sizeof(labelled) - SKIP_ONE && strncmp(root, labelled, sizeof(labelled) - 1) == 0;
}

static bool ascii_is_upper(char c) {
    return c >= 'A' && c <= 'Z';
}

static char ascii_upper(char c) {
    return c >= 'a' && c <= 'z' ? (char)(c - ('a' - 'A')) : c;
}

static bool ascii_is_space(char c) {
    return c == ' ' || c == '\t' || c == '\n' || c == '\r';
}

/* One receiver-chain segment, normalized for naming: surrounding whitespace,
 * a constructor's `new `, a call's or an index's trailing `(...)` / `[...]`
 * dropped, then a field prefix `_` / `m_` and a trailing number
 * (`context2`). */
typedef struct {
    const char *text;
    size_t len;
} gate_seg_t;

static gate_seg_t gate_segment(const char *seg, size_t len) {
    while (len > 0 && ascii_is_space(seg[0])) {
        seg++;
        len--;
    }
    static const char ctor[] = "new ";
    if (len > sizeof(ctor) - SKIP_ONE && strncmp(seg, ctor, sizeof(ctor) - SKIP_ONE) == 0) {
        seg += sizeof(ctor) - SKIP_ONE;
        len -= sizeof(ctor) - SKIP_ONE;
    }
    for (size_t i = 0; i < len; i++) {
        if (seg[i] == '(' || seg[i] == '[' || seg[i] == '<') {
            len = i;
            break;
        }
    }
    while (len > 0 && ascii_is_space(seg[len - 1])) {
        len--;
    }
    if (len > 0 && (seg[0] == '_' || seg[0] == '$')) {
        seg++;
        len--;
    }
    if (len > 2 && seg[0] == 'm' && seg[1] == '_') {
        seg += 2;
        len -= 2;
    }
    while (len > 1 && seg[len - 1] >= '0' && seg[len - 1] <= '9') {
        len--;
    }
    return (gate_seg_t){seg, len};
}

/* A name split into words at `_` / `-` and at camel-case boundaries:
 * fetchSize -> fetch|size, JSONParser -> JSON|parser, flagd_ui -> flagd|ui,
 * otel_guard -> otel|guard. Compared case-blind, word by word. */
enum { GATE_WORDS_MAX = 16, GATE_WORDS_MIN_CHARS = 3 };

typedef struct {
    const char *at[GATE_WORDS_MAX];
    size_t len[GATE_WORDS_MAX];
    int n;
    size_t chars;
} gate_words_t;

static bool ascii_is_lower_or_digit(char c) {
    return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9');
}

static bool gate_word_sep(char c) {
    return c == '_' || c == '-' || c == '$';
}

static void gate_words(const char *s, size_t len, gate_words_t *out) {
    out->n = 0;
    out->chars = 0;
    size_t i = 0;
    while (i < len && out->n < GATE_WORDS_MAX) {
        while (i < len && gate_word_sep(s[i])) {
            i++;
        }
        if (i >= len) {
            break;
        }
        size_t start = i++;
        while (i < len && !gate_word_sep(s[i])) {
            bool acronym_end = ascii_is_upper(s[i - 1]) && i + SKIP_ONE < len &&
                               s[i + SKIP_ONE] >= 'a' && s[i + SKIP_ONE] <= 'z';
            if (ascii_is_upper(s[i]) && (ascii_is_lower_or_digit(s[i - 1]) || acronym_end)) {
                break;
            }
            i++;
        }
        out->at[out->n] = s + start;
        out->len[out->n] = i - start;
        out->chars += i - start;
        out->n++;
    }
}

static bool gate_word_eq(const gate_words_t *a, int i, const gate_words_t *b, int j) {
    if (a->len[i] != b->len[j]) {
        return false;
    }
    for (size_t k = 0; k < a->len[i]; k++) {
        if (ascii_upper(a->at[i][k]) != ascii_upper(b->at[j][k])) {
            return false;
        }
    }
    return true;
}

static bool gate_words_equal(const gate_words_t *a, const gate_words_t *b) {
    if (a->n == 0 || a->n != b->n) {
        return false;
    }
    for (int i = 0; i < a->n; i++) {
        if (!gate_word_eq(a, i, b, i)) {
            return false;
        }
    }
    return true;
}

/* `a`'s words appear in order among `b`'s, ending on `b`'s last word:
 * client in Mock|Client, transaction|manager in Transaction|State|Manager. */
static bool gate_words_end_within(const gate_words_t *a, const gate_words_t *b) {
    if (a->n == 0 || a->n > b->n || a->chars < GATE_WORDS_MIN_CHARS ||
        !gate_word_eq(a, a->n - 1, b, b->n - 1)) {
        return false;
    }
    int j = b->n - 2;
    for (int i = a->n - 2; i >= 0; i--) {
        while (j >= 0 && !gate_word_eq(a, i, b, j)) {
            j--;
        }
        if (j < 0) {
            return false;
        }
        j--;
    }
    return true;
}

/* A chain segment names an ancestry segment: the same words (`repo` / Repo,
 * `store` / the store package, `otel_guard` / OtelGuard), or, for a type
 * (upper-case) ancestry segment, the words of one end within the other's
 * (`cleanerManager` / LogCleanerManager, `spyLogManager` / LogManager,
 * `transactionManager` / TransactionStateManager, `client` / MockClient). */
static bool segment_names(gate_seg_t s, const char *anc, size_t anc_len) {
    if (s.len == 0 || anc_len == 0) {
        return false;
    }
    gate_words_t sw;
    gate_words_t aw;
    gate_words(s.text, s.len, &sw);
    gate_words(anc, anc_len, &aw);
    if (gate_words_equal(&sw, &aw)) {
        return true;
    }
    return ascii_is_upper(anc[0]) &&
           (gate_words_end_within(&sw, &aw) || gate_words_end_within(&aw, &sw));
}

/* The same words only: a type root (`Scheduler` for the scheduler module,
 * `FlagdUi` for flagd_ui) names its type exactly. */
static bool segment_names_exactly(gate_seg_t s, const char *anc, size_t anc_len) {
    gate_words_t sw;
    gate_words_t aw;
    gate_words(s.text, s.len, &sw);
    gate_words(anc, anc_len, &aw);
    return gate_words_equal(&sw, &aw);
}

/* Calls `visit` on each top-level segment of the receiver chain of
 * `callee_name` (every segment before the final name; dots inside a call's
 * arguments do not split), and on the receiver a mocking call hands in
 * (`verify(consumer).commitAsync`, `when(rlm).fetch`, `doReturn(x).when(log)`:
 * its first argument). Stops and returns true when `visit` does. */
typedef bool (*gate_visit_fn)(gate_seg_t seg, const char *candidate_qn);

static bool gate_visit_segment(const char *seg, size_t len, gate_visit_fn visit,
                               const char *candidate_qn) {
    gate_seg_t s = gate_segment(seg, len);
    if (s.len > 0 && visit(s, candidate_qn)) {
        return true;
    }
    static const char *const mockers[] = {"verify", "when", "spy", "inOrder"};
    for (size_t m = 0; m < sizeof(mockers) / sizeof(mockers[0]); m++) {
        size_t mlen = strlen(mockers[m]);
        if (s.len != mlen || strncmp(s.text, mockers[m], mlen) != 0) {
            continue;
        }
        const char *open = memchr(seg, '(', len);
        if (!open) {
            return false;
        }
        const char *arg = open + SKIP_ONE;
        const char *end = arg;
        while (end < seg + len && *end != ',' && *end != ')' && *end != '(') {
            end++;
        }
        gate_seg_t a = gate_segment(arg, (size_t)(end - arg));
        return a.len > 0 && visit(a, candidate_qn);
    }
    return false;
}

static bool gate_chain_any(const char *callee_name, gate_visit_fn visit, const char *candidate_qn) {
    const char *seg = callee_name;
    int depth = 0;
    const char *last_top_dot = NULL;
    for (const char *p = callee_name; *p; p++) {
        if (*p == '(' || *p == '[') {
            depth++;
        } else if ((*p == ')' || *p == ']') && depth > 0) {
            depth--;
        } else if (*p == '.' && depth == 0) {
            last_top_dot = p;
        }
    }
    if (!last_top_dot) {
        return false;
    }
    depth = 0;
    for (const char *p = callee_name; p <= last_top_dot; p++) {
        if (*p == '(' || *p == '[') {
            depth++;
        } else if ((*p == ')' || *p == ']') && depth > 0) {
            depth--;
        } else if (*p == '.' && depth == 0) {
            if (gate_visit_segment(seg, (size_t)(p - seg), visit, candidate_qn)) {
                return true;
            }
            seg = p + SKIP_ONE;
        }
    }
    return false;
}

/* Some ancestry segment of `candidate_qn` (everything before its final name)
 * is named by `seg` (segment_names). */
static bool seg_names_ancestry(gate_seg_t seg, const char *candidate_qn) {
    const char *cand_last = strrchr(candidate_qn, '.');
    if (!cand_last || cand_last == candidate_qn) {
        return false;
    }
    for (const char *anc = candidate_qn; anc < cand_last;) {
        const char *anc_end = strchr(anc, '.');
        if (segment_names(seg, anc, (size_t)(anc_end - anc))) {
            return true;
        }
        anc = anc_end + SKIP_ONE;
    }
    return false;
}

/* As seg_names_ancestry, by segment_names_exactly. */
static bool seg_names_ancestry_exactly(gate_seg_t seg, const char *candidate_qn) {
    const char *cand_last = strrchr(candidate_qn, '.');
    if (!cand_last || cand_last == candidate_qn) {
        return false;
    }
    for (const char *anc = candidate_qn; anc < cand_last;) {
        const char *anc_end = strchr(anc, '.');
        if (segment_names_exactly(seg, anc, (size_t)(anc_end - anc))) {
            return true;
        }
        anc = anc_end + SKIP_ONE;
    }
    return false;
}

/* The receiver-name pick's own convention (cbm_registry_receiver_name_pick):
 * the candidate's owner -- the segment before its final name -- is the
 * receiver's name capitalized, or that name with an interface `I`. */
static bool seg_is_hint_owner(gate_seg_t seg, const char *candidate_qn) {
    const char *last = strrchr(candidate_qn, '.');
    if (!last || last == candidate_qn) {
        return false;
    }
    const char *owner = last;
    while (owner > candidate_qn && owner[-1] != '.') {
        owner--;
    }
    size_t olen = (size_t)(last - owner);
    if (olen == seg.len + SKIP_ONE && owner[0] == 'I') {
        owner++;
        olen--;
    }
    return olen == seg.len && seg.len > 0 && owner[0] == ascii_upper(seg.text[0]) &&
           strncmp(owner + SKIP_ONE, seg.text + SKIP_ONE, seg.len - SKIP_ONE) == 0;
}

/* The first top-level dot of `callee_name` (not one inside a call's
 * arguments), or NULL. */
static const char *gate_first_dot(const char *callee_name) {
    int depth = 0;
    for (const char *p = callee_name; *p; p++) {
        if (*p == '(' || *p == '[') {
            depth++;
        } else if ((*p == ')' || *p == ']') && depth > 0) {
            depth--;
        } else if (*p == '.' && depth == 0) {
            return p;
        }
    }
    return NULL;
}

/* receiver_chain_admits judges a chain rooted in a TYPE and lets a lower-case
 * root through: `tp.topic`, `vm.load`, `os.path.join` name a value or a module
 * whose type the chain does not show. So on the CALLS path the name alone
 * chose the target of every such member call the LSP had not typed: kafka's
 * `tp.topic()` (a TopicPartition) bound ConsumerRecord.topic, the project's
 * one `topic`, and `new DeleteRecordsPartitionResult().setErrorCode()` a
 * builder of another type. This is the same gate for those calls, a value root
 * or a constructor root (`new X(...)`, whose type the chain does name): the
 * name-only exits (unique_name, suffix_match) bind such a call only on
 * evidence that it means the chosen candidate --
 *   - a chain segment names a segment of its ancestry (segment_names: `repo`
 *     for Repo, `store` for the store package, `cleanerManager` for
 *     LogCleanerManager, `new RaftContext.Builder()` for RaftContext.Builder);
 *   - it lives in the caller's own module (a class beside the caller, a nested
 *     class of its file);
 *   - it is reachable through the file's imports;
 *   - or, in C and C++, the C member resolver decides a call onto a struct
 *     member from the object's type (cbm_call_onto_field_policy), and a
 *     candidate whose owner type the caller's own file declares
 *     (caller_declares_owner) is that type's member.
 * When another candidate is one the receiver-name pick takes (its owner is the
 * receiver's name capitalized) the call is left to that pick
 * (cbm_registry_receiver_name_pick). Otherwise the guess is refused: a veto, never a
 * re-pick, so a refused call stays unresolved instead of falling to the next
 * name-only candidate. A self receiver (this, self, cls, super, base, $this,
 * $self, this_, _this) is not unknown, and a `::` path (a Rust, C++ or PHP
 * namespace) is not a receiver; both, and a type root, stay with
 * receiver_chain_admits. Every strategy before these exits -- import_map,
 * same_module, qualified_suffix and lsp_* -- is untouched. `lang` is the
 * calling file's language (CALLS path only); a C# keyword root
 * (`int.TryParse`) is a type there. */
/* C and C++: the caller's own file declares the candidate's owner type -- a
 * class re-declared or declared ahead of its use in the calling translation
 * unit (`class Widget { public: int get_id() const; };` above `Widget w(n);
 * w.get_id()`). The C++ resolver types the receiver against that declaration,
 * whose methods have no definition to bind; the candidate is the type's
 * definition elsewhere. */
static bool caller_declares_owner(const cbm_registry_t *r, const char *chosen,
                                  const char *module_qn) {
    const char *last = strrchr(chosen, '.');
    if (!last || !module_qn || !module_qn[0]) {
        return false;
    }
    const char *owner = last;
    while (owner > chosen && owner[-1] != '.') {
        owner--;
    }
    if (owner == chosen || owner == last) {
        return false;
    }
    char qn[CBM_SZ_1K];
    int n = snprintf(qn, sizeof(qn), "%s.%.*s", module_qn, (int)(last - owner), owner);
    if (n < 0 || (size_t)n >= sizeof(qn)) {
        return false;
    }
    return cbm_label_is_type_like(cbm_registry_label_of(r, qn));
}

/* The languages whose gates leave a call alone when its receiver names the owner
 * of another candidate: those of the receiver-name pick, which then chooses, and
 * PHP, where the answer of the name chain stands. */
static bool gate_spares_named_owner(CBMLanguage lang) {
    return cbm_registry_receiver_name_lang(lang) || lang == CBM_LANG_PHP;
}

static bool value_receiver_blind(const cbm_registry_t *r, const qn_array_t *arr,
                                 const char *callee_name, const char *chosen, const char *module_qn,
                                 const char **import_vals, int import_count, CBMLanguage lang) {
    const char *dot = gate_first_dot(callee_name);
    const char *colons = strstr(callee_name, "::");
    if (!dot || (colons && colons < dot)) {
        return false; /* bare name, or a :: path */
    }
    const char *start = callee_name;
    while (ascii_is_space(*start)) {
        start++;
    }
    bool ctor = strncmp(start, "new ", 4) == 0;
    if (!ctor &&
        (ascii_is_upper(start[0]) || (lang == CBM_LANG_CSHARP && cs_type_keyword_root(start)))) {
        return false; /* a type root: receiver_chain_admits */
    }
    gate_seg_t root = gate_segment(start, (size_t)(dot - start));
    if (!ctor && self_receiver_root(root.text, root.len)) {
        return false;
    }
    if (import_count > 0 && is_import_reachable(chosen, import_vals, import_count, lang)) {
        return false;
    }
    size_t mlen = module_qn ? strlen(module_qn) : 0;
    if (mlen > 0 && strncmp(chosen, module_qn, mlen) == 0 && chosen[mlen] == '.') {
        return false;
    }
    if (lang == CBM_LANG_C || lang == CBM_LANG_CPP) {
        const char *label = cbm_registry_label_of(r, chosen);
        if (label && strcmp(label, "Field") == 0) {
            return false; /* CBM_FIELD_CALL_BY_OWNER: the C member resolver decides */
        }
        if (caller_declares_owner(r, chosen, module_qn)) {
            return false;
        }
    }
    if (gate_chain_any(callee_name, seg_names_ancestry, chosen)) {
        return false;
    }
    if (!ctor && gate_spares_named_owner(lang)) {
        for (int i = 0; i < arr->count; i++) {
            if (arr->items[i] != chosen && seg_is_hint_owner(root, arr->items[i])) {
                return false;
            }
        }
    }
    return true;
}

/* Where the receiver gate applies, by the calling file's language: an
 * allowlist by measurement. A language is listed only where a hand-read
 * seeded sample of the calls the gate refuses there, on a real corpus, was
 * at least ~85% wrong. GATE_FULL: both its unique_name binds and its
 * suffix_match picks cleared that. GATE_SUFFIX_ONLY: only the suffix_match
 * picks (a choice among same-named candidates by path proximity alone) did,
 * so the language keeps its unique_name binds. Every other language -- the
 * ones measured below the bar (Java, Kotlin, Swift, Ruby, Objective-C), the
 * ones where it refused nothing (C, Dart, and the languages with their own
 * member-call guard after resolution: Python, the JS/TS family, Perl), and
 * every language not measured -- keeps its name-only binds. */
typedef enum { GATE_OFF, GATE_SUFFIX_ONLY, GATE_FULL } gate_scope_t;

static gate_scope_t gate_scope(CBMLanguage lang) {
    switch (lang) {
    case CBM_LANG_GO:
    case CBM_LANG_CPP:
    case CBM_LANG_CSHARP:
    case CBM_LANG_LUA:
    case CBM_LANG_TCL:
    case CBM_LANG_GROOVY:
    case CBM_LANG_ELIXIR:
        return GATE_FULL;
    case CBM_LANG_SCALA:
    case CBM_LANG_RUST:
    case CBM_LANG_PHP:
        return GATE_SUFFIX_ONLY;
    default:
        return GATE_OFF;
    }
}

/* #1897's type check for the one name-only exit it did not cover: the
 * fallback of resolve_multi_with_imports that ranks every candidate when the
 * file's imports reach none (Scala `Future.exception` bound a Variable in a
 * test, then MultiplexedFinagleService.exception). Refused when the chosen
 * candidate's ancestry is not in the chain and no candidate's is by the same
 * words (Elixir's `Scheduler` names the scheduler module) -- when one is, the
 * answer is left to the receiver-name pick, in the languages that have it. */
static bool type_receiver_blind(const cbm_registry_t *r, const qn_array_t *arr,
                                const char *callee_name, const char *chosen, CBMLanguage lang) {
    if (receiver_chain_admits(r, callee_name, chosen, lang, false, false)) {
        return false;
    }
    for (int i = 0; gate_spares_named_owner(lang) && i < arr->count; i++) {
        if (gate_chain_any(callee_name, seg_names_ancestry_exactly, arr->items[i])) {
            return false;
        }
    }
    return true;
}

/* The same-name candidates without the members -- Field and Method nodes --
 * or, when `members` is false, without the free Function nodes, in `view`
 * (backed by the caller's buffers, at most REG_MAX_CANDIDATES
 * entries). Every entry of a non-empty bucket has its stored verdict and
 * language (index_under_name), and the view carries them over. */
static void candidates_without(const cbm_registry_t *r, const qn_array_t *arr, bool members,
                               qn_array_t *view, char **items, uint8_t *is_test, uint8_t *lang) {
    const uint8_t *flags = qn_test_flags(arr);
    const uint8_t *langs = qn_lang_flags(arr);
    int n = 0;
    for (int i = 0; i < arr->count; i++) {
        const char *label = cbm_registry_label_of(r, arr->items[i]);
        bool member = label && (strcmp(label, "Field") == 0 || strcmp(label, "Method") == 0);
        bool free_function = label && strcmp(label, "Function") == 0;
        if (members ? member : free_function) {
            continue;
        }
        items[n] = arr->items[i];
        is_test[n] = flags[i];
        lang[n] = langs[i];
        n++;
    }
    *view = (qn_array_t){
        .items = items, .count = n, .cap = n, .is_test = is_test, .is_test_cap = n, .lang = lang};
}

/* The same-name candidates a call may reach, in `view` as candidates_without
 * builds it: all but the fields fenced beside a same-named Method. A call by
 * that name means the method; before the fence the two were one node, which
 * a call reached as the method, and a field read finds the field through
 * cbm_registry_value_target. Returns false, `view` untouched, when no
 * candidate is such a field. */
static bool candidates_without_fenced_fields(const cbm_registry_t *r, const char *name,
                                             const qn_array_t *arr, qn_array_t *view, char **items,
                                             uint8_t *is_test, uint8_t *lang) {
    const uint8_t *flags = qn_test_flags(arr);
    const uint8_t *langs = qn_lang_flags(arr);
    int n = 0;
    for (int i = 0; i < arr->count; i++) {
        if (cbm_registry_field_beside_method(r, arr->items[i], name)) {
            continue;
        }
        items[n] = arr->items[i];
        is_test[n] = flags[i];
        lang[n] = langs[i];
        n++;
    }
    if (n == arr->count) {
        return false;
    }
    *view = (qn_array_t){
        .items = items, .count = n, .cap = n, .is_test = is_test, .is_test_cap = n, .lang = lang};
    return true;
}

/* The same-name candidates a bare Python call may reach, in
 * `view` as candidates_without builds it: every candidate but the Methods. A
 * bare name never calls a method -- that takes a receiver (`self.m()`,
 * `obj.m()`, `Cls.m()`). The one legal case, a class body naming a method
 * defined earlier in that body, is answered before any name guess (the Python
 * LSP, else the lexical step), and so is everything same_module finds. On
 * django and celery, the 22 same-file Methods a name guess bound this way
 * were all builtins (open, all, setattr, ...) or local variables. Filtering
 * the candidates, not the answer: a Function or Class of the name left over
 * is chosen among the rest by the usual steps (celery `group(...)`: the class
 * celery.canvas.group, not the method celery.canvas.chunks.group). */
static void py_bare_call_candidates(const cbm_registry_t *r, const qn_array_t *arr,
                                    qn_array_t *view, char **items, uint8_t *is_test,
                                    uint8_t *lang) {
    const uint8_t *flags = qn_test_flags(arr);
    const uint8_t *langs = qn_lang_flags(arr);
    int n = 0;
    for (int i = 0; i < arr->count; i++) {
        const char *label = cbm_registry_label_of(r, arr->items[i]);
        if (label && strcmp(label, "Method") == 0) {
            continue;
        }
        items[n] = arr->items[i];
        is_test[n] = flags[i];
        lang[n] = langs[i];
        n++;
    }
    *view = (qn_array_t){
        .items = items, .count = n, .cap = n, .is_test = is_test, .is_test_cap = n, .lang = lang};
}

/* ── Scala, Strategy 4 with an import map (#2360 follow-up) ──────────
 * Since Scala imports resolve (#2360), almost every Scala file reaches
 * Strategy 4 with an import map, and resolve_multi_with_imports keeps only
 * the import-reachable candidates. A method of the calling file itself is
 * never import-reachable, so an imported type's same-named method displaced
 * it: a bare `bimap` in EitherT.scala went to Bifunctor's syntax class. Scala
 * only; every other language keeps the shared path unchanged. */

/* The best candidate declared in the calling file (its QN extends the
 * caller's module QN), ranked as every pick is; NULL when there is none. */
static const char *scala_module_local_pick(const cbm_registry_t *r, const qn_array_t *arr,
                                           const char *module_qn, bool caller_test) {
    size_t mlen = module_qn ? strlen(module_qn) : 0;
    if (mlen == 0) {
        return NULL;
    }
    const char *local[CBM_SZ_256];
    uint8_t local_test[CBM_SZ_256];
    uint8_t local_lang[CBM_SZ_256];
    const uint8_t *flags = qn_test_flags(arr);
    const uint8_t *langs = qn_lang_flags(arr);
    int n = 0;
    for (int i = 0; i < arr->count && n < CBM_SZ_256; i++) {
        const char *qn = arr->items[i];
        if (strncmp(qn, module_qn, mlen) == 0 && qn[mlen] == '.') {
            local[n] = qn;
            local_test[n] = flags[i];
            local_lang[n] = langs ? langs[i] : (uint8_t)CBM_LANG_COUNT;
            n++;
        }
    }
    if (n == 0) {
        return NULL;
    }
    return best_by_import_distance(r, local, local_test, langs ? local_lang : NULL, n, module_qn,
                                   caller_test);
}

/* Same-file candidate first: the calling file's own candidate, when the
 * receiver gate a file without imports applies admits it (the exit at the end
 * of resolve_name_candidates). An empty result means: continue as before. */
static cbm_resolution_t scala_local_first(const cbm_registry_t *r, const qn_array_t *arr,
                                          const char *callee_name, const char *module_qn,
                                          bool caller_test) {
    const char *local = scala_module_local_pick(r, arr, module_qn, caller_test);
    if (!local || !receiver_chain_admits(r, callee_name, local, CBM_LANG_SCALA, false, false) ||
        value_receiver_blind(r, arr, callee_name, local, module_qn, NULL, 0, CBM_LANG_SCALA)) {
        return empty_result();
    }
    double conf = candidate_count_penalty(CONF_SUFFIX_MATCH, arr->count);
    return (cbm_resolution_t){local, "suffix_match", conf, arr->count};
}

/* Whether a C-family unique candidate is a Function defined in the caller's
 * own file: its name continues the caller's module QN with either its final
 * name (file scope) or a scope some definition declared inside a file
 * (scope_names). A header and its same-stem source share the module QN, and
 * that pairing is intended. A file in a subdirectory named like the caller's
 * file stem (src/util/strings.cc beside src/util.cc) continues the prefix with
 * a path segment instead, so it is not the caller's file. */
static bool c_family_own_file_function(const cbm_registry_t *r, const char *qn,
                                       const char *module_qn, CBMLanguage lang) {
    if (lang != CBM_LANG_C && lang != CBM_LANG_CPP && lang != CBM_LANG_CUDA) {
        return false;
    }
    size_t mlen = module_qn ? strlen(module_qn) : 0;
    if (mlen == 0 || strncmp(qn, module_qn, mlen) != 0 || qn[mlen] != '.') {
        return false;
    }
    const char *label = cbm_registry_label_of(r, qn);
    if (!label || strcmp(label, "Function") != 0) {
        return false;
    }
    const char *seg = qn + mlen + SKIP_ONE;
    const char *end = strchr(seg, '.');
    if (!end) {
        return true; /* defined at the top of the caller's file */
    }
    const char *args = memchr(seg, '<', (size_t)(end - seg));
    size_t len = (size_t)((args ? args : end) - seg);
    char scope[CBM_SZ_256];
    if (!r->scope_names || len == 0 || len >= sizeof(scope)) {
        return false;
    }
    memcpy(scope, seg, len);
    scope[len] = '\0';
    return cbm_ht_get(r->scope_names, scope) != NULL;
}

/* Strategies 3.5, 3 and 4 over one same-name candidate set. `lang` reaches
 * receiver_chain_admits and value_receiver_blind only (see there): it is the
 * calling file's language on the CALLS path and CBM_LANG_COUNT on every other
 * resolve. `file_lang`, its language on every path, reaches
 * is_import_reachable, `caller_test` best_by_import_distance only. */
static cbm_resolution_t resolve_name_candidates(const cbm_registry_t *r, const qn_array_t *arr,
                                                const char *callee_name, const char *module_qn,
                                                const char **import_vals, int import_count,
                                                CBMLanguage lang, CBMLanguage file_lang,
                                                bool caller_test) {
    gate_scope_t gate = gate_scope(lang);
    /* Strategy 3.5: a qualified callee disambiguates among multiple same-name
     * candidates by full qualified tail, before bare-name scoring collapses
     * them onto a single winner. */
    if (arr->count > 1) {
        const char *q = qualified_suffix_match(arr, callee_name, NULL);
        if (q) {
            return (cbm_resolution_t){q, "qualified_suffix", CONF_QUALIFIED_SUFFIX, REG_RESOLVED};
        }
    }

    /* Strategy 3: unique name, judged by the receiver gate only where it is
     * whole (gate_scope). */
    if (arr->count == SKIP_ONE) {
        bool own_file_function = c_family_own_file_function(r, arr->items[0], module_qn, lang);
        if (!receiver_chain_admits(r, callee_name, arr->items[0], lang, false, own_file_function) ||
            (gate == GATE_FULL &&
             value_receiver_blind(r, arr, callee_name, arr->items[0], module_qn, import_vals,
                                  import_count, lang))) {
            return empty_result();
        }
        double conf = CONF_UNIQUE_NAME;
        if (import_vals && import_count > 0 &&
            !is_import_reachable(arr->items[0], import_vals, import_count, file_lang)) {
            conf *= DEFAULT_CONFIDENCE;
        }
        return (cbm_resolution_t){arr->items[0], "unique_name", conf, REG_RESOLVED};
    }

    /* Strategy 4: multiple candidates */
    if (lang == CBM_LANG_SCALA && import_vals && import_count > 0) {
        cbm_resolution_t local = scala_local_first(r, arr, callee_name, module_qn, caller_test);
        if (local.qualified_name) {
            return local;
        }
    }
    if (import_vals && import_count > 0) {
        cbm_resolution_t res = resolve_multi_with_imports(r, arr, module_qn, import_vals,
                                                          import_count, file_lang, caller_test);
        /* An answer the file's imports do not reach came from the fallback
         * that ranks every candidate: a name-only guess like the exits here,
         * so on the CALLS path it passes the same receiver gates. Python has no
         * gate, but its guess passes the check the exit below makes: the
         * receiver of `Author.objects.create()` names a class, and a `create`
         * of any other class is not its method. The other languages without a
         * gate keep the guess: there the check took right links away too
         * (Kotlin: a nested class inherited through a subclass). */
        if (res.qualified_name && res.qualified_name[0] &&
            !is_import_reachable(res.qualified_name, import_vals, import_count, file_lang) &&
            (gate == GATE_OFF
                 ? lang == CBM_LANG_PYTHON &&
                       !receiver_chain_admits(r, callee_name, res.qualified_name, lang, false,
                                              false)
                 : (type_receiver_blind(r, arr, callee_name, res.qualified_name, lang) ||
                    value_receiver_blind(r, arr, callee_name, res.qualified_name, module_qn,
                                         import_vals, import_count, lang)))) {
            return empty_result();
        }
        return res;
    }
    const char *best =
        best_by_import_distance(r, (const char **)arr->items, qn_test_flags(arr),
                                qn_lang_flags(arr), arr->count, module_qn, caller_test);
    if (best) {
        if (!receiver_chain_admits(r, callee_name, best, lang, false, false) ||
            (gate != GATE_OFF &&
             value_receiver_blind(r, arr, callee_name, best, module_qn, NULL, 0, lang))) {
            return empty_result();
        }
        double conf = candidate_count_penalty(CONF_SUFFIX_MATCH, arr->count);
        return (cbm_resolution_t){best, "suffix_match", conf, arr->count};
    }
    return empty_result();
}

/* Strategy 3+4: Name lookup + suffix match. skip_members: the callee cannot
 * name a member (a bare C call: C has no methods, and a struct member is only
 * ever reached through its object), so Field and Method nodes do not compete.
 * With a Field in the bucket, a unique header function became a suffix_match
 * that the #725 guard then refused (.h is C++): kernel `put_page(page)`
 * 345 -> 9 callers (2026-10-13 graph audit). Dropping only the Fields made
 * libc `read()` the unique name of a C++ adapter's Method instead. */
/* Whether a qualified callee names a namespace of this project, judged from
 * what the registry knows. Its root segment, the part before the first `.` or
 * `::`, must be one of:
 *   - a name an import of this file binds through a path starting inside the
 *     project (`use crate::loom::cell::UnsafeCell`, `use super::Thing`, a
 *     workspace crate), whether or not that import resolved: a re-export
 *     often does not. `use std::...` and a dependency's path never count;
 *   - a name the import map holds (an import that resolved to project code);
 *   - a namespace the caller sits in or under: the matched candidate's QN,
 *     less the callee's own tail, is the caller's module or an ancestor of it
 *     (`other::Other::new()` beside `mod other;`).
 * Anything else may be a dependency's or the standard library's name that
 * happens to end like a project definition (#2924). A `crate::` / `self::` /
 * `super::` callee never reaches here: no QN has such a segment, so its whole
 * tail matches no candidate. */
static bool qualified_root_names_project(const char *callee_name, const char *candidate_qn,
                                         const char *module_qn, const char **import_keys,
                                         int import_count) {
    size_t root_len = strcspn(callee_name, ".:");
    if (root_len == 0) {
        return false;
    }
    for (int i = 0; i < _project_name_count; i++) {
        if (strlen(_project_names[i]) == root_len &&
            strncmp(_project_names[i], callee_name, root_len) == 0) {
            return true;
        }
    }
    for (int i = 0; import_keys && i < import_count; i++) {
        if (import_keys[i] && strlen(import_keys[i]) == root_len &&
            strncmp(import_keys[i], callee_name, root_len) == 0) {
            return true;
        }
    }
    /* The callee's tail, normalized as qualified_suffix_match does: `::` is
     * one character shorter than two. */
    size_t tail_len = strlen(callee_name);
    for (const char *s = strstr(callee_name, "::"); s; s = strstr(s + 2, "::")) {
        tail_len--;
    }
    size_t qlen = strlen(candidate_qn);
    if (!module_qn || strchr(candidate_qn, '#') || qlen < tail_len) {
        return false;
    }
    size_t ns_len = qlen - tail_len;
    if (ns_len == 0) {
        return true;
    }
    ns_len--; /* the '.' before the tail */
    size_t mlen = strlen(module_qn);
    return mlen >= ns_len && strncmp(module_qn, candidate_qn, ns_len) == 0 &&
           (mlen == ns_len || module_qn[ns_len] == '.');
}

static cbm_resolution_t resolve_name_lookup(const cbm_registry_t *r, const char *callee_name,
                                            const char *module_qn, const char **import_keys,
                                            const char **import_vals, int import_count,
                                            bool skip_members, CBMLanguage lang,
                                            CBMLanguage file_lang, bool caller_test) {
    const char *lookup = simple_name(callee_name);
    const qn_array_t *arr = cbm_ht_get(r->by_name, lookup);
    if (!arr || arr->count == 0) {
        return empty_result();
    }
    if (arr->count > REG_MAX_CANDIDATES) {
        /* Too many to weigh by name. A qualified callee whose whole tail names
         * one candidate needs no weighing (#2924): one string comparison each,
         * no reachability walk, and a bare name returns before the loop. It
         * answers only when the callee's root names this project's own
         * namespace; a dependency's name that ends alike abstains, as it did
         * before. */
        /* A Rust path is written with `::`; a `.` there is a method call on a
         * value, whose name only happens to match a module or type. */
        if (lang == CBM_LANG_RUST && strchr(callee_name, '.')) {
            return empty_result();
        }
        const char *q = qualified_suffix_match(arr, callee_name, skip_members ? r : NULL);
        if (q &&
            qualified_root_names_project(callee_name, q, module_qn, import_keys, import_count)) {
            return (cbm_resolution_t){q, "qualified_suffix", CONF_QUALIFIED_SUFFIX, REG_RESOLVED};
        }
        return empty_result(); /* unresolvably ambiguous — see REG_MAX_CANDIDATES */
    }
    qn_array_t unfenced;
    char *unfenced_items[REG_MAX_CANDIDATES];
    uint8_t unfenced_test[REG_MAX_CANDIDATES];
    uint8_t unfenced_lang[REG_MAX_CANDIDATES];
    if (candidates_without_fenced_fields(r, lookup, arr, &unfenced, unfenced_items, unfenced_test,
                                         unfenced_lang)) {
        if (unfenced.count == 0) {
            return empty_result();
        }
        arr = &unfenced;
    }
    bool member_call = (lang == CBM_LANG_CPP || lang == CBM_LANG_CUDA) && strchr(callee_name, '.');
    /* A bare Python CALL (lang is the call's language only on
     * the CALLS path) never binds a Method by a name guess. */
    if (lang == CBM_LANG_PYTHON && !strpbrk(callee_name, ".:")) {
        qn_array_t view;
        char *view_items[REG_MAX_CANDIDATES];
        uint8_t view_test[REG_MAX_CANDIDATES];
        uint8_t view_lang[REG_MAX_CANDIDATES];
        py_bare_call_candidates(r, arr, &view, view_items, view_test, view_lang);
        if (view.count == 0) {
            return empty_result();
        }
        if (view.count < arr->count) {
            return resolve_name_candidates(r, &view, callee_name, module_qn, import_vals,
                                           import_count, lang, file_lang, caller_test);
        }
    }
    if (skip_members || member_call) {
        qn_array_t view;
        char *view_items[REG_MAX_CANDIDATES];
        uint8_t view_test[REG_MAX_CANDIDATES];
        uint8_t view_lang[REG_MAX_CANDIDATES];
        candidates_without(r, arr, skip_members, &view, view_items, view_test, view_lang);
        if (view.count == 0) {
            return empty_result();
        }
        return resolve_name_candidates(r, &view, callee_name, module_qn, import_vals, import_count,
                                       lang, file_lang, caller_test);
    }
    return resolve_name_candidates(r, arr, callee_name, module_qn, import_vals, import_count, lang,
                                   file_lang, caller_test);
}

/* The strategy chain shared by both public resolve variants (no caching here —
 * cbm_registry_resolve owns the per-file cache). `lang`: see
 * receiver_chain_admits; `file_lang`: the calling file's language, for any
 * resolve (CBM_LANG_COUNT when unknown; see index_file_made); `caller_test`:
 * see best_by_import_distance. */
static cbm_resolution_t registry_resolve_chain(const cbm_registry_t *r, const char *callee_name,
                                               const char *module_qn, const char **import_map_keys,
                                               const char **import_map_vals, int import_map_count,
                                               size_t scope_len, bool skip_members,
                                               CBMLanguage lang, CBMLanguage file_lang,
                                               bool caller_test) {
    /* Split callee at the first path separator: "pkg.Func" → prefix="pkg",
     * suffix="Func".  Rust/C++ use "::" rather than ".", so honor whichever
     * separator appears first ("lib::square" → prefix="lib", suffix="square").
     * Both separators are unambiguous, so handling "::" never affects "."-only
     * callees. */
    char prefix[CBM_SZ_256] = {0};
    const char *suffix = NULL;
    const char *dot = strchr(callee_name, '.');
    const char *colons = strstr(callee_name, "::");
    const char *sep = dot;
    size_t sep_len = SKIP_ONE; /* length of '.' */
    if (colons && (!sep || colons < sep)) {
        sep = colons;
        sep_len = 2; /* length of "::" */
    }
    if (sep) {
        size_t plen = sep - callee_name;
        if (plen >= sizeof(prefix)) {
            plen = sizeof(prefix) - SKIP_ONE;
        }
        memcpy(prefix, callee_name, plen);
        prefix[plen] = '\0';
        suffix = sep + sep_len;
    } else {
        snprintf(prefix, sizeof(prefix), "%s", callee_name);
    }

    /* Strategy 1: import map. Strategies 1 and 2 read the exact map, which
     * holds typed-only definitions for the typed resolvers: inside both, a
     * lookup that lands on one is a miss, so each goes on to its own fallback
     * exactly as it does without the definition (cbm_registry_add_typed_only). */
    cbm_resolution_t res =
        resolve_import_map(r, prefix, suffix, import_map_keys, import_map_vals, import_map_count);
    /* Haskell: `S` of `import qualified Data.Tool as S` names the module, and
     * only in `S.f`. A bare `S x` is the constructor S. */
    if (file_lang == CBM_LANG_HASKELL && !suffix && res.qualified_name && res.qualified_name[0] &&
        strcmp(simple_name(res.qualified_name), prefix) != 0) {
        res = empty_result();
    }
    /* An index file's definitions leave its stem out (lang_scope_len), so
     * their scope is the directory. A Python package (`__init__`) keeps its
     * one scope unfiltered, as before. */
    size_t module_len = module_qn ? strlen(module_qn) : 0;
    bool index_scope = scope_len < module_len && strcmp(module_qn + scope_len, ".__init__") != 0;
    if (!(res.qualified_name && res.qualified_name[0]) && index_scope) {
        /* Strategy 2: same module, first under the whole module QN, as for
         * every other file: a dotted stem (`foo.index.ts`) names its
         * definitions so. */
        res = resolve_same_module(r, callee_name, suffix, module_qn, module_len, false, file_lang);
    }
    if (!(res.qualified_name && res.qualified_name[0]) && (!index_scope || !suffix)) {
        /* Strategy 2: same module. Under an index file's scope only a bare
         * name looks, and only what this index file made stands: sibling
         * files, a `dir.ext` beside it and a package's __init__ share that
         * scope and fall through to the name lookup exactly as before. A
         * name with a receiver (`ws.close`, `this.x`, `make().render`) names
         * some object's member, which the file's own function of that name
         * seldom is: it goes on exactly as before too. */
        res = resolve_same_module(r, callee_name, suffix, module_qn, scope_len, index_scope,
                                  file_lang);
        /* The scope's QN can name another file's node: index.html and index.js
         * that both define `text` share one, and an index file's nested
         * `cloneDeep` is the QN of cloneDeep.js's Module. Such an answer is
         * dropped, and the call gets what the chain gives without this step. */
        if (index_scope && res.qualified_name && res.qualified_name[0] &&
            !index_answer_is_callers(res.qualified_name)) {
            res = empty_result();
        }
    }
    if (!(res.qualified_name && res.qualified_name[0])) {
        /* Strategy 3+4: name lookup */
        res = resolve_name_lookup(r, callee_name, module_qn, import_map_keys, import_map_vals,
                                  import_map_count, skip_members, lang, file_lang, caller_test);
    }
    return res;
}

/* The recorded language of the registry entry `qn` (the owned key pointer a
 * resolution returns), or CBM_LANG_COUNT when unknown. The by-name bucket is
 * at most REG_MAX_CANDIDATES long whenever a name strategy produced `qn`,
 * except for a qualified_suffix answer from a longer one. */
static CBMLanguage registry_entry_language(const cbm_registry_t *r, const char *qn) {
    const qn_array_t *arr = cbm_ht_get(r->by_name, simple_name(qn));
    if (!arr) {
        return CBM_LANG_COUNT;
    }
    for (int i = 0; i < arr->count; i++) {
        if (arr->items[i] == qn || strcmp(arr->items[i], qn) == 0) {
            return (CBMLanguage)arr->lang[i];
        }
    }
    return CBM_LANG_COUNT;
}

/* Confidence of an answer the receiver's name chose: a guess, above the plain
 * short-name ones because owner and method both carry the spelled names. */
#define CONF_RECEIVER_NAME 0.85

bool cbm_registry_receiver_name_lang(CBMLanguage lang) {
    return lang != CBM_LANG_GO && lang != CBM_LANG_OCAML && lang != CBM_LANG_FSHARP &&
           lang != CBM_LANG_VB6 && lang != CBM_LANG_PHP;
}

/* The owner segment of `qn`, the one before its last. An overload's parameter
 * list holds no dot (callable_sig.h), so it stays with the name. 0: no owner. */
static size_t qn_owner_segment(const char *qn, const char **seg) {
    const char *last = strrchr(qn, '.');
    const char *start = last;
    while (start && start > qn && start[-1] != '.') {
        start--;
    }
    *seg = start;
    return last ? (size_t)(last - start) : 0;
}

static bool owner_is(const char *qn, const char *name, size_t name_len) {
    const char *seg = NULL;
    size_t len = qn_owner_segment(qn, &seg);
    return len > 0 && len == name_len && strncmp(seg, name, len) == 0;
}

/* Whether `qn`'s owner is the receiver's name with its first letter capitalized
 * (`store` -> Store) or the interface of that name (IStore). The whole segment:
 * a part of it would let `f.Close()` name FileStore. */
static bool owner_named_by(const char *qn, const char *recv, size_t recv_len) {
    const char *seg = NULL;
    size_t len = qn_owner_segment(qn, &seg);
    if (len == recv_len + SKIP_ONE && seg[0] == 'I') {
        seg++;
        len--;
    }
    return len > 0 && len == recv_len && seg[0] == ascii_upper(recv[0]) &&
           strncmp(seg + SKIP_ONE, recv + SKIP_ONE, recv_len - SKIP_ONE) == 0;
}

/* The words of `qn`'s owner end with the words of the receiver (`store` and
 * FileStore, `db` and AppDb). Not the other way round: a `userService` is no
 * Service. */
static bool owner_ends_with(const char *qn, const gate_words_t *recv) {
    const char *seg = NULL;
    size_t len = qn_owner_segment(qn, &seg);
    gate_words_t owner;
    gate_words(seg, len, &owner);
    bool ends = recv->n > 0 && recv->n <= owner.n;
    for (int i = 0; ends && i < recv->n; i++) {
        ends = gate_word_eq(&owner, owner.n - recv->n + i, recv, i);
    }
    return ends;
}

static bool is_c_family(CBMLanguage lang) {
    return lang == CBM_LANG_C || lang == CBM_LANG_CPP || lang == CBM_LANG_CUDA;
}

/* `path` without its folders, if `name_only`, and without its extension. */
static size_t path_stem(const char **path, bool name_only) {
    const char *slash = strrchr(*path, '/');
    const char *name = slash ? slash + SKIP_ONE : *path;
    const char *dot = strrchr(name, '.');
    const char *end = dot ? dot : name + strlen(name);
    if (name_only) {
        *path = name;
    }
    return (size_t)(end - *path);
}

/* Whether an include of the header `header` reaches `path`: the same file, the
 * source beside it, or a source of that name anywhere (include/kit/store.h and
 * src/store.cpp). Another header of the name is another header. */
static bool include_reaches(const char *header, const char *path) {
    const char *ext = strrchr(path, '.');
    bool is_source = ext && (ext[SKIP_ONE] == 'c' || ext[SKIP_ONE] == 'C');
    size_t a = path_stem(&header, is_source);
    size_t b = path_stem(&path, is_source);
    return a == b && strncmp(header, path, a) == 0;
}

/* The folder of `path` inside its source tree: behind the last src/<set>/<language>/
 * of it, so that the tests of a package and the package of another module have the
 * same. Without such a root, the whole folder. */
static const char *package_folder(const char *path, size_t *len) {
    static const char *const languages[] = {"java", "kotlin", "scala", "groovy"};
    const char *root = path;
    for (const char *at = path, *next = NULL; at; at = next) {
        next = strchr(at, '/');
        next = next ? next + SKIP_ONE : NULL;
        const char *set = strncmp(at, "src/", 4) == 0 ? strchr(next, '/') : NULL;
        for (size_t i = 0; set && i < sizeof(languages) / sizeof(languages[0]); i++) {
            size_t n = strlen(languages[i]);
            /* scala-2.13 is a folder of Scala sources as well */
            bool names = strncmp(set + SKIP_ONE, languages[i], n) == 0 &&
                         (set[SKIP_ONE + n] == '/' || set[SKIP_ONE + n] == '-');
            const char *end = names ? strchr(set + SKIP_ONE + n, '/') : NULL;
            root = end ? end + SKIP_ONE : root;
        }
    }
    const char *slash = strrchr(root, '/');
    *len = slash ? (size_t)(slash - root) : 0;
    return root;
}

static bool in_same_package(const char *a, const char *b) {
    size_t a_len = 0;
    size_t b_len = 0;
    const char *a_folder = package_folder(a, &a_len);
    const char *b_folder = package_folder(b, &b_len);
    return a_len == b_len && strncmp(a_folder, b_folder, a_len) == 0;
}

/* The languages in which a folder of a source tree is a package, whose files see each
 * other's classes without an import. */
static bool folder_is_package(CBMLanguage lang) {
    return lang == CBM_LANG_JAVA || lang == CBM_LANG_KOTLIN || lang == CBM_LANG_SCALA ||
           lang == CBM_LANG_GROOVY;
}

/* A wildcard import of a package ends at one file of it, whichever. It reaches the
 * classes of all of them. */
static bool wildcard_reaches(const cbm_gbuf_node_t *target, const cbm_gbuf_node_t *node) {
    return target && target->label && strcmp(target->label, "File") == 0 && target->file_path &&
           node->file_path && in_same_package(target->file_path, node->file_path);
}

/* Whether an IMPORTS edge of the calling file ends at `node`'s file, or at its folder
 * (a Kotlin file need not be called like its class): the edge that binds `local`, or
 * any for NULL. */
static bool import_edge_reaches(const cbm_gbuf_t *gb, const cbm_gbuf_node_t *node,
                                const char *local) {
    static const char key[] = "\"local_name\":\"";
    const cbm_gbuf_node_t *file = cbm_pipeline_file_node(gb, cbm_gbuf_project(gb), _caller_file);
    const cbm_gbuf_edge_t **edges = NULL;
    int count = 0;
    if (!file || !node->file_path ||
        cbm_gbuf_find_edges_by_source_type(gb, file->id, "IMPORTS", &edges, &count) != 0) {
        return false;
    }
    size_t local_len = local ? strlen(local) : 0;
    for (int i = 0; i < count; i++) {
        CBM_LSP_WORK(1);
        const char *props = edges[i]->properties_json;
        const char *bound = local && props ? strstr(props, key) : NULL;
        if (local && (!bound || strncmp(bound + sizeof(key) - SKIP_ONE, local, local_len) != 0 ||
                      bound[sizeof(key) - SKIP_ONE + local_len] != '"')) {
            continue;
        }
        const cbm_gbuf_node_t *target = cbm_gbuf_find_by_id(gb, edges[i]->target_id);
        if (!local && props && strstr(props, "\"local_name\":\"*\"") &&
            wildcard_reaches(target, node)) {
            return true;
        }
        size_t len = target && target->file_path ? strlen(target->file_path) : 0;
        if (len > 0 && strncmp(target->file_path, node->file_path, len) == 0 &&
            (!node->file_path[len] ||
             (node->file_path[len] == '/' && !strchr(node->file_path + len + SKIP_ONE, '/')))) {
            return true;
        }
    }
    return false;
}

/* Whether one import reaches `node`. An include of C or C++ ends at the File node of a
 * header. Kotlin: the parallel route's map holds the path an import writes, which its
 * folders need not follow, so the edge answers. */
static bool import_reaches(const cbm_gbuf_t *gb, const cbm_gbuf_node_t *node, const char *key,
                           const char *val, CBMLanguage lang) {
    if (lang == CBM_LANG_KOTLIN && _caller_file) {
        return key && import_edge_reaches(gb, node, key);
    }
    if (!is_c_family(lang)) {
        return import_parts_meet(node->qualified_name, &val, SKIP_ONE, lang) ||
               (folder_is_package(lang) && key && strcmp(key, "*") == 0 &&
                wildcard_reaches(cbm_gbuf_find_by_qn(gb, val), node));
    }
    const cbm_gbuf_node_t *header = cbm_gbuf_find_by_qn(gb, val);
    return header && header->file_path && node->file_path &&
           include_reaches(header->file_path, node->file_path);
}

/* The languages whose imports name a class (or, in C and C++, a header called like it;
 * in C#, its namespace). A Ruby require or an Objective-C header says nothing about the
 * class a variable stands for. */
static bool imports_name_classes(CBMLanguage lang) {
    return folder_is_package(lang) || lang == CBM_LANG_RUST || lang == CBM_LANG_CSHARP ||
           is_c_family(lang);
}

/* Whether an import of `lang` may end beside the class it names, in its file, its
 * module or its folder, so that reaching a class says little about it. */
static bool import_reach_is_loose(CBMLanguage lang) {
    return folder_is_package(lang) || lang == CBM_LANG_RUST;
}

/* Whether `name` is `qn`'s owner, word by word: file_store is FileStore. */
static bool owner_has_words_of(const char *qn, const char *name, size_t name_len) {
    const char *seg = NULL;
    size_t len = qn_owner_segment(qn, &seg);
    gate_words_t owner;
    gate_words_t words;
    gate_words(seg, len, &owner);
    gate_words(name, name_len, &words);
    bool same = owner.n > 0 && owner.n == words.n;
    for (int i = 0; same && i < words.n; i++) {
        same = gate_word_eq(&owner, i, &words, i);
    }
    return same;
}

/* Whether one import names the owner of `qn`, a member of it (`import static
 * zz.FileStore.make`) or the file called like it (file_store.h). */
static bool import_names_owner(const cbm_gbuf_t *gb, const char *qn, const char *key,
                               const char *val, CBMLanguage lang) {
    size_t owner_end = (size_t)(strrchr(qn, '.') - qn);
    const char *leaf = strrchr(val, '.');
    const cbm_gbuf_node_t *file = is_c_family(lang) ? cbm_gbuf_find_by_qn(gb, val) : NULL;
    const char *header = file ? file->file_path : NULL;
    size_t stem = header ? path_stem(&header, true) : 0;
    return (key && owner_has_words_of(qn, key, strlen(key))) ||
           (leaf && owner_has_words_of(qn, leaf + SKIP_ONE, strlen(leaf + SKIP_ONE))) ||
           (header && owner_has_words_of(qn, header, stem)) ||
           (strncmp(val, qn, owner_end) == 0 && val[owner_end] == '.');
}

/* Whether the owner of `qn` stands inside another class. */
static bool owner_is_nested(const cbm_registry_t *r, const char *qn) {
    const char *seg = NULL;
    size_t len = qn_owner_segment(qn, &seg);
    char outer[CBM_SZ_1K];
    size_t n = len > 0 && seg > qn ? (size_t)(seg - qn) - SKIP_ONE : 0;
    if (n == 0 || n >= sizeof(outer)) {
        return false;
    }
    memcpy(outer, qn, n);
    outer[n] = '\0';
    return cbm_label_is_type_like(cbm_registry_label_of(r, outer));
}

/* Whether the calling file sees `node` without an import: it stands in that file,
 * or, where the language sees the whole package, in its package (for C# in a folder
 * above as well: an enclosing namespace). A class inside another class of the
 * package is not what its bare name means there. */
static bool pick_sees_unimported(const cbm_registry_t *r, const cbm_gbuf_node_t *node,
                                 CBMLanguage lang) {
    if (!_caller_file || !node->file_path) {
        return false;
    }
    if (strcmp(node->file_path, _caller_file) == 0) {
        return true;
    }
    bool package = folder_is_package(lang) || lang == CBM_LANG_CSHARP;
    if (!package || owner_is_nested(r, node->qualified_name)) {
        return false;
    }
    if (lang == CBM_LANG_CSHARP) {
        const char *slash = strrchr(node->file_path, '/');
        size_t folder = slash ? (size_t)(slash - node->file_path) + SKIP_ONE : 0;
        return strncmp(node->file_path, _caller_file, folder) == 0;
    }
    return in_same_package(node->file_path, _caller_file);
}

/* The names that the calling file's imports bind to something called differently, in
 * `table`. */
static void aliases_read(CBMHashTable *table, const char **import_keys, const char **import_vals,
                         int import_count) {
    for (int i = 0; table && i < import_count; i++) {
        CBM_LSP_WORK(1);
        const char *leaf = strrchr(import_vals[i], '.');
        if (import_keys[i] && leaf && strcmp(leaf + SKIP_ONE, import_keys[i]) != 0 &&
            !cbm_ht_get(table, import_keys[i])) {
            cbm_ht_set(table, import_keys[i], (void *)(leaf + SKIP_ONE));
        }
    }
}

/* What the file calls by the receiver's name through an alias (`import
 * zz.DiskSink as Store`): the last name of the import's path, or NULL. The aliases
 * are read once per calling file. */
static const char *alias_named_by(const char *recv, size_t recv_len, const char **import_keys,
                                  const char **import_vals, int import_count) {
    char name[CBM_SZ_256];
    if (import_count <= 0 || recv_len == 0 || recv_len >= sizeof(name)) {
        return NULL;
    }
    memcpy(name, recv, recv_len);
    name[0] = ascii_upper(recv[0]);
    name[recv_len] = '\0';
    CBMHashTable *table = _pick_aliases;
    if (!table) {
        table = cbm_ht_create(CBM_SZ_16);
        aliases_read(table, import_keys, import_vals, import_count);
        _pick_aliases = _caller_file ? table : NULL;
    }
    const char *alias = table ? cbm_ht_get(table, name) : NULL;
    if (!_pick_aliases) {
        cbm_ht_free(table);
    }
    return alias;
}

/* The rank of a candidate of the pick, lower is better. */
enum {
    PICK_NAMED_IMPORTED,   /* Store.save, by an import of the class */
    PICK_NAMED_VISIBLE,    /* Store.save of the file or its package */
    PICK_NAMED_REACHED,    /* Store.save, by an import of its package or beside it */
    PICK_RELATED_IMPORTED, /* FileStore.save, by an import of the class */
    PICK_RELATED_REEXPORT, /* the same, and the import ends at another file */
    PICK_NAMED_ELSEWHERE,
    PICK_NONE, /* no candidate */
};

/* What the calling file's imports say of `node`, read once per calling file and
 * definition: a file calls one method at many places. Each import answers for itself:
 * one that reaches the class and another that names it are no import of it. */
enum { PICK_ASKED = 1, PICK_REACHED = 2, PICK_BY_NAME = 4, PICK_IMPORTED = 8 };

static uintptr_t pick_read_imports(const cbm_gbuf_t *gb, const cbm_gbuf_node_t *node,
                                   const char **import_keys, const char **import_vals,
                                   int import_count, CBMLanguage lang) {
    bool edges = lang == CBM_LANG_KOTLIN && _caller_file;
    bool reached = edges && import_edge_reaches(gb, node, NULL);
    uintptr_t said = PICK_ASKED;
    for (int i = 0; i < import_count; i++) {
        CBM_LSP_WORK(1);
        bool names =
            import_names_owner(gb, node->qualified_name, import_keys[i], import_vals[i], lang);
        bool ask = edges ? names && reached : names || !reached;
        bool reaches = ask && import_reaches(gb, node, import_keys[i], import_vals[i], lang);
        reached = reached || reaches;
        said |= (names ? PICK_BY_NAME : 0) | (names && reaches ? PICK_IMPORTED : 0);
    }
    if (lang == CBM_LANG_CSHARP) {
        /* A using names a namespace: every class that it reaches is imported. */
        return PICK_ASKED | (reached ? PICK_REACHED | PICK_BY_NAME | PICK_IMPORTED : 0);
    }
    return said | (reached ? PICK_REACHED : 0);
}

static uintptr_t pick_imports_say(const cbm_gbuf_t *gb, const cbm_gbuf_node_t *node,
                                  const char **import_keys, const char **import_vals,
                                  int import_count, CBMLanguage lang) {
    if (import_count <= 0) {
        return PICK_ASKED;
    }
    _pick_imports = _pick_imports || !_caller_file ? _pick_imports : cbm_ht_create(CBM_SZ_64);
    uintptr_t said = _pick_imports ? (uintptr_t)cbm_ht_get(_pick_imports, node->qualified_name) : 0;
    if (!said) {
        said = pick_read_imports(gb, node, import_keys, import_vals, import_count, lang);
        if (_pick_imports) {
            cbm_ht_set(_pick_imports, node->qualified_name, (void *)said);
        }
    }
    return said;
}

static int pick_rank(const cbm_registry_t *r, const cbm_gbuf_t *gb, const cbm_gbuf_node_t *node,
                     bool named, const char **import_keys, const char **import_vals,
                     int import_count, CBMLanguage lang) {
    uintptr_t said = pick_imports_say(gb, node, import_keys, import_vals, import_count, lang);
    if (!named) {
        return (said & PICK_IMPORTED) != 0  ? PICK_RELATED_IMPORTED
               : (said & PICK_BY_NAME) != 0 ? PICK_RELATED_REEXPORT
                                            : PICK_NONE;
    }
    if (said & (import_reach_is_loose(lang) ? PICK_IMPORTED : PICK_REACHED)) {
        return PICK_NAMED_IMPORTED;
    }
    if (pick_sees_unimported(r, node, lang)) {
        return PICK_NAMED_VISIBLE;
    }
    return (said & PICK_REACHED) != 0 ? PICK_NAMED_REACHED : PICK_NAMED_ELSEWHERE;
}

cbm_resolution_t cbm_registry_receiver_name_pick(const cbm_registry_t *r, const cbm_gbuf_t *gb,
                                                 cbm_resolution_t res, const char *callee_name,
                                                 const char *module_qn, const char **import_keys,
                                                 const char **import_vals, int import_count,
                                                 CBMLanguage lang, bool caller_test) {
    if (!r || !callee_name || !res.qualified_name || res.candidate_count <= SKIP_ONE ||
        !cbm_registry_receiver_name_lang(lang)) {
        return res;
    }
    const char *dot = strchr(callee_name, '.');
    if (!dot) {
        return res;
    }
    const char *method = dot + SKIP_ONE;
    const char *recv = callee_name;
    if (recv[0] == '_') {
        recv++;
    }
    if (recv[0] == 'm' && recv[SKIP_ONE] == '_') {
        recv += PAIR_LEN;
    }
    const qn_array_t *arr = recv < dot ? cbm_ht_get(r->by_name, method) : NULL;
    if (!arr || arr->count > REG_MAX_CANDIDATES) {
        return res;
    }
    size_t recv_len = (size_t)(dot - recv);
    gate_words_t recv_words;
    gate_words(recv, recv_len, &recv_words);
    const char *alias = alias_named_by(recv, recv_len, import_keys, import_vals, import_count);
    const uint8_t *tests = qn_test_flags(arr);
    const uint8_t *langs = qn_lang_flags(arr);
    const char *owners[REG_MAX_CANDIDATES];
    uint8_t owner_test[REG_MAX_CANDIDATES];
    uint8_t owner_lang[REG_MAX_CANDIDATES];
    int count = 0;
    int best_rank = PICK_NONE;
    for (int i = 0; i < arr->count; i++) {
        CBM_LSP_WORK(1);
        const char *qn = arr->items[i];
        bool named =
            owner_named_by(qn, recv, recv_len) || (alias && owner_is(qn, alias, strlen(alias)));
        /* A capital names a type and no other (`File.open()` is no AsyncFile). */
        bool related = !named && !ascii_is_upper(recv[0]) && imports_name_classes(lang) &&
                       owner_ends_with(qn, &recv_words);
        if ((!named && !related) || (tests[i] && !caller_test) ||
            !cbm_lang_resolution_compatible(lang, (CBMLanguage)langs[i])) {
            continue;
        }
        const cbm_gbuf_node_t *node = cbm_gbuf_find_by_qn(gb, qn);
        if (!node) {
            continue;
        }
        int rank = pick_rank(r, gb, node, named, import_keys, import_vals, import_count, lang);
        if (recv_len == SKIP_ONE && rank > PICK_NAMED_VISIBLE) {
            rank = PICK_NONE;
        }
        if (rank > best_rank || rank == PICK_NONE) {
            continue;
        }
        if (rank < best_rank) {
            count = 0;
            best_rank = rank;
        }
        owners[count] = qn;
        owner_test[count] = tests[i];
        owner_lang[count] = langs[i];
        count++;
    }
    if (count == 0) {
        return res;
    }
    const char *best =
        best_by_import_distance(r, owners, owner_test, owner_lang, count, module_qn, caller_test);
    return (cbm_resolution_t){best, "field_type_hint", CONF_RECEIVER_NAME, res.candidate_count};
}

/* The cross-language veto (see cbm_lang_resolution_compatible). A name-only
 * answer carries no import or module evidence, so it only stands when the
 * caller's language can call the target: a JS `app.get` must not bind
 * Python's builtins.dict.get because it is the one "get" in the project.
 * Callers turn a vetoed answer into an EMPTY resolution BEFORE their empty-
 * resolution fallbacks, so route registration / HTTP classification still
 * run. A veto, not a re-pick among the remaining candidates: re-picking
 * promotes the next same-language short-name guess (measured on n8n: +3.1k
 * CALLS, 88% of them jest `describe()` bound to a project method).
 * field_type_hint is included: it is a guess by name as well. */
bool cbm_registry_name_guess_vetoed(const cbm_registry_t *r, CBMLanguage caller_lang,
                                    const cbm_resolution_t *res) {
    if (!r || !res || caller_lang < 0 || caller_lang >= CBM_LANG_COUNT || !res->qualified_name ||
        !res->qualified_name[0] || !res->strategy) {
        return false;
    }
    if (strcmp(res->strategy, "unique_name") != 0 && strcmp(res->strategy, "suffix_match") != 0 &&
        strcmp(res->strategy, "qualified_suffix") != 0 &&
        strcmp(res->strategy, "field_type_hint") != 0 &&
        strcmp(res->strategy, "same_module") != 0) {
        return false;
    }
    return !cbm_lang_resolution_compatible(caller_lang,
                                           registry_entry_language(r, res->qualified_name));
}

/* call_lang: the calling file's language for a CALLS resolve, CBM_LANG_COUNT
 * for every other one (see receiver_chain_admits). caller_test: the reference
 * comes from test or test-double code (see best_by_import_distance). */
static cbm_resolution_t registry_resolve_scoped(const cbm_registry_t *r, const char *callee_name,
                                                const char *module_qn, const char **import_map_keys,
                                                const char **import_map_vals, int import_map_count,
                                                size_t scope_len, bool skip_members,
                                                CBMLanguage call_lang, CBMLanguage file_lang,
                                                bool caller_test) {
    if (!r || !callee_name) {
        return empty_result();
    }

    /* Per-file cache: same callee_name in N call sites → 1 chain walk
     * + N-1 O(1) hash hits. module_qn is constant per file so the
     * cache key only needs callee_name. Within one file call_lang is
     * either the file's own language (a CALLS resolve, which the receiver
     * gate and the C# keyword rule read) or CBM_LANG_COUNT, so "is it a
     * CALLS resolve" pins it and is all the entry has to record of it
     * beside the C# bit; the caller's test verdict can differ between two
     * functions of one file. */
    bool calls_path = call_lang < CBM_LANG_COUNT;
    bool cs_keywords = call_lang == CBM_LANG_CSHARP;
    resolve_cache_entry_t *cached =
        _resolve_cache ? (resolve_cache_entry_t *)cbm_ht_get(_resolve_cache, callee_name) : NULL;
    if (cached && cached->scope_len == scope_len && cached->skip_members == skip_members &&
        cached->calls_path == calls_path && cached->cs_keywords == cs_keywords &&
        cached->caller_test == caller_test && cached->file_lang == file_lang &&
        cached->caller_file == _caller_file)
        return cached->res;

    cbm_resolution_t res = registry_resolve_chain(r, callee_name, module_qn, import_map_keys,
                                                  import_map_vals, import_map_count, scope_len,
                                                  skip_members, call_lang, file_lang, caller_test);

    /* Data relations (Table/View) are lineage-only registry members: common
     * table names (users, orders, config) collide with code identifiers across
     * every language, so the DEFAULT resolve never returns them — a veto, not a
     * re-route, so a name-collision does not fall through to a weaker strategy.
     * Every consumer (CALLS/USAGE/READS/WRITES/THROWS/handlers/decorators,
     * present and future) is thereby relation-safe by construction. The SQL
     * lineage path opts in via cbm_registry_resolve_lineage. */
    if (res.qualified_name && res.qualified_name[0] &&
        cbm_label_is_relation(cbm_registry_label_of(r, res.qualified_name))) {
        res = empty_result();
    }

    /* Cache the result (including empty — caching the negative answer
     * is just as valuable; same name asks the same question). */
    if (cached) {
        /* Same key, different effective scope: reuse its owned entry/key. */
        cached->res = res;
        cached->scope_len = scope_len;
        cached->skip_members = skip_members;
        cached->calls_path = calls_path;
        cached->cs_keywords = cs_keywords;
        cached->caller_test = caller_test;
        cached->file_lang = file_lang;
        cached->caller_file = _caller_file;
    } else if (_resolve_cache) {
        resolve_cache_entry_t *e = (resolve_cache_entry_t *)malloc(sizeof(*e));
        if (e) {
            e->res = res;
            e->scope_len = scope_len;
            e->skip_members = skip_members;
            e->calls_path = calls_path;
            e->cs_keywords = cs_keywords;
            e->caller_test = caller_test;
            e->file_lang = file_lang;
            e->caller_file = _caller_file;
            char *kdup = strdup(callee_name);
            if (kdup) {
                cbm_ht_set(_resolve_cache, kdup, e);
            } else {
                free(e);
            }
        }
    }
    return res;
}

/* Read labels from the uncapped selector. Types may contain commas in
 * tuples, generic arguments or function types, so only top-level commas split
 * parameters. The type text is used only to recognize a trailing closure. */
typedef struct {
    int parens;
    int brackets;
    int angles;
} swift_parameter_depth_t;

static void swift_parameter_depth_step(swift_parameter_depth_t *depth, char ch, char previous) {
    switch (ch) {
    case '(':
        depth->parens++;
        break;
    case ')':
        if (depth->parens > 0) {
            depth->parens--;
        }
        break;
    case '[':
        depth->brackets++;
        break;
    case ']':
        if (depth->brackets > 0) {
            depth->brackets--;
        }
        break;
    case '<':
        depth->angles++;
        break;
    case '>':
        if (depth->angles > 0 && previous != '=') {
            depth->angles--;
        }
        break;
    default:
        break;
    }
}

static bool swift_type_wraps(const char *start, const char *end) {
    if (*start != '(') {
        return false;
    }
    swift_parameter_depth_t depth = {0};
    bool comma = false;
    for (const char *p = start; p < end; p++) {
        swift_parameter_depth_step(&depth, *p, p == start ? '\0' : p[-SKIP_ONE]);
        if (*p == ')' && depth.parens == 0) {
            return p == end - SKIP_ONE && !comma;
        }
        if (*p == ',' && depth.parens == SKIP_ONE && depth.brackets == 0 && depth.angles == 0) {
            comma = true;
        }
    }
    return false;
}

static bool swift_type_is_closure(const char *start, const char *end) {
    while (start < end) {
        if (end[-SKIP_ONE] == '?') {
            end--;
            continue;
        }
        if (!swift_type_wraps(start, end)) {
            break;
        }
        start++;
        end--;
    }
    swift_parameter_depth_t depth = {0};
    for (const char *p = start; p + SKIP_ONE < end; p++) {
        if (*p == '=' && p[SKIP_ONE] == '>' && depth.parens == 0 && depth.brackets == 0 &&
            depth.angles == 0) {
            return true;
        }
        swift_parameter_depth_step(&depth, *p, p == start ? '\0' : p[-SKIP_ONE]);
    }
    return false;
}

enum { SWIFT_MAX_PARAMETERS = 64, SWIFT_INCOMPATIBLE = -1 };

typedef struct {
    const char *labels[SWIFT_MAX_PARAMETERS];
    size_t label_lens[SWIFT_MAX_PARAMETERS];
    bool closures[SWIFT_MAX_PARAMETERS];
    bool variadics[SWIFT_MAX_PARAMETERS];
    unsigned count;
} swift_parameters_t;

/* Exact match for a later trailing closure's label. NULL and empty labels
 * never match, so a call with no captured label binds nothing by label. */
static bool swift_label_matches(const char *label, const char *want, size_t want_len) {
    return label && label[0] && strlen(label) == want_len && memcmp(label, want, want_len) == 0;
}

/* Whether trailing closure used may bind signature parameter i. The first
 * unlabelled closure skips a default or variadic parameter only if a required
 * parameter precedes the first parameter matching the next trailing label. */
static bool swift_trailing_binds(const swift_signature_t *meta, const CBMCall *call,
                                 const swift_parameters_t *params, unsigned i, unsigned total,
                                 unsigned used) {
    if (used >= total || !params->closures[i]) {
        return false;
    }
    if (used > 0) {
        const char *tl = call->trailing_closure_labels ? call->trailing_closure_labels[used] : NULL;
        return swift_label_matches(tl, params->labels[i], params->label_lens[i]);
    }
    if (!params->variadics[i] && (meta->defaults & (UINT64_C(1) << i)) == 0) {
        return true;
    }
    const char *next_label = total > SKIP_ONE && call->trailing_closure_labels
                                 ? call->trailing_closure_labels[SKIP_ONE]
                                 : NULL;
    for (unsigned j = i + SKIP_ONE; j < params->count; j++) {
        if (swift_label_matches(next_label, params->labels[j], params->label_lens[j])) {
            break;
        }
        if (!params->variadics[j] && (meta->defaults & (UINT64_C(1) << j)) == 0) {
            return false;
        }
    }
    return true;
}

static bool swift_parameter_add(swift_parameters_t *params, const char *entry, const char *end) {
    if (params->count >= SWIFT_MAX_PARAMETERS) {
        return false;
    }
    const char *colon = memchr(entry, ':', (size_t)(end - entry));
    if (!colon) {
        return false;
    }
    unsigned i = params->count;
    params->labels[i] = entry;
    params->label_lens[i] = (size_t)(colon - entry);
    params->variadics[i] = end > colon + SKIP_ONE && end[-SKIP_ONE] == '~';
    const char *type_end = params->variadics[i] ? end - SKIP_ONE : end;
    params->closures[i] = swift_type_is_closure(colon + SKIP_ONE, type_end);
    params->count++;
    return true;
}

/* Declaration requirements distinguish nodes, without proving applicability. */
static size_t swift_generic_prefix_len(const char *sig, size_t n) {
    unsigned depth = 0;
    for (size_t i = 0; i < n; i++) {
        if (sig[i] == '<') {
            depth++;
        } else if (sig[i] == '>' && (i == 0 || sig[i - SKIP_ONE] != '=')) {
            if (depth == 0) {
                return 0;
            }
            if (--depth == 0) {
                return i + SKIP_ONE;
            }
        }
    }
    return 0;
}

/* Split only at top-level commas; preserve the closure/variadic spelling rules. */
static bool swift_parameters_read(const swift_signature_t *meta, swift_parameters_t *params) {
    const char *sig = meta->selector;
    size_t n = cbm_callable_return_offset(sig);
    const size_t async_len = sizeof("async") - SKIP_ONE;
    if (n >= async_len && memcmp(sig + n - async_len, "async", async_len) == 0) {
        n -= async_len;
    }
    /* Declaration generic requirements distinguish nodes, but do not prove
     * applicability. Read only params when selecting compatible candidates. */
    if (n && sig[0] == '<') {
        size_t i = swift_generic_prefix_len(sig, n);
        if (i == 0 || i >= n) {
            return false;
        }
        sig += i;
        n -= i;
    }
    if (n < PAIR_LEN || sig[0] != '(' || sig[n - SKIP_ONE] != ')' || strchr(sig, '#')) {
        return false;
    }
    const char *entry = sig + SKIP_ONE;
    const char *end = sig + n - SKIP_ONE;
    swift_parameter_depth_t depth = {0};
    for (const char *p = entry; p <= end; p++) {
        bool boundary = p == end || (*p == ',' && depth.parens == 0 && depth.brackets == 0 &&
                                     depth.angles == 0);
        if (boundary) {
            if (p > entry && !swift_parameter_add(params, entry, p)) {
                return false;
            }
            entry = p + SKIP_ONE;
            continue;
        }
        char previous = p == entry ? '\0' : p[-SKIP_ONE];
        swift_parameter_depth_step(&depth, *p, previous);
    }
    return params->count == meta->count;
}

static bool swift_argument_label_matches(const swift_parameters_t *params, const CBMCall *call,
                                         unsigned i, int arg) {
    if (arg >= call->arg_count) {
        return false;
    }
    const char *given = call->args[arg].keyword;
    if (!given) {
        given = "_";
    }
    return strlen(given) == params->label_lens[i] &&
           memcmp(given, params->labels[i], params->label_lens[i]) == 0;
}

static int swift_variadic_advance(const CBMCall *call, int arg, bool label_matches) {
    if (!label_matches) {
        return arg;
    }
    arg++;
    while (arg < call->arg_count && !call->args[arg].keyword) {
        arg++;
    }
    return arg;
}

static uint16_t swift_trailing_advance(const swift_parameters_t *params,
                                       const swift_signature_t *meta, const CBMCall *call,
                                       unsigned i, unsigned total, uint16_t states) {
    uint16_t next = 0;
    for (unsigned used = 0; used < total; used++) {
        if ((states & (UINT16_C(1) << used)) &&
            swift_trailing_binds(meta, call, params, i, total, used)) {
            next |= (uint16_t)(UINT16_C(1) << (used + SKIP_ONE));
        }
    }
    return next;
}

static void swift_parameter_advance(const swift_parameters_t *params, const swift_signature_t *meta,
                                    const CBMCall *call, unsigned i, unsigned total, int arg,
                                    uint16_t states, uint16_t *next) {
    uint16_t trailing =
        arg == call->arg_count ? swift_trailing_advance(params, meta, call, i, total, states) : 0;
    if (params->variadics[i] || (meta->defaults & (UINT64_C(1) << i))) {
        /* After explicit arguments, preserve the first eligible trailing
         * binding instead of skipping it to a later one. */
        next[arg] |= states & (uint16_t)~(trailing >> SKIP_ONE);
    }
    if (swift_argument_label_matches(params, call, i, arg)) {
        int end = params->variadics[i] ? swift_variadic_advance(call, arg, true) : arg + SKIP_ONE;
        next[end] |= states;
        if (params->variadics[i] && end == call->arg_count) {
            next[end] |= swift_trailing_advance(params, meta, call, i, total, states);
        }
    }
    next[arg] |= trailing;
}

static bool swift_parameters_match(const swift_parameters_t *params, const swift_signature_t *meta,
                                   const CBMCall *call) {
    /* Preserve the legacy bool as one unlabelled closure for manual callers. */
    unsigned trailing_total = call->trailing_closure_count;
    if (trailing_total == 0 && call->has_trailing_closure) {
        trailing_total = SKIP_ONE;
    }
    /* Each argument cursor retains the reachable trailing-closure counts.
     * A matching label must not greedily consume an earlier default when
     * the same label is needed by a later required parameter. */
    uint16_t states[CBM_MAX_CALL_ARGS + SKIP_ONE] = {SKIP_ONE};
    for (unsigned i = 0; i < params->count; i++) {
        uint16_t next[CBM_MAX_CALL_ARGS + SKIP_ONE] = {0};
        for (int arg = 0; arg <= call->arg_count; arg++) {
            if (!states[arg]) {
                continue;
            }
            swift_parameter_advance(params, meta, call, i, trailing_total, arg, states[arg], next);
        }
        memcpy(states, next, sizeof(states));
    }
    return (states[call->arg_count] & (UINT16_C(1) << trailing_total)) != 0;
}

static bool swift_signature_matches(const swift_signature_t *meta, const CBMCall *call) {
    if (!meta || meta->count == UINT8_MAX || call->arg_count < 0 ||
        call->arg_count > CBM_MAX_CALL_ARGS || (call->arg_count > 0 && !call->args) ||
        call->args_truncated || call->trailing_closure_truncated ||
        call->trailing_closure_count > CBM_MAX_TRAILING_CLOSURES) {
        return false;
    }
    swift_parameters_t params;
    params.count = 0;
    if (!swift_parameters_read(meta, &params)) {
        return false;
    }
    return swift_parameters_match(&params, meta, call);
}

/* Keep receiver choice ahead of general import/name choice. Without a module,
 * this path still uses the deterministic distance tie-break, as before.
 * `match_test` holds the stored test verdict of each of `matches`, and
 * `scratch_test` is the matching scratch, so every filtered list the scorer
 * sees carries its own verdicts. */
static const char *swift_choose_receiver(const cbm_registry_t *r, const char **matches,
                                         const uint8_t *match_test, int matched, const char *name,
                                         const CBMCall *call, const char *module_qn,
                                         const char **import_vals, int import_count,
                                         const char **scratch, uint8_t *scratch_test) {
    if (!strchr(call->callee_name, '.')) {
        return NULL;
    }
    size_t callee_len = strlen(call->callee_name);
    const char **receiver_matches = scratch;
    uint8_t *receiver_test = scratch_test;
    int receiver_count = 0;
    for (int i = 0; i < matched; i++) {
        size_t base = cbm_qn_callable_base_len_named(matches[i], name);
        if (base >= callee_len &&
            memcmp(matches[i] + base - callee_len, call->callee_name, callee_len) == 0 &&
            (base == callee_len || matches[i][base - callee_len - SKIP_ONE] == '.')) {
            receiver_test[receiver_count] = match_test[i];
            receiver_matches[receiver_count++] = matches[i];
        }
    }
    if (receiver_count == 0) {
        return NULL;
    }
    const char **reachable = scratch + matched;
    uint8_t *reachable_test = scratch_test + matched;
    int reachable_count = 0;
    if (import_vals) {
        for (int i = 0; i < receiver_count; i++) {
            if (is_import_reachable(receiver_matches[i], import_vals, import_count,
                                    CBM_LANG_SWIFT)) {
                reachable_test[reachable_count] = receiver_test[i];
                reachable[reachable_count++] = receiver_matches[i];
            }
        }
    }
    const char **preferred = reachable_count > 0 ? reachable : receiver_matches;
    const uint8_t *preferred_test = reachable_count > 0 ? reachable_test : receiver_test;
    int preferred_count = reachable_count > 0 ? reachable_count : receiver_count;
    return best_by_import_distance(r, preferred, preferred_test, NULL, preferred_count, module_qn,
                                   false);
}

static const char *swift_choose_candidate(const cbm_registry_t *r, const char **matches,
                                          const uint8_t *match_test, int matched, const char *name,
                                          const CBMCall *call, const char *module_qn,
                                          const char **import_vals, int import_count,
                                          const char **scratch, uint8_t *scratch_test) {
    const char *chosen =
        swift_choose_receiver(r, matches, match_test, matched, name, call, module_qn, import_vals,
                              import_count, scratch, scratch_test);
    if (chosen) {
        return chosen;
    }
    const char **reachable = scratch;
    uint8_t *reachable_test = scratch_test;
    int reachable_count = 0;
    if (import_vals) {
        for (int i = 0; i < matched; i++) {
            if (is_import_reachable(matches[i], import_vals, import_count, CBM_LANG_SWIFT)) {
                reachable_test[reachable_count] = match_test[i];
                reachable[reachable_count++] = matches[i];
            }
        }
    }
    if (reachable_count > 0) {
        chosen = module_qn ? best_by_import_distance(r, reachable, reachable_test, NULL,
                                                     reachable_count, module_qn, false)
                           : reachable[0];
    }
    if (!chosen) {
        chosen = module_qn ? best_by_import_distance(r, matches, match_test, NULL, matched,
                                                     module_qn, false)
                           : matches[0];
    }
    return chosen;
}

static int swift_owner_bucket(const cbm_registry_t *r, const CBMCall *call, const char *type_qn,
                              const char *name, const char **out, int out_cap, int found) {
    char base[CBM_SZ_4K];
    int n = snprintf(base, sizeof(base), "%s.%s", type_qn, name);
    if (n < 0 || (size_t)n >= sizeof(base)) {
        return SWIFT_INCOMPATIBLE;
    }
    const qn_array_t *bucket = r->swift_overloads ? cbm_ht_get(r->swift_overloads, base) : NULL;
    if (!bucket) {
        return found;
    }
    for (int i = 0; i < bucket->count; i++) {
        swift_signature_t *meta = cbm_ht_get(r->swift_signatures, bucket->items[i]);
        if (meta && swift_signature_matches(meta, call)) {
            if (found == out_cap) {
                return SWIFT_INCOMPATIBLE;
            }
            out[found++] = bucket->items[i];
        }
    }
    return found;
}

static yyjson_doc *swift_type_properties(const cbm_gbuf_t *graph, const char *qn) {
    const cbm_gbuf_node_t *node = cbm_gbuf_find_by_qn(graph, qn);
    if (!node || !node->properties_json) {
        return NULL;
    }
    return yyjson_read(node->properties_json, strlen(node->properties_json), 0);
}

/* shortcut: files outside literal SwiftPM targets use their source directory,
 * add build-system module maps when other project formats are supported. */
static size_t swift_owner_module_length(const char *file) {
    const char *end = strrchr(file, '/');
    for (const char *part = file; *part;) {
        const char *slash = strchr(part, '/');
        if (!slash) {
            break;
        }
        size_t n = (size_t)(slash - part);
        if (n == strlen("Source") && memcmp(part, "Source", n) == 0) {
            end = slash;
            break;
        }
        if ((n == strlen("Sources") && memcmp(part, "Sources", n) == 0) ||
            (n == strlen("Tests") && memcmp(part, "Tests", n) == 0)) {
            const char *target = strchr(slash + SKIP_ONE, '/');
            if (target) {
                end = target;
            }
            break;
        }
        part = slash + SKIP_ONE;
    }
    return end ? (size_t)(end - file) : 0;
}

static const char *swift_owner_module(CBMArena *arena, const char *file) {
    return cbm_arena_strndup(arena, file, swift_owner_module_length(file));
}

static const char *swift_module_path_key(CBMArena *arena, const char *module, const char *path) {
    return cbm_arena_sprintf(arena, "%s\n%s", module, path);
}

static const cbm_pkg_entry_t *swift_owner_target(const swift_owners_t *index, const char *file) {
    char directory[CBM_SZ_4K];
    size_t len = strlen(file);
    if (len >= sizeof(directory)) {
        return NULL;
    }
    memcpy(directory, file, len + SKIP_ONE);
    for (;;) {
        char *slash = strrchr(directory, '/');
        if (slash) {
            *slash = '\0';
        } else {
            directory[0] = '\0';
        }
        const cbm_pkg_entry_t *target = cbm_ht_get(index->by_source_root, directory);
        if (target) {
            return target;
        }
        if (cbm_ht_has(index->by_manifest_root, directory)) {
            return &index->ambiguous_target;
        }
        if (!directory[0]) {
            return NULL;
        }
    }
}

static void swift_owner_assign_module(swift_owners_t *index, swift_owner_t *type,
                                      const char *file) {
    const cbm_pkg_entry_t *target = swift_owner_target(index, file);
    if (target && target->pkg_name) {
        type->module =
            cbm_arena_sprintf(&index->arena, "%s\n%s", target->manifest_rel, target->pkg_name);
        type->module_name = target->pkg_name;
        type->manifest = target->manifest_rel;
    } else if (target) {
        /* Overlapping target roots need sources/excludes before files can be assigned. */
        type->module = cbm_arena_strdup(&index->arena, file);
        type->module_name = "";
    } else {
        type->module = swift_owner_module(&index->arena, file);
        const char *leaf = type->module ? strrchr(type->module, '/') : NULL;
        type->module_name = leaf ? leaf + SKIP_ONE : type->module;
    }
}

static void swift_owner_index_add(swift_owners_t *index, swift_owner_t *type) {
    type->next = index->types;
    index->types = type;
    cbm_ht_set(index->by_qn, type->qn, type);
    if (type->declaration) {
        type->next_path = cbm_ht_get(index->by_path, type->path);
        cbm_ht_set(index->by_path, type->path, type);
        const char *key = swift_module_path_key(&index->arena, type->module, type->path);
        swift_owner_t *prior = key ? cbm_ht_get(index->by_module_path, key) : NULL;
        if (key && (!prior || strcmp(type->qn, prior->qn) < 0)) {
            cbm_ht_set(index->by_module_path, key, type);
        }
    }
}

static void swift_return_type_collect(const cbm_gbuf_node_t *node, swift_owners_t *index) {
    const char *key = cbm_ht_get_key(index->registry->swift_signatures, node->qualified_name);
    if (!key || !node->properties_json) {
        return;
    }
    yyjson_doc *doc = yyjson_read(node->properties_json, strlen(node->properties_json), 0);
    const char *type = yyjson_get_str(yyjson_obj_get(yyjson_doc_get_root(doc), "return_type"));
    const char *owned = type ? cbm_arena_strdup(&index->arena, type) : NULL;
    if (owned) {
        cbm_ht_set(index->return_types, key, (void *)owned);
    }
    yyjson_doc_free(doc);
}

static void swift_owner_collect(const cbm_gbuf_node_t *node, void *userdata) {
    swift_owners_t *index = userdata;
    if (!cbm_gbuf_node_name_lookup(node)) {
        return; /* owners are found by their spelled type path: never a typed-only node */
    }
    swift_return_type_collect(node, index);
    if (!node->file_path || !node->properties_json ||
        (!strstr(node->properties_json, "\"swift_type_path\"") &&
         !strstr(node->properties_json, "\"swift_extension\""))) {
        return;
    }
    yyjson_doc *doc = yyjson_read(node->properties_json, strlen(node->properties_json), 0);
    yyjson_val *props = yyjson_doc_get_root(doc);
    const char *declaration = yyjson_get_str(yyjson_obj_get(props, "swift_type_path"));
    const char *extension = yyjson_get_str(yyjson_obj_get(props, "swift_extension"));
    const char *path = declaration ? declaration : extension;
    swift_owner_t *type = path ? cbm_arena_alloc(&index->arena, sizeof(*type)) : NULL;
    if (!type) {
        yyjson_doc_free(doc);
        return;
    }
    memset(type, 0, sizeof(*type));
    type->qn = cbm_arena_strdup(&index->arena, node->qualified_name);
    type->path = cbm_arena_strdup(&index->arena, path);
    swift_owner_assign_module(index, type, node->file_path);
    const char *imports = yyjson_get_str(yyjson_obj_get(props, "swift_imports"));
    type->imports = cbm_arena_strdup(&index->arena, imports ? imports : "");
    type->declaration = declaration != NULL;
    if (type->qn && type->path && type->module && type->imports) {
        swift_owner_index_add(index, type);
    }
    yyjson_doc_free(doc);
}

static bool swift_owner_imports(const swift_owner_t *extension, const char *leaf) {
    size_t n = strlen(leaf);
    for (const char *p = extension->imports; p && *p;) {
        const char *end = strchr(p, '|');
        size_t len = end ? (size_t)(end - p) : strlen(p);
        if (n && len >= n && memcmp(p, leaf, n) == 0 && (len == n || p[n] == '.')) {
            return true;
        }
        p = end ? end + SKIP_ONE : NULL;
    }
    return false;
}

static swift_owner_t *swift_owner_imported_primary(const swift_owners_t *index,
                                                   const swift_owner_t *type) {
    swift_owner_t *imported = NULL;
    bool imported_local = false;
    bool ambiguous = false;
    for (swift_owner_t *decl = cbm_ht_get(index->by_path, type->path); decl;
         decl = decl->next_path) {
        if (swift_owner_imports(type, decl->module_name)) {
            bool same_package =
                type->manifest && decl->manifest && strcmp(type->manifest, decl->manifest) == 0;
            if (imported_local && !same_package) {
                continue;
            }
            if (same_package && !imported_local) {
                imported = NULL;
                imported_local = true;
                ambiguous = false;
            }
            if (imported && strcmp(imported->module, decl->module) != 0) {
                ambiguous = true;
                continue;
            }
            if (!imported || strcmp(decl->qn, imported->qn) < 0) {
                imported = decl;
            }
        }
    }
    return ambiguous ? NULL : imported;
}

static swift_owner_t *swift_owner_primary(const swift_owners_t *index, const swift_owner_t *type) {
    char key[CBM_SZ_4K];
    int length = snprintf(key, sizeof(key), "%s\n%s", type->module, type->path);
    swift_owner_t *local =
        length >= 0 && (size_t)length < sizeof(key) ? cbm_ht_get(index->by_module_path, key) : NULL;
    return local ? local : swift_owner_imported_primary(index, type);
}

static void swift_owner_group_members(swift_owners_t *index) {
    /* Unindexed external types still share extensions within their own target. */
    for (swift_owner_t *type = index->types; type; type = type->next) {
        if (type->primary) {
            continue;
        }
        const char *key = swift_module_path_key(&index->arena, type->module, type->path);
        swift_owner_t *prior = key ? cbm_ht_get(index->by_module_path, key) : NULL;
        if (key && (!prior || strcmp(type->qn, prior->qn) < 0)) {
            cbm_ht_set(index->by_module_path, key, type);
        }
    }
    for (swift_owner_t *type = index->types; type; type = type->next) {
        if (!type->primary) {
            const char *key = swift_module_path_key(&index->arena, type->module, type->path);
            type->primary = key ? cbm_ht_get(index->by_module_path, key) : NULL;
        }
        if (type->primary) {
            type->next_member = type->primary->members;
            type->primary->members = type;
        }
    }
}

void cbm_registry_build_swift_owners(cbm_registry_t *r, const cbm_gbuf_t *graph,
                                     const char *repo_path, char **excluded_dirs,
                                     int excluded_count) {
    if (!r || !graph) {
        return;
    }
    swift_owners_free(r->swift_owners);
    r->swift_owners = NULL;
    if (!r->swift_signatures) {
        return;
    }
    swift_owners_t *index = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*index));
    if (!index) {
        return;
    }
    cbm_arena_init(&index->arena);
    index->registry = r;
    cbm_pkg_entries_init(&index->targets);
    (void)cbm_pkgmap_scan_swift_targets(repo_path, &index->targets, excluded_dirs, excluded_count);
    index->by_source_root = cbm_ht_create(CBM_SZ_512);
    index->by_manifest_root = cbm_ht_create(CBM_SZ_512);
    index->by_target_name = cbm_ht_create(CBM_SZ_512);
    index->by_qn = cbm_ht_create(CBM_SZ_512);
    index->by_path = cbm_ht_create(CBM_SZ_512);
    index->by_module_path = cbm_ht_create(CBM_SZ_512);
    index->return_types = cbm_ht_create(CBM_SZ_512);
    if (!index->by_source_root || !index->by_manifest_root || !index->by_target_name ||
        !index->by_qn || !index->by_path || !index->by_module_path || !index->return_types) {
        swift_owners_free(index);
        return;
    }
    for (int i = 0; i < index->targets.count; i++) {
        cbm_pkg_entry_t *target = &index->targets.items[i];
        if (target->manifest_rel && !target->pkg_name && target->entry_rel) {
            cbm_ht_set(index->by_manifest_root, target->entry_rel, target);
        }
        if (target->manifest_rel && target->pkg_name && target->entry_rel) {
            const char *module =
                swift_module_path_key(&index->arena, target->manifest_rel, target->pkg_name);
            if (module) {
                cbm_ht_set(index->by_target_name, module, target);
            }
            cbm_pkg_entry_t *prior = cbm_ht_get(index->by_source_root, target->entry_rel);
            if (prior && (!prior->pkg_name || strcmp(prior->pkg_name, target->pkg_name) != 0 ||
                          strcmp(prior->manifest_rel, target->manifest_rel) != 0)) {
                cbm_ht_set(index->by_source_root, target->entry_rel, &index->ambiguous_target);
            } else {
                cbm_ht_set(index->by_source_root, target->entry_rel, target);
            }
        }
    }
    cbm_gbuf_foreach_node(graph, swift_owner_collect, index);
    for (swift_owner_t *type = index->types; type; type = type->next) {
        type->primary = swift_owner_primary(index, type);
    }
    swift_owner_group_members(index);
    r->swift_owners = index;
}

static bool swift_module_visible(const swift_owners_t *index, const cbm_pkg_entry_t *target,
                                 const CBMFileResult *file, const swift_owner_t *owner);

static const char *swift_caller_path(const CBMFileResult *file, const cbm_gbuf_t *graph,
                                     const char *module_qn) {
    const cbm_gbuf_node_t *module =
        graph && module_qn ? cbm_gbuf_find_by_qn(graph, module_qn) : NULL;
    if (module && module->file_path) {
        return module->file_path;
    }
    return file && file->defs.count ? file->defs.items[0].file_path : NULL;
}

static bool swift_extension_visible(const swift_owners_t *index, const CBMFileResult *file,
                                    const cbm_gbuf_t *graph, const char *module_qn,
                                    const swift_owner_t *provider) {
    if (provider->declaration || !file ||
        (provider->primary && provider->primary->declaration &&
         strcmp(provider->module, provider->primary->module) == 0)) {
        return true;
    }
    const char *path = swift_caller_path(file, graph, module_qn);
    const cbm_pkg_entry_t *target = path ? swift_owner_target(index, path) : NULL;
    if (path && (!target || !target->pkg_name)) {
        size_t length = target ? strlen(path) : swift_owner_module_length(path);
        if (length == strlen(provider->module) && memcmp(path, provider->module, length) == 0) {
            return true;
        }
    }
    return swift_module_visible(index, target, file, provider);
}

static int swift_owner_candidates(const cbm_registry_t *r, const cbm_gbuf_t *graph,
                                  const CBMFileResult *file, const char *module_qn,
                                  const CBMCall *call, const char *name, const char **out,
                                  int out_cap, const char **owner) {
    const swift_owner_t *type = r->swift_owners ? cbm_ht_get(r->swift_owners->by_qn, *owner) : NULL;
    if (!type || !type->primary) {
        return swift_owner_bucket(r, call, *owner, name, out, out_cap, 0);
    }
    if (type->primary->declaration) {
        *owner = type->primary->qn;
    }
    int found = 0;
    for (const swift_owner_t *member = type->primary->members; member && found >= 0;
         member = member->next_member) {
        if (swift_extension_visible(r->swift_owners, file, graph, module_qn, member)) {
            found = swift_owner_bucket(r, call, member->qn, name, out, out_cap, found);
        }
    }
    return found;
}

enum { SWIFT_MAX_ANCESTORS = 64 };

static bool swift_receiver_type_text(const char *type, char *out, size_t cap);

static const swift_owner_t *swift_lexical_type(const swift_owners_t *index,
                                               const swift_owner_t *scope, const char *nominal) {
    size_t prefix = strlen(scope->path);
    while (prefix) {
        char key[CBM_SZ_4K];
        int length = snprintf(key, sizeof(key), "%s\n%.*s.%s", scope->module, (int)prefix,
                              scope->path, nominal);
        const swift_owner_t *type = length >= 0 && (size_t)length < sizeof(key)
                                        ? cbm_ht_get(index->by_module_path, key)
                                        : NULL;
        if (type) {
            return type;
        }
        while (prefix && scope->path[prefix - SKIP_ONE] != '.') {
            prefix--;
        }
        if (prefix) {
            prefix--;
        }
    }
    return NULL;
}

/* A declared type name belongs to the declaration's file, not the caller's. */
static const char *swift_type_in_owner(const cbm_registry_t *r, const char *owner,
                                       const char *type) {
    char nominal[CBM_SZ_4K];
    if (!swift_receiver_type_text(type, nominal, sizeof(nominal))) {
        return NULL;
    }
    swift_owners_t *index = r->swift_owners;
    const swift_owner_t *context = index ? cbm_ht_get(index->by_qn, owner) : NULL;
    if (!context) {
        return cbm_registry_resolve(r, nominal, owner, NULL, NULL, 0).qualified_name;
    }
    swift_owner_t reference = *context;
    reference.path = nominal;
    const swift_owner_t *resolved = swift_lexical_type(index, context, nominal);
    if (!resolved && context->primary) {
        resolved = swift_lexical_type(index, context->primary, nominal);
    }
    if (!resolved) {
        resolved = swift_owner_primary(index, &reference);
    }
    if (resolved) {
        return resolved->qn;
    }
    char *dot = strchr(nominal, '.');
    if (!dot) {
        return NULL;
    }
    *dot = '\0';
    bool local = strcmp(nominal, context->module_name) == 0;
    if (!local && !swift_owner_imports(context, nominal)) {
        return NULL;
    }
    reference.path = dot + SKIP_ONE;
    reference.imports = local ? "" : nominal;
    resolved = local ? swift_owner_primary(index, &reference)
                     : swift_owner_imported_primary(index, &reference);
    return resolved ? resolved->qn : NULL;
}

static bool swift_type_seen(const char **types, int count, const char *qn) {
    for (int i = 0; i < count; i++) {
        if (strcmp(types[i], qn) == 0) {
            return true;
        }
    }
    return false;
}

static void swift_parent_types(const cbm_registry_t *r, const cbm_gbuf_t *graph, const char *owner,
                               const char **types, int *count) {
    yyjson_doc *doc = swift_type_properties(graph, owner);
    if (!doc) {
        return;
    }
    yyjson_val *bases = yyjson_obj_get(yyjson_doc_get_root(doc), "base_classes");
    size_t i;
    size_t max;
    yyjson_val *base;
    yyjson_arr_foreach(bases, i, max, base) {
        const char *name = yyjson_get_str(base);
        if (*count == SWIFT_MAX_ANCESTORS) {
            break;
        }
        if (!name) {
            continue;
        }
        const char *parent = swift_type_in_owner(r, owner, name);
        if (parent && !swift_type_seen(types, *count, parent)) {
            types[(*count)++] = parent;
        }
    }
    yyjson_doc_free(doc);
}

static int swift_typed_candidates(const cbm_registry_t *r, const cbm_gbuf_t *graph,
                                  const CBMFileResult *file, const char *module_qn,
                                  const CBMCall *call, const char *type_qn, const char *name,
                                  const char **out, int out_cap) {
    const char *types[SWIFT_MAX_ANCESTORS] = {type_qn};
    int count = SKIP_ONE;
    /* shortcut: visit at most 64 hierarchy types, expand for larger valid hierarchies. */
    for (int i = 0; i < count; i++) {
        const char *owner = types[i];
        int found =
            swift_owner_candidates(r, graph, file, module_qn, call, name, out, out_cap, &owner);
        if (found != 0) {
            return found;
        }
        if (!graph || strcmp(name, "init") == 0 || strcmp(name, "deinit") == 0) {
            break;
        }
        swift_parent_types(r, graph, owner, types, &count);
    }
    return SWIFT_INCOMPATIBLE;
}

enum { SWIFT_NO_TYPE_RECEIVER = -2 };

static const swift_owner_t *swift_target_type(const swift_owners_t *index,
                                              const cbm_pkg_entry_t *target, const char *type) {
    char key[CBM_SZ_4K];
    int n = snprintf(key, sizeof(key), "%s\n%s\n%s", target->manifest_rel, target->pkg_name, type);
    return n >= 0 && (size_t)n < sizeof(key) ? cbm_ht_get(index->by_module_path, key) : NULL;
}

static const swift_owner_t *swift_imported_type(const swift_owners_t *index,
                                                const cbm_pkg_entry_t *target,
                                                const CBMFileResult *file, const char *type,
                                                bool *ambiguous) {
    const swift_owner_t *selected = NULL;
    for (int i = 0; i < file->imports.count; i++) {
        const char *name = file->imports.items[i].module_path;
        if (!name) {
            continue;
        }
        size_t length = strcspn(name, ".");
        char key[CBM_SZ_4K];
        int n = snprintf(key, sizeof(key), "%s\n%.*s", target->manifest_rel, (int)length, name);
        const cbm_pkg_entry_t *imported =
            n >= 0 && (size_t)n < sizeof(key) ? cbm_ht_get(index->by_target_name, key) : NULL;
        if (!imported) {
            continue;
        }
        const char *nominal = strncmp(type, name, length) == 0 && type[length] == '.'
                                  ? type + length + SKIP_ONE
                                  : type;
        const swift_owner_t *candidate = swift_target_type(index, imported, nominal);
        if (candidate) {
            *ambiguous =
                *ambiguous || (selected && strcmp(selected->module, candidate->module) != 0);
            selected = candidate;
        }
    }
    return selected;
}

static bool swift_module_visible(const swift_owners_t *index, const cbm_pkg_entry_t *target,
                                 const CBMFileResult *file, const swift_owner_t *owner) {
    if (target && target->pkg_name && owner->manifest &&
        strcmp(owner->manifest, target->manifest_rel) == 0 &&
        strcmp(owner->module_name, target->pkg_name) == 0) {
        return true;
    }
    bool visible = false;
    size_t length = strlen(owner->module_name);
    for (int i = 0; i < file->imports.count; i++) {
        const char *name = file->imports.items[i].module_path;
        visible = visible || (name && length && strncmp(name, owner->module_name, length) == 0 &&
                              (name[length] == '\0' || name[length] == '.'));
    }
    if (!target || !target->pkg_name) {
        return visible;
    }
    char key[CBM_SZ_4K];
    int n = snprintf(key, sizeof(key), "%s\n%s", target->manifest_rel, owner->module_name);
    bool local_module = n >= 0 && (size_t)n < sizeof(key) && cbm_ht_has(index->by_target_name, key);
    if (!visible || (local_module &&
                     (!owner->manifest || strcmp(owner->manifest, target->manifest_rel) != 0))) {
        return false;
    }
    return true;
}

static bool swift_receiver_visible(const swift_owners_t *index, const cbm_pkg_entry_t *target,
                                   const CBMFileResult *file, const swift_owner_t *owner) {
    owner = owner->primary && owner->primary->declaration ? owner->primary : owner;
    return swift_module_visible(index, target, file, owner);
}

/* The global import map has one value per name. SwiftPM packages can each
 * declare Core, so retain the caller's package before choosing its receiver. */
static const char *swift_receiver_qn(const cbm_registry_t *r, const CBMFileResult *file,
                                     const cbm_gbuf_t *graph, const char *type,
                                     const char *module_qn, const char **import_vals,
                                     int import_count) {
    const swift_owners_t *index = r->swift_owners;
    const char *path = swift_caller_path(file, graph, module_qn);
    const cbm_pkg_entry_t *target =
        index && path ? swift_owner_target(r->swift_owners, path) : NULL;
    if (target && target->pkg_name && file) {
        const swift_owner_t *selected = swift_target_type(index, target, type);
        if (selected) {
            return selected->qn;
        }
        bool ambiguous = false;
        selected = swift_imported_type(index, target, file, type, &ambiguous);
        if (ambiguous || selected) {
            return ambiguous ? NULL : selected->qn;
        }
    }
    cbm_resolution_t fallback =
        cbm_registry_resolve(r, type, module_qn, NULL, import_vals, import_count);
    const swift_owner_t *owner =
        index && fallback.qualified_name ? cbm_ht_get(index->by_qn, fallback.qualified_name) : NULL;
    if (owner && target && target->pkg_name && file &&
        !swift_receiver_visible(index, target, file, owner)) {
        return NULL;
    }
    return fallback.qualified_name;
}

static int swift_named_candidates(const cbm_registry_t *r, const cbm_gbuf_t *graph,
                                  const CBMFileResult *file, const CBMCall *call,
                                  const char *module_qn, const char **import_vals, int import_count,
                                  const char **out, int out_cap) {
    const char *dot = strrchr(call->callee_name, '.');
    if (dot && isupper((unsigned char)call->callee_name[0]) &&
        (size_t)(dot - call->callee_name) < CBM_SZ_512) {
        char type[CBM_SZ_512];
        memcpy(type, call->callee_name, (size_t)(dot - call->callee_name));
        type[dot - call->callee_name] = '\0';
        const char *receiver =
            swift_receiver_qn(r, file, graph, type, module_qn, import_vals, import_count);
        if (receiver) {
            return swift_typed_candidates(r, graph, file, module_qn, call, receiver,
                                          simple_name(call->callee_name), out, out_cap);
        }
        return SWIFT_INCOMPATIBLE;
    }
    return SWIFT_NO_TYPE_RECEIVER;
}

int cbm_registry_swift_candidates(const cbm_registry_t *r, const CBMCall *call,
                                  const char *module_qn, const char **import_vals, int import_count,
                                  const char **out, int out_cap) {
    if (!r || !r->swift_signatures || !call || !call->callee_name || !out || out_cap < SKIP_ONE) {
        return 0;
    }
    const char *name = simple_name(call->callee_name);
    int typed = swift_named_candidates(r, NULL, NULL, call, module_qn, import_vals, import_count,
                                       out, out_cap);
    if (typed != SWIFT_NO_TYPE_RECEIVER) {
        return typed;
    }
    qn_array_t *bucket = cbm_ht_get(r->by_name, name);
    if (!bucket) {
        return 0;
    }
    /* Three QN lists (the matches and the choosers' two scratch lists), each
     * with a parallel byte per entry for its stored test verdict, in one block. */
    enum { SWIFT_MATCH_BUFFERS = 3 };
    const size_t slot = sizeof(const char *) + sizeof(uint8_t);
    if ((size_t)bucket->count > SIZE_MAX / slot / SWIFT_MATCH_BUFFERS) {
        return SWIFT_INCOMPATIBLE;
    }
    size_t slots = (size_t)bucket->count * SWIFT_MATCH_BUFFERS;
    const char **matches = cbm_alloc(CBM_MEM_CLASS_OTHER, slots * slot);
    if (!matches) {
        return SWIFT_INCOMPATIBLE;
    }
    uint8_t *match_test = (uint8_t *)(matches + slots);
    const uint8_t *bucket_test = qn_test_flags(bucket);
    int matched = 0;
    bool has_swift = false;
    for (int i = 0; i < bucket->count; i++) {
        const char *qn = bucket->items[i];
        swift_signature_t *meta = cbm_ht_get(r->swift_signatures, qn);
        has_swift = has_swift || meta != NULL;
        if (meta && receiver_chain_admits(r, call->callee_name, qn, CBM_LANG_SWIFT, false, false) &&
            swift_signature_matches(meta, call)) {
            match_test[matched] = bucket_test[i];
            matches[matched++] = qn;
        }
    }
    if (matched == 0) {
        cbm_free(CBM_MEM_CLASS_OTHER, matches);
        return has_swift ? SWIFT_INCOMPATIBLE : 0;
    }
    const char *chosen =
        swift_choose_candidate(r, matches, match_test, matched, name, call, module_qn, import_vals,
                               import_count, matches + bucket->count, match_test + bucket->count);
    if (!chosen) {
        cbm_free(CBM_MEM_CLASS_OTHER, matches);
        return 0;
    }
    size_t chosen_base = cbm_qn_callable_base_len_named(chosen, name);
    int found = 0;
    for (int i = 0; i < matched; i++) {
        size_t base = cbm_qn_callable_base_len_named(matches[i], name);
        if (base == chosen_base && memcmp(matches[i], chosen, base) == 0) {
            if (found == out_cap) {
                cbm_free(CBM_MEM_CLASS_OTHER, matches);
                return SWIFT_INCOMPATIBLE;
            }
            out[found++] = matches[i];
        }
    }
    cbm_free(CBM_MEM_CLASS_OTHER, matches);
    return found;
}

enum { SWIFT_SCOPE_MODULE = 1, SWIFT_SCOPE_CLASS = 2, SWIFT_SCOPE_LOCAL = 3 };
enum { SWIFT_INITIALIZER_BINDINGS = 8 };

typedef struct {
    const CBMTypeAssign *assignment;
    const char *type;
    bool ready;
} swift_inferred_binding_t;

typedef struct {
    swift_inferred_binding_t items[SWIFT_INITIALIZER_BINDINGS];
    unsigned count;
    const CBMTypeAssign *missing;
} swift_binding_work_t;

typedef struct {
    const cbm_registry_t *registry;
    const CBMFileResult *file;
    const cbm_gbuf_t *graph;
    const char *module_qn;
    const char **imports;
    int import_count;
    /* Inferring an initializer's type: a label match is a guess, never a type. */
    bool strict;
} swift_inference_t;

static const char *swift_initializer_type(const swift_inference_t *context,
                                          swift_binding_work_t *work,
                                          const CBMTypeAssign *assignment);
static int swift_candidates_for_file(const swift_inference_t *context, swift_binding_work_t *work,
                                     const CBMCall *call, const char **out, int out_cap);

static int swift_binding_rank(const char *binding, const char *scope, const char *class_qn,
                              const char *module_qn, bool field) {
    if (!field && scope && strcmp(binding, scope) == 0) {
        return SWIFT_SCOPE_LOCAL;
    }
    if (class_qn && strcmp(binding, class_qn) == 0) {
        return SWIFT_SCOPE_CLASS;
    }
    if (!field && module_qn && strcmp(binding, module_qn) == 0) {
        return SWIFT_SCOPE_MODULE;
    }
    return 0;
}

/* A block-local binding names the variable only where it is in scope: after
 * its declaration and inside its block. `var request = try request.make()`
 * reads the parameter on its right-hand side and the new variable after it. */
static int swift_assignment_rank(const CBMTypeAssign *assignment, const char *name,
                                 const CBMCall *call, const char *class_qn, const char *module_qn,
                                 bool field) {
    if (!assignment->var_name || !assignment->enclosing_func_qn ||
        strcmp(assignment->var_name, name) != 0) {
        return 0;
    }
    int rank = swift_binding_rank(assignment->enclosing_func_qn, call->enclosing_func_qn, class_qn,
                                  module_qn, field);
    if (rank == SWIFT_SCOPE_LOCAL && assignment->scope_end_byte &&
        (call->site_start_byte < assignment->decl_end_byte ||
         call->site_start_byte >= assignment->scope_end_byte)) {
        return 0;
    }
    return rank;
}

static int swift_cached_binding(const swift_binding_work_t *work, const CBMTypeAssign *assignment) {
    for (unsigned i = 0; i < work->count; i++) {
        if (work->items[i].assignment == assignment) {
            return (int)i;
        }
    }
    return CBM_NOT_FOUND;
}

static const char *swift_binding_cached_type(swift_binding_work_t *work,
                                             const CBMTypeAssign *assignment) {
    int cached = swift_cached_binding(work, assignment);
    if (cached >= 0 && work->items[cached].ready) {
        return work->items[cached].type;
    }
    if (!work->missing) {
        work->missing = assignment;
    }
    return "";
}

/* Where a receiver's type came from: no binding, a declaration (an annotation
 * or a parameter), a constructor call, or only an initializer whose type was
 * inferred from the call it makes. */
typedef enum {
    SWIFT_ORIGIN_NONE,
    SWIFT_ORIGIN_DECLARED,
    SWIFT_ORIGIN_CONSTRUCTED,
    SWIFT_ORIGIN_INFERRED
} swift_origin_t;

/* Of the block-local bindings in scope at the call, the innermost block's: a
 * local shadows a same-name local of an enclosing block, and a parameter,
 * whose block is its whole function. Zero when no binding records a block. */
static uint32_t swift_innermost_block(const CBMFileResult *file, const char *name,
                                      const CBMCall *call) {
    uint32_t block = 0;
    for (int i = 0; i < file->type_assigns.count; i++) {
        const CBMTypeAssign *a = &file->type_assigns.items[i];
        if (a->scope_end_byte && (!block || a->scope_end_byte < block) &&
            swift_assignment_rank(a, name, call, NULL, NULL, false) == SWIFT_SCOPE_LOCAL) {
            block = a->scope_end_byte;
        }
    }
    return block;
}

/* Conflicting bindings of one block ("") select no same-name method on either
 * type. A binding whose initializer type could not be inferred leaves the
 * receiver unknown (NULL), so the call keeps the label match (#2061). */
static const char *swift_binding_type(const swift_inference_t *context, swift_binding_work_t *work,
                                      const char *name, const CBMCall *call, const char *class_qn,
                                      const char *module_qn, bool field, swift_origin_t *origin) {
    const CBMFileResult *file = context->file;
    int best = 0;
    for (int i = 0; i < file->type_assigns.count; i++) {
        const CBMTypeAssign *a = &file->type_assigns.items[i];
        int rank = swift_assignment_rank(a, name, call, class_qn, module_qn, field);
        if (rank > best) {
            best = rank;
        }
    }
    *origin = best ? SWIFT_ORIGIN_INFERRED : SWIFT_ORIGIN_NONE;
    if (!best) {
        return NULL;
    }
    uint32_t block = best == SWIFT_SCOPE_LOCAL ? swift_innermost_block(file, name, call) : 0;
    const char *type = NULL;
    bool unknown = false;
    for (int i = 0; i < file->type_assigns.count; i++) {
        const CBMTypeAssign *a = &file->type_assigns.items[i];
        if (swift_assignment_rank(a, name, call, class_qn, module_qn, field) != best ||
            (block && a->scope_end_byte && a->scope_end_byte != block)) {
            continue;
        }
        const char *candidate = a->type_name;
        if (candidate) {
            /* A declaration among the bindings decides; else a constructor. */
            if (!a->constructed) {
                *origin = SWIFT_ORIGIN_DECLARED;
            } else if (*origin != SWIFT_ORIGIN_DECLARED) {
                *origin = SWIFT_ORIGIN_CONSTRUCTED;
            }
        } else {
            candidate = swift_binding_cached_type(work, a);
            if (!candidate[0]) {
                unknown = true;
                continue;
            }
        }
        if (type && strcmp(type, candidate) != 0) {
            return "";
        }
        type = candidate;
    }
    return unknown ? NULL : type;
}

static void swift_enclosing_class(const CBMCall *call, char *class_qn) {
    class_qn[0] = '\0';
    if (!call->enclosing_func_qn || strlen(call->enclosing_func_qn) >= CBM_SZ_4K) {
        return;
    }
    size_t n = cbm_qn_callable_base_len(call->enclosing_func_qn);
    memcpy(class_qn, call->enclosing_func_qn, n);
    class_qn[n] = '\0';
    char *dot = strrchr(class_qn, '.');
    if (dot) {
        *dot = '\0';
    }
}

static const char *swift_file_receiver(const swift_inference_t *context, swift_binding_work_t *work,
                                       const CBMCall *call, const char *module_qn, char *expression,
                                       char *class_qn, char **member, swift_origin_t *origin) {
    swift_enclosing_class(call, class_qn);
    *origin = SWIFT_ORIGIN_DECLARED;
    char *dot = strchr(expression, '.');
    *dot = '\0';
    *member = dot + SKIP_ONE;
    if (strcmp(expression, "self") == 0) {
        dot = strchr(*member, '.');
        if (!dot) {
            return class_qn;
        }
        *dot = '\0';
        const char *type =
            swift_binding_type(context, work, *member, call, class_qn, module_qn, true, origin);
        *member = dot + SKIP_ONE;
        return type;
    }
    const char *type =
        swift_binding_type(context, work, expression, call, class_qn, module_qn, false, origin);
    if (*origin == SWIFT_ORIGIN_NONE && isupper((unsigned char)expression[0])) {
        *origin = SWIFT_ORIGIN_DECLARED;
        return expression;
    }
    return type;
}

/* Dots inside arguments do not separate receiver segments. */
static char *swift_after_arguments(char *args) {
    unsigned depth = SKIP_ONE;
    char quote = '\0';
    for (char *p = args + SKIP_ONE; *p; p++) {
        if (*p == '\\' && p[SKIP_ONE]) {
            p++;
        } else if (quote) {
            if (*p == quote) {
                quote = '\0';
            }
        } else if (*p == '"') {
            quote = *p;
        } else if (*p == '(') {
            depth++;
        } else if (*p == ')' && --depth == 0) {
            p++;
            while (isspace((unsigned char)*p)) {
                p++;
            }
            return p;
        }
    }
    return NULL;
}

static const CBMCall *swift_inner_call(const CBMFileResult *file, const CBMCall *call,
                                       size_t prefix) {
    for (int i = 0; i < file->calls.count; i++) {
        const CBMCall *candidate = &file->calls.items[i];
        if (candidate->callee_name && strlen(candidate->callee_name) == prefix &&
            strncmp(candidate->callee_name, call->callee_name, prefix) == 0 &&
            candidate->site_start_byte >= call->site_start_byte &&
            candidate->site_end_byte <= call->site_end_byte) {
            return candidate;
        }
    }
    return NULL;
}

static const char *swift_chain_return_spelling(const cbm_registry_t *r, const char *qn) {
    const swift_signature_t *sig = cbm_ht_get(r->swift_signatures, qn);
    const char *signature = sig ? sig->selector : qn;
    size_t offset = cbm_callable_return_offset(signature);
    if (!signature[offset]) {
        signature = qn;
        offset = cbm_callable_return_offset(signature);
    }
    return offset && signature[offset] ? signature + offset + PAIR_LEN : NULL;
}

static const char *swift_chain_return_qn(const cbm_registry_t *r, const char *qn,
                                         const char *receiver, const char *member,
                                         const char *returned) {
    if (strcmp(returned, "Self") == 0) {
        return receiver;
    }
    char owner[CBM_SZ_4K];
    size_t base = cbm_qn_callable_base_len_named(qn, member);
    size_t name_length = strlen(member);
    if (base <= name_length || base - name_length - SKIP_ONE >= sizeof(owner)) {
        return NULL;
    }
    size_t length = base - name_length - SKIP_ONE;
    memcpy(owner, qn, length);
    owner[length] = '\0';
    const char *raw = r->swift_owners ? cbm_ht_get(r->swift_owners->return_types, qn) : NULL;
    return swift_type_in_owner(r, owner, raw ? raw : returned);
}

static const char *swift_function_return_type(const swift_inference_t *context, const char *qn,
                                              const char *returned) {
    const cbm_registry_t *r = context->registry;
    swift_owners_t *index = r->swift_owners;
    const cbm_gbuf_node_t *declaration = cbm_gbuf_find_by_qn(context->graph, qn);
    if (!index || !declaration || !declaration->file_path) {
        return NULL;
    }
    const char *raw = cbm_ht_get(index->return_types, qn);
    char nominal[CBM_SZ_4K];
    if (!swift_receiver_type_text(raw ? raw : returned, nominal, sizeof(nominal))) {
        return NULL;
    }
    const cbm_pkg_entry_t *target = swift_owner_target(index, declaration->file_path);
    const swift_owner_t *type = NULL;
    if (target && target->pkg_name) {
        type = swift_target_type(index, target, nominal);
    } else if (!target) {
        char key[CBM_SZ_4K];
        size_t length = swift_owner_module_length(declaration->file_path);
        int n =
            snprintf(key, sizeof(key), "%.*s\n%s", (int)length, declaration->file_path, nominal);
        type = n >= 0 && (size_t)n < sizeof(key) ? cbm_ht_get(index->by_module_path, key) : NULL;
    }
    if (type) {
        return type->qn;
    }
    const char *caller = swift_caller_path(context->file, context->graph, context->module_qn);
    if (caller && strcmp(caller, declaration->file_path) == 0) {
        const char *resolved =
            swift_receiver_qn(r, context->file, context->graph, nominal, context->module_qn,
                              context->imports, context->import_count);
        const swift_owner_t *owner = resolved ? cbm_ht_get(index->by_qn, resolved) : NULL;
        return owner && swift_receiver_visible(index, target, context->file, owner) ? resolved
                                                                                    : NULL;
    }
    return NULL; /* No declaring-file imports are available for a remote free function. */
}

/* `func run<Result>() -> Result`: the callee's own generic parameter names no
 * type, so the value it returns stays unknown (#2061). The QN keeps the
 * declaration's generic clause unless the signature was capped. */
static bool swift_returns_generic_parameter(const char *qn, const char *member,
                                            const char *returned) {
    char nominal[CBM_SZ_4K];
    if (!member || !swift_receiver_type_text(returned, nominal, sizeof(nominal))) {
        return false;
    }
    const char *clause = qn + cbm_qn_callable_base_len_named(qn, member);
    size_t length = clause[0] == '<' ? swift_generic_prefix_len(clause, strlen(clause)) : 0;
    size_t name_length = strlen(nominal);
    unsigned depth = 0;
    for (size_t i = SKIP_ONE; i + SKIP_ONE < length && clause[i] != ';'; i++) {
        bool entry = depth == 0 && (i == SKIP_ONE || clause[i - SKIP_ONE] == ',');
        if (entry && strncmp(clause + i, nominal, name_length) == 0 && clause[i + name_length] &&
            strchr(":,;>", clause[i + name_length])) {
            return true;
        }
        if (clause[i] == '<') {
            depth++;
        } else if (clause[i] == '>' && clause[i - SKIP_ONE] != '=' && depth) {
            depth--;
        }
    }
    return false;
}

static const char *swift_candidates_return_type(const swift_inference_t *context, int count,
                                                const char **out, const char *receiver,
                                                const char *member) {
    const cbm_registry_t *r = context->registry;
    const char *type = NULL;
    const char *spelling = NULL;
    for (int i = 0; i < count; i++) {
        const char *returned = swift_chain_return_spelling(r, out[i]);
        if (!returned || (spelling && strcmp(spelling, returned) != 0) ||
            swift_returns_generic_parameter(out[i], member, returned)) {
            return NULL;
        }
        const char *label = cbm_ht_get(r->exact, out[i]);
        const char *resolved = label && strcmp(label, "Function") == 0
                                   ? swift_function_return_type(context, out[i], returned)
                                   : swift_chain_return_qn(r, out[i], receiver, member, returned);
        if (!resolved || (type && strcmp(type, resolved) != 0)) {
            return NULL;
        }
        spelling = returned;
        type = resolved;
    }
    return type;
}

static const char *swift_chain_return(const swift_inference_t *context, const CBMCall *inner,
                                      const char *receiver, const char *member, const char **out,
                                      int out_cap) {
    if (!inner) {
        return NULL;
    }
    int count = swift_typed_candidates(context->registry, context->graph, context->file,
                                       context->module_qn, inner, receiver, member, out, out_cap);
    return swift_candidates_return_type(context, count, out, receiver, member);
}

static const CBMCall *swift_initializer_call(const CBMFileResult *file,
                                             const CBMTypeAssign *assignment) {
    const CBMCall *selected = NULL;
    uint32_t widest = 0;
    if (assignment->value_end_byte <= assignment->value_start_byte) {
        return NULL;
    }
    for (int i = 0; i < file->calls.count; i++) {
        const CBMCall *call = &file->calls.items[i];
        if (!call->callee_name || call->site_start_byte < assignment->value_start_byte ||
            call->site_end_byte != assignment->value_end_byte ||
            call->site_end_byte <= call->site_start_byte) {
            continue;
        }
        uint32_t width = call->site_end_byte - call->site_start_byte;
        if (width > widest) {
            selected = call;
            widest = width;
        } else if (width == widest && selected &&
                   (call->site_start_byte != selected->site_start_byte ||
                    strcmp(call->callee_name, selected->callee_name) != 0)) {
            return NULL;
        }
    }
    return selected;
}

static bool swift_initializer_function_visible(const swift_inference_t *context, const char *qn) {
    const swift_owners_t *index = context->registry->swift_owners;
    const cbm_gbuf_node_t *node = cbm_gbuf_find_by_qn(context->graph, qn);
    if (!index || !node || !node->file_path) {
        return false;
    }
    const cbm_pkg_entry_t *target = swift_owner_target(index, node->file_path);
    char module[CBM_SZ_4K];
    swift_owner_t provider = {.module = module};
    if (target && target->pkg_name) {
        int n = snprintf(module, sizeof(module), "%s\n%s", target->manifest_rel, target->pkg_name);
        if (n < 0 || (size_t)n >= sizeof(module)) {
            return false;
        }
        provider.module_name = target->pkg_name;
        provider.manifest = target->manifest_rel;
    } else {
        size_t length =
            target ? strlen(node->file_path) : swift_owner_module_length(node->file_path);
        if (length >= sizeof(module)) {
            return false;
        }
        memcpy(module, node->file_path, length);
        module[length] = '\0';
        const char *leaf = strrchr(module, '/');
        provider.module_name = leaf ? leaf + SKIP_ONE : module;
    }
    return swift_extension_visible(index, context->file, context->graph, context->module_qn,
                                   &provider);
}

static int swift_initializer_member_candidates(const swift_inference_t *context,
                                               swift_binding_work_t *work, const CBMCall *call,
                                               const char **out) {
    char expression[CBM_SZ_4K];
    char owner[CBM_SZ_4K];
    if (strlen(call->callee_name) >= sizeof(expression)) {
        return SWIFT_INCOMPATIBLE;
    }
    (void)snprintf(expression, sizeof(expression), "%s", call->callee_name);
    char *member = NULL;
    swift_origin_t origin;
    const char *type = swift_file_receiver(context, work, call, context->module_qn, expression,
                                           owner, &member, &origin);
    if (!type || !type[0]) {
        return SWIFT_INCOMPATIBLE; /* Unknown roots cannot establish an initializer's type. */
    }
    swift_inference_t strict = *context;
    strict.strict = true;
    return swift_candidates_for_file(&strict, work, call, out, REG_MAX_CANDIDATES);
}

static int swift_initializer_candidates(const swift_inference_t *context,
                                        swift_binding_work_t *work, const CBMTypeAssign *assignment,
                                        const CBMCall *call, const char **out, char *owner) {
    owner[0] = '\0';
    if (strchr(call->callee_name, '.')) {
        return swift_initializer_member_candidates(context, work, call, out);
    }
    swift_enclosing_class(call, owner);
    const swift_owners_t *index = context->registry->swift_owners;
    if (index && cbm_ht_has(index->by_qn, assignment->enclosing_func_qn)) {
        (void)snprintf(owner, CBM_SZ_4K, "%s", assignment->enclosing_func_qn);
    }
    if (index && cbm_ht_has(index->by_qn, owner)) {
        int count = swift_typed_candidates(context->registry, context->graph, context->file,
                                           context->module_qn, call, owner, call->callee_name, out,
                                           REG_MAX_CANDIDATES);
        if (count > 0) {
            return count;
        }
    }
    owner[0] = '\0';
    int count =
        cbm_registry_swift_candidates(context->registry, call, context->module_qn, context->imports,
                                      context->import_count, out, REG_MAX_CANDIDATES);
    for (int i = 0; i < count; i++) {
        const char *label = cbm_ht_get(context->registry->exact, out[i]);
        if (!label || strcmp(label, "Function") != 0 ||
            !swift_initializer_function_visible(context, out[i])) {
            return SWIFT_INCOMPATIBLE;
        }
    }
    return count;
}

static const char *swift_initializer_type(const swift_inference_t *context,
                                          swift_binding_work_t *work,
                                          const CBMTypeAssign *assignment) {
    const CBMCall *call = swift_initializer_call(context->file, assignment);
    if (!call) {
        return NULL;
    }
    const char *out[REG_MAX_CANDIDATES];
    char owner[CBM_SZ_4K];
    int count = swift_initializer_candidates(context, work, assignment, call, out, owner);
    return swift_candidates_return_type(context, count, out, owner[0] ? owner : NULL,
                                        simple_name(call->callee_name));
}

/* Evaluate only demanded initializer dependencies. Pending entries identify
 * cycles; capacity exhaustion leaves the dependent binding unknown.
 * shortcut: at most 8 demanded bindings per call, expand for longer real initializer chains. */
static void swift_resolve_initializer_bindings(const swift_inference_t *context,
                                               swift_binding_work_t *work,
                                               const CBMTypeAssign *assignment) {
    if (work->count >= SWIFT_INITIALIZER_BINDINGS) {
        return;
    }
    unsigned stack[SWIFT_INITIALIZER_BINDINGS];
    unsigned depth = SKIP_ONE;
    stack[0] = work->count++;
    work->items[stack[0]].assignment = assignment;
    while (depth) {
        swift_inferred_binding_t *entry = &work->items[stack[depth - SKIP_ONE]];
        work->missing = NULL;
        const char *type = swift_initializer_type(context, work, entry->assignment);
        if (work->missing) {
            int dependency = swift_cached_binding(work, work->missing);
            if (dependency < 0 && work->count < SWIFT_INITIALIZER_BINDINGS) {
                unsigned next = work->count++;
                work->items[next].assignment = work->missing;
                stack[depth++] = next;
                continue;
            }
            type = NULL;
        }
        entry->type = type ? type : "";
        entry->ready = true;
        depth--;
    }
}

static bool swift_receiver_type_text(const char *type, char *out, size_t cap) {
    size_t n = strcspn(type, "<?! (");
    size_t metatype_len = sizeof(".Type") - SKIP_ONE;
    if (n > metatype_len && memcmp(type + n - metatype_len, ".Type", metatype_len) == 0) {
        n -= metatype_len;
    }
    if (n == 0 || n >= cap) {
        return false;
    }
    memcpy(out, type, n);
    out[n] = '\0';
    return true;
}

static bool swift_call_uses_named_receiver(const CBMFileResult *file, const CBMCall *call) {
    return !file || !strchr(call->callee_name, '.') ||
           (isupper((unsigned char)call->callee_name[0]) && !strchr(call->callee_name, '('));
}

/* Walk the receiver chain from its root type: each `name(...)` segment
 * continues on the return type its compatible candidates agree on. */
static int swift_receiver_candidates(const swift_inference_t *context, const CBMCall *call,
                                     char *expression, const char *type, char *member,
                                     const char **out, int out_cap) {
    const cbm_registry_t *r = context->registry;
    bool from_chain = r->swift_owners && cbm_ht_has(r->swift_owners->by_qn, type);
    while (type && type[0]) {
        char type_text[CBM_SZ_4K];
        if (!from_chain && !swift_receiver_type_text(type, type_text, sizeof(type_text))) {
            return SWIFT_INCOMPATIBLE;
        }
        const char *receiver =
            from_chain
                ? cbm_ht_get_key(r->exact, type)
                : swift_receiver_qn(r, context->file, context->graph, type_text, context->module_qn,
                                    context->imports, context->import_count);
        if (!receiver) {
            return SWIFT_INCOMPATIBLE; /* known non-project receiver */
        }
        char *args = strchr(member, '(');
        if (!args) {
            return swift_typed_candidates(r, context->graph, context->file, context->module_qn,
                                          call, receiver, member, out, out_cap);
        }
        char *after = swift_after_arguments(args);
        if (!after || *after != '.') {
            return SWIFT_INCOMPATIBLE;
        }
        *args = '\0';
        const CBMCall *inner = swift_inner_call(context->file, call, (size_t)(args - expression));
        type = swift_chain_return(context, inner, receiver, member, out, out_cap);
        from_chain = true;
        member = after + SKIP_ONE;
    }
    return SWIFT_INCOMPATIBLE;
}

/* A type that only an initializer gives (a constructor call, or a call whose
 * return type was inferred) narrows the label match: when it has no member
 * with this name and these labels, the call keeps the label match, as before
 * initializer types were read (#2061). That holds for every constructor type,
 * including one the project does not declare (DispatchSemaphore(), Data()). */
static bool swift_keeps_label_match(const swift_inference_t *context, swift_origin_t origin) {
    if (context->strict) {
        return false; /* Inferring an initializer's type: a label match is a guess. */
    }
    return origin == SWIFT_ORIGIN_CONSTRUCTED || origin == SWIFT_ORIGIN_INFERRED;
}

static int swift_candidates_for_file(const swift_inference_t *context, swift_binding_work_t *work,
                                     const CBMCall *call, const char **out, int out_cap) {
    const cbm_registry_t *r = context->registry;
    const CBMFileResult *file = context->file;
    const char *module_qn = context->module_qn;
    const char **import_vals = context->imports;
    int import_count = context->import_count;
    if (!r || !call || !call->callee_name || !out || out_cap < SKIP_ONE) {
        return 0;
    }
    if (swift_call_uses_named_receiver(file, call)) {
        const cbm_gbuf_t *graph = context->graph;
        int named = swift_named_candidates(r, graph, file, call, module_qn, import_vals,
                                           import_count, out, out_cap);
        return named == SWIFT_NO_TYPE_RECEIVER
                   ? cbm_registry_swift_candidates(r, call, module_qn, import_vals, import_count,
                                                   out, out_cap)
                   : named;
    }
    char expression[CBM_SZ_4K];
    char class_qn[CBM_SZ_4K] = {0};
    if (strlen(call->callee_name) >= sizeof(expression)) {
        return SWIFT_INCOMPATIBLE;
    }
    (void)snprintf(expression, sizeof(expression), "%s", call->callee_name);
    char *member = NULL;
    swift_origin_t origin;
    const char *type =
        swift_file_receiver(context, work, call, module_qn, expression, class_qn, &member, &origin);
    if (!type) {
        return cbm_registry_swift_candidates(r, call, module_qn, import_vals, import_count, out,
                                             out_cap);
    }
    int found = swift_receiver_candidates(context, call, expression, type, member, out, out_cap);
    if (found <= 0 && swift_keeps_label_match(context, origin)) {
        return cbm_registry_swift_candidates(r, call, module_qn, import_vals, import_count, out,
                                             out_cap);
    }
    return found;
}

int cbm_registry_swift_candidates_in_file(const cbm_registry_t *r, const CBMCall *call,
                                          const CBMFileResult *file, const cbm_gbuf_t *graph,
                                          const char *module_qn, const char **import_vals,
                                          int import_count, const char **out, int out_cap) {
    swift_binding_work_t work = {0};
    swift_inference_t context = {
        .registry = r,
        .file = file,
        .graph = graph,
        .module_qn = module_qn,
        .imports = import_vals,
        .import_count = import_count,
    };
    for (unsigned attempt = 0; attempt <= SWIFT_INITIALIZER_BINDINGS; attempt++) {
        work.missing = NULL;
        int count = swift_candidates_for_file(&context, &work, call, out, out_cap);
        if (!work.missing) {
            return count;
        }
        if (work.count >= SWIFT_INITIALIZER_BINDINGS) {
            return SWIFT_INCOMPATIBLE;
        }
        swift_resolve_initializer_bindings(&context, &work, work.missing);
    }
    return SWIFT_INCOMPATIBLE;
}

cbm_resolution_t cbm_registry_resolve(const cbm_registry_t *r, const char *callee_name,
                                      const char *module_qn, const char **import_map_keys,
                                      const char **import_map_vals, int import_map_count) {
    return registry_resolve_scoped(r, callee_name, module_qn, import_map_keys, import_map_vals,
                                   import_map_count, module_qn ? strlen(module_qn) : 0, false,
                                   CBM_LANG_COUNT, CBM_LANG_COUNT, false);
}

/* The scope a file's own definitions are named under: an index / __init__
 * file's definitions leave that stem out, in every language whose module is
 * its file (cbm_fqn_module_symbol_scope_len). */
static size_t lang_scope_len(const char *module_qn, CBMLanguage lang) {
    return cbm_fqn_module_symbol_scope_len(module_qn, lang);
}

/* VB.NET names are case-insensitive. A lookup that found nothing under the
 * name as written retries once with every segment respelled the way a VB.NET
 * definition spells it (vb_canonical_callee); one that did find something
 * keeps it, so an exact spelling always wins. `call_lang`, `file_lang` and
 * `caller_test` are passed through as the first lookup received them
 * (registry_resolve_scoped). */
static cbm_resolution_t vb_resolve_folded(const cbm_registry_t *r, cbm_resolution_t res,
                                          const char *callee_name, const char *module_qn,
                                          const char **import_map_keys,
                                          const char **import_map_vals, int import_map_count,
                                          size_t scope_len, bool skip_members,
                                          CBMLanguage call_lang, CBMLanguage file_lang,
                                          bool caller_test) {
    if (res.qualified_name && res.qualified_name[0]) {
        return res;
    }
    char canon[CBM_SZ_512];
    if (!vb_canonical_callee(r, callee_name, canon, sizeof(canon))) {
        return res;
    }
    return registry_resolve_scoped(r, canon, module_qn, import_map_keys, import_map_vals,
                                   import_map_count, scope_len, skip_members, call_lang, file_lang,
                                   caller_test);
}

static cbm_resolution_t resolve_noncall_lang(const cbm_registry_t *r, const char *name,
                                             const char *module_qn, const char **import_map_keys,
                                             const char **import_map_vals, int import_map_count,
                                             bool skip_members, CBMLanguage lang) {
    size_t scope_len = lang_scope_len(module_qn, lang);
    cbm_resolution_t res = registry_resolve_scoped(r, name, module_qn, import_map_keys,
                                                   import_map_vals, import_map_count, scope_len,
                                                   skip_members, CBM_LANG_COUNT, lang, false);
    if (lang == CBM_LANG_VISUALBASIC) {
        res = vb_resolve_folded(r, res, name, module_qn, import_map_keys, import_map_vals,
                                import_map_count, scope_len, skip_members, CBM_LANG_COUNT, lang,
                                false);
    }
    return res;
}

cbm_resolution_t cbm_registry_resolve_lang(const cbm_registry_t *r, const char *callee_name,
                                           const char *module_qn, const char **import_map_keys,
                                           const char **import_map_vals, int import_map_count,
                                           CBMLanguage lang) {
    return resolve_noncall_lang(r, callee_name, module_qn, import_map_keys, import_map_vals,
                                import_map_count, false, lang);
}

cbm_resolution_t cbm_registry_resolve_base(const cbm_registry_t *r, const char *base_name,
                                           const char *module_qn, const char **import_map_keys,
                                           const char **import_map_vals, int import_map_count,
                                           CBMLanguage lang) {
    return resolve_noncall_lang(r, base_name, module_qn, import_map_keys, import_map_vals,
                                import_map_count, true, lang);
}

cbm_resolution_t cbm_registry_resolve_ref(const cbm_registry_t *r, const char *ref_name,
                                          const char *module_qn, const char **import_map_keys,
                                          const char **import_map_vals, int import_map_count,
                                          CBMLanguage lang, bool caller_test) {
    size_t scope_len = lang_scope_len(module_qn, lang);
    cbm_resolution_t res = registry_resolve_scoped(r, ref_name, module_qn, import_map_keys,
                                                   import_map_vals, import_map_count, scope_len,
                                                   false, CBM_LANG_COUNT, lang, caller_test);
    if (lang == CBM_LANG_VISUALBASIC) {
        res = vb_resolve_folded(r, res, ref_name, module_qn, import_map_keys, import_map_vals,
                                import_map_count, scope_len, false, CBM_LANG_COUNT, lang,
                                caller_test);
    }
    return res;
}

/* ── Java and Kotlin: a name inside a class ──────────────────────────
 *
 * A class body reads a simple name, and `this.name`, as a member: of the class
 * around it, else of a base of that class, else of the classes outside it
 * (JLS 6.4.1), before anything an import brings in and never as a member of an
 * unrelated class. The strategies above know the imports of the file only, so
 * a class's own `count` lost to the `count` of a class its file imports. The
 * type of x in `x.count` is not known here; that x is of the class itself
 * (`other.count` in equals) is more frequent by far than that it is of an
 * imported one with a field of that name. */

/* The next name of a class node's base_classes list; *at walks the list. */
static bool next_base_class(const char **at, char *out, size_t cap) {
    const char *open = *at ? strpbrk(*at, "\"]") : NULL;
    const char *close = open && *open == '"' ? strchr(open + SKIP_ONE, '"') : NULL;
    if (!close) {
        return false;
    }
    size_t len = (size_t)(close - open) - SKIP_ONE;
    *at = close + SKIP_ONE;
    snprintf(out, cap, "%.*s", len < cap ? (int)len : 0, open + SKIP_ONE);
    return true;
}

const char *cbm_registry_nested_type(const cbm_registry_t *r, const char *name,
                                     const char *class_qn, const char *module_qn) {
    char qn[CBM_SZ_512];
    const char *end = class_qn ? strrchr(class_qn, '.') : NULL;
    size_t floor = module_qn ? strlen(module_qn) : 0;
    while (r && name && floor > 0 && end && (size_t)(end - class_qn) > floor) {
        int len = (int)(end - class_qn);
        int n = snprintf(qn, sizeof(qn), "%.*s.%s", len, class_qn, name);
        const char *key = n > 0 && n < (int)sizeof(qn) ? cbm_ht_get_key(r->exact, qn) : NULL;
        if (key && cbm_label_is_type_like(cbm_ht_get(r->exact, key))) {
            return key;
        }
        do {
            end--;
        } while (end > class_qn && *end != '.');
    }
    return NULL;
}

/* The member `name` of the class `owner`: with `call` a method or constructor,
 * else a field or a type (a value's name is never a method's; a field beside a
 * method of its name is found through cbm_registry_value_target). */
static const char *member_named(const cbm_registry_t *r, const char *owner, const char *name,
                                bool call) {
    char qn[CBM_SZ_512];
    int n = snprintf(qn, sizeof(qn), "%s.%s", owner, name);
    const char *key = n > 0 && n < (int)sizeof(qn) ? cbm_ht_get_key(r->exact, qn) : NULL;
    const char *label = key ? cbm_ht_get(r->exact, key) : NULL;
    if (!label || registry_is_typed_only(r, key)) {
        return NULL;
    }
    bool value = !registry_label_is_callable(label) ||
                 (!call && strcmp(cbm_registry_value_target(r, key), key) != 0);
    return value != call ? key : NULL;
}

/* A type without a graph node counts: nothing says it is another language's. */
static bool is_php_or_unknown(const cbm_gbuf_node_t *node) {
    return !node || !node->file_path ||
           cbm_language_for_filename(path_basename(node->file_path)) == CBM_LANG_PHP;
}

/* The next PHP type named `name`; *at walks the name's definitions. */
static const char *next_php_type(const cbm_registry_t *r, const cbm_gbuf_t *gb, const char *name,
                                 int *at, const cbm_gbuf_node_t **node) {
    const char **qns = NULL;
    int count = 0;
    cbm_registry_find_by_name(r, name, &qns, &count);
    while (*at < count) {
        const char *qn = qns[(*at)++];
        if (!cbm_label_is_type_like(cbm_registry_label_of(r, qn))) {
            continue;
        }
        CBM_LSP_WORK(1);
        *node = gb ? cbm_gbuf_find_by_qn(gb, qn) : NULL;
        if (is_php_or_unknown(*node)) {
            return qn;
        }
    }
    return NULL;
}

bool cbm_registry_php_class_outside(const cbm_registry_t *r, const cbm_gbuf_t *gb,
                                    const char *class_name) {
    if (!r || !class_name || !class_name[0]) {
        return false;
    }
    const cbm_gbuf_node_t *node = NULL;
    int at = 0;
    bool known = false;
    while (next_php_type(r, gb, class_name, &at, &node) != NULL) {
        known = true;
        /* The parent is the first of the bases; its name may be qualified. */
        const char *bases = node && node->properties_json
                                ? strstr(node->properties_json, "\"base_classes\":[")
                                : NULL;
        bases = bases ? strchr(bases, '[') : NULL;
        char base[CBM_SZ_256];
        if (!next_base_class(&bases, base, sizeof(base)) || !base[0]) {
            return false;
        }
        const char *parent = strrchr(base, '\\');
        const cbm_gbuf_node_t *parent_node = NULL;
        int parent_at = 0;
        if (next_php_type(r, gb, parent ? parent + SKIP_ONE : base, &parent_at, &parent_node)) {
            return false;
        }
    }
    /* PHP reads class names without case: one in lower case that no class has
     * may be a class of the project, written that way. */
    return known || !islower((unsigned char)class_name[0]);
}

bool cbm_registry_php_class_declares(const cbm_registry_t *r, const cbm_gbuf_t *gb,
                                     const char *class_name, const char *method) {
    const char **qns = NULL;
    int count = 0;
    cbm_registry_find_by_name(r, method, &qns, &count);
    size_t name_len = strlen(class_name);
    for (int i = 0; i < count; i++) {
        CBM_LSP_WORK(1);
        const char *dot = strrchr(qns[i], '.');
        size_t len = dot ? (size_t)(dot - qns[i]) : 0;
        char owner[CBM_SZ_512];
        if (len <= name_len || len >= sizeof(owner) ||
            dot[-(ptrdiff_t)name_len - SKIP_ONE] != '.' ||
            strncmp(dot - name_len, class_name, name_len) != 0) {
            continue;
        }
        memcpy(owner, qns[i], len);
        owner[len] = '\0';
        const cbm_gbuf_node_t *node = gb ? cbm_gbuf_find_by_qn(gb, owner) : NULL;
        if (cbm_label_is_type_like(cbm_registry_label_of(r, owner)) && is_php_or_unknown(node) &&
            member_named(r, owner, method, true)) {
            return true;
        }
    }
    return false;
}

cbm_resolution_t cbm_registry_resolve_own_member(const cbm_registry_t *r, const cbm_gbuf_t *gb,
                                                 const char *name, bool call, const char *scope_qn,
                                                 const char *module_qn,
                                                 const char **import_map_keys,
                                                 const char **import_map_vals, int import_map_count,
                                                 CBMLanguage lang) {
    char scope[CBM_SZ_512];
    size_t len = scope_qn ? strlen(scope_qn) : 0;
    size_t floor = module_qn ? strlen(module_qn) : 0;
    bool inside = r && name && floor > 0 && len > floor && len < sizeof(scope) &&
                  strncmp(scope_qn, module_qn, floor) == 0 && scope_qn[floor] == '.';
    const qn_array_t *arr = inside ? cbm_ht_get(r->by_name, name) : NULL;
    if (!arr || arr->count <= SKIP_ONE) {
        return empty_result();
    }
    memcpy(scope, scope_qn, len + SKIP_ONE);
    for (; strlen(scope) > floor; *strrchr(scope, '.') = '\0') {
        const char *label = cbm_ht_get(r->exact, scope);
        if (!label || !cbm_label_is_type_like(label)) {
            continue;
        }
        const char *hit = member_named(r, scope, name, call);
        const cbm_gbuf_node_t *node = hit || !gb ? NULL : cbm_gbuf_find_by_qn(gb, scope);
        const char *bases = node && node->properties_json
                                ? strstr(node->properties_json, "\"base_classes\":[")
                                : NULL;
        bases = bases ? strchr(bases, '[') : NULL;
        char base[CBM_SZ_256];
        while (!hit && next_base_class(&bases, base, sizeof(base))) {
            const char *owner = cbm_registry_nested_type(r, base, scope, module_qn);
            if (!owner) { /* imported or of the same package, not a guess by name */
                cbm_resolution_t found = cbm_registry_resolve_base(
                    r, base, module_qn, import_map_keys, import_map_vals, import_map_count, lang);
                owner = weak_short_name_strategy(found.strategy) ? NULL : found.qualified_name;
            }
            hit = owner ? member_named(r, owner, name, call) : NULL;
        }
        if (hit) {
            /* The definition's own name says nothing, but in `int size() { return
             * size; }` it is the field's (`Box.size#field`, found as the value
             * of the method's QN). */
            bool own_name = strcmp(hit, scope_qn) == 0 &&
                            (call || strcmp(cbm_registry_value_target(r, hit), hit) == 0);
            return own_name
                       ? empty_result()
                       : (cbm_resolution_t){hit, "same_module", CONF_SAME_MODULE, REG_RESOLVED};
        }
    }
    return empty_result();
}

cbm_resolution_t cbm_registry_resolve_ref_scoped(const cbm_registry_t *r, const cbm_gbuf_t *gb,
                                                 const char *ref_name, bool own_first,
                                                 const char *scope_qn, const char *module_qn,
                                                 const char **import_map_keys,
                                                 const char **import_map_vals, int import_map_count,
                                                 CBMLanguage lang, bool caller_test) {
    if ((lang == CBM_LANG_JAVA || lang == CBM_LANG_KOTLIN) && own_first) {
        cbm_resolution_t own = cbm_registry_resolve_own_member(
            r, gb, ref_name, false, scope_qn, module_qn, import_map_keys, import_map_vals,
            import_map_count, lang);
        if (own.qualified_name) {
            return own;
        }
    }
    cbm_resolution_t res =
        cbm_registry_resolve_ref(r, ref_name, module_qn, import_map_keys, import_map_vals,
                                 import_map_count, lang, caller_test);
    return cbm_registry_is_shared_member(r, gb, res.qualified_name) ? empty_result() : res;
}

static cbm_resolution_t resolve_call_lang(const cbm_registry_t *r, const char *callee_name,
                                          const char *module_qn, const char **import_map_keys,
                                          const char **import_map_vals, int import_map_count,
                                          CBMLanguage lang, bool caller_test) {
    /* A bare C call never names a member: a struct member is reached through
     * its object (cbm_call_onto_field_policy refuses every Field it lands on)
     * and C has no methods. So its Field and Method namesakes do not compete
     * for the name; a C member call and every other language keep them. */
    bool skip_members = lang == CBM_LANG_C && callee_name && !strchr(callee_name, '.') &&
                        !strstr(callee_name, "->");
    size_t scope_len = lang_scope_len(module_qn, lang);
    cbm_resolution_t res =
        registry_resolve_scoped(r, callee_name, module_qn, import_map_keys, import_map_vals,
                                import_map_count, scope_len, skip_members, lang, lang, caller_test);
    if (res.qualified_name && res.qualified_name[0] &&
        !receiver_chain_admits(r, callee_name, res.qualified_name, lang, true, false)) {
        res = empty_result();
    }
    if (lang == CBM_LANG_VISUALBASIC) {
        res = vb_resolve_folded(r, res, callee_name, module_qn, import_map_keys, import_map_vals,
                                import_map_count, scope_len, skip_members, lang, lang, caller_test);
    }
    const char *chosen_label = res.qualified_name && res.qualified_name[0]
                                   ? cbm_registry_label_of(r, res.qualified_name)
                                   : NULL;
    if ((lang == CBM_LANG_CPP || lang == CBM_LANG_CUDA) && callee_name &&
        strchr(callee_name, '.') && chosen_label && strcmp(chosen_label, "Function") == 0) {
        res = empty_result();
    }
    return res;
}

cbm_resolution_t cbm_registry_resolve_call_lang(const cbm_registry_t *r, const char *callee_name,
                                                const char *module_qn, const char **import_map_keys,
                                                const char **import_map_vals, int import_map_count,
                                                CBMLanguage lang) {
    return resolve_call_lang(r, callee_name, module_qn, import_map_keys, import_map_vals,
                             import_map_count, lang, false);
}

#define CONF_VB_RECEIVER_TYPE 0.90

/* A dot-segment of `qn` before its final name equals `leaf`, compared without
 * case (VB.NET identifiers fold). Mirrors receiver_chain_admits' ancestry
 * walk: the owner class of a method is SOME segment of the QN, not only the
 * immediate parent (a nested class or a namespace tail may sit between). */
static bool vb_qn_owns_type(const char *qn, const char *leaf) {
    size_t tlen = strlen(leaf);
    const char *last = strrchr(qn, '.');
    if (!last || last == qn) {
        return false;
    }
    for (const char *seg = qn; seg < last;) {
        const char *end = strchr(seg, '.');
        if (!end || end > last) {
            end = last;
        }
        size_t len = (size_t)(end - seg);
        if (len == tlen) {
            bool eq = true;
            for (size_t i = 0; i < len; i++) {
                char ca = seg[i] >= 'A' && seg[i] <= 'Z' ? seg[i] - 'A' + 'a' : seg[i];
                char cb = leaf[i] >= 'A' && leaf[i] <= 'Z' ? leaf[i] - 'A' + 'a' : leaf[i];
                if (ca != cb) {
                    eq = false;
                    break;
                }
            }
            if (eq) {
                return true;
            }
        }
        seg = end + SKIP_ONE;
    }
    return false;
}

/* ── VB.NET member-access receiver ownership (TZ member-access-resolution) ──
 * Whether the receiver of a member-access reference names an owner of the
 * candidate: directly when the receiver's leaf is a segment of the
 * candidate's ancestry (`RMHomeConst.ADD`), through the Inherits chain when a
 * class named like the receiver leaf derives from the candidate's owner
 * (`DerivedConst.ADD` with DerivedConst Inherits ModConst), or through the
 * caller's own class for a self receiver (`Me.Cache`). */

enum { VB_BASE_WALK_CAP = 8 };
/* Hard caps on the FALLBACK ownership walk (used only when the prebuilt
 * closure cache is absent — registry tests, one-off tools). Without them a
 * popular base-leaf name (`Base`, `Helper`, …) fans the by_name recursion
 * out exponentially and a single phantom reference stalls parallel.resolve
 * past the worker quiet-timeout (observed on a 2.1M-def VB.NET repo). The
 * production path memoizes each class's closure once per registry instead
 * (cbm_registry_build_vb_base_closures), so these caps are cold. */
enum { VB_BASE_EXPAND_CAP = 256 };

/* The receiver's ownership closure: the receiver leaf itself (or the
 * caller's class for a self receiver) plus every class name reachable through
 * Inherits chains — computed ONCE per reference, so a bucket of N same-named
 * candidates costs one walk plus N cheap segment tests instead of N walks. */
typedef struct {
    const cbm_registry_t *r;
    const cbm_gbuf_t *gbuf;
    char leaves[VB_BASE_LEAF_CAP][VB_BASE_LEAF_LEN];
    uint8_t depths[VB_BASE_LEAF_CAP]; /* Inherits distance of each leaf */
    int leaf_count;
    /* A cap stopped the walk: the closure may be partial, so users must
     * fail open (keep the binding) instead of trusting a negative. */
    bool truncated;
    /* No stated base in the chain is outside the index (see vb_base_closure_t).
     * Constructors set it true; the walks AND in each memoized closure. */
    bool bases_complete;
    const char *visited[VB_BASE_EXPAND_CAP];
    int visited_count;
} vb_owner_closure_t;

static bool vb_bc_label_class_like(const char *label);

static void vb_closure_add_leaf(vb_owner_closure_t *c, const char *leaf, int depth) {
    if (!leaf || !leaf[0]) {
        return;
    }
    size_t len = strlen(leaf);
    if (len >= VB_BASE_LEAF_LEN) {
        return;
    }
    for (int i = 0; i < c->leaf_count; i++) {
        if (strcasecmp(c->leaves[i], leaf) == 0) {
            /* Diamond ancestry: the shorter path to the leaf wins. */
            if (depth < c->depths[i]) {
                c->depths[i] = (uint8_t)depth;
            }
            return;
        }
    }
    if (c->leaf_count >= VB_BASE_LEAF_CAP) {
        c->truncated = true;
        return;
    }
    memcpy(c->leaves[c->leaf_count], leaf, len + 1);
    c->depths[c->leaf_count] = (uint8_t)depth;
    c->leaf_count++;
}

static bool vb_closure_seen(const vb_owner_closure_t *c, const char *class_qn) {
    for (int i = 0; i < c->visited_count; i++) {
        if (strcmp(c->visited[i], class_qn) == 0) {
            return true;
        }
    }
    return false;
}

static void vb_closure_walk(vb_owner_closure_t *c, const char *class_qn, int depth) {
    if (c->r->vb_base_closures) {
        /* Production path: the class's Inherits closure was memoized before
         * the read-only resolve phase; merging it is array copies. */
        const vb_base_closure_t *bc = cbm_ht_get(c->r->vb_base_closures, class_qn);
        if (!bc) {
            const char *leaf = strrchr(class_qn, '.');
            vb_closure_add_leaf(c, leaf ? leaf + SKIP_ONE : class_qn, 0);
            return;
        }
        for (int i = 0; i < bc->count; i++) {
            vb_closure_add_leaf(c, bc->leaves[i], bc->depths[i]);
        }
        c->truncated = c->truncated || bc->truncated;
        c->bases_complete = c->bases_complete && bc->bases_complete;
        return;
    }
    if (depth > VB_BASE_WALK_CAP || vb_closure_seen(c, class_qn)) {
        c->truncated = c->truncated || depth > VB_BASE_WALK_CAP;
        return;
    }
    if (c->visited_count >= VB_BASE_EXPAND_CAP) {
        c->truncated = true;
        return;
    }
    c->visited[c->visited_count++] = class_qn;
    const char *leaf = strrchr(class_qn, '.');
    vb_closure_add_leaf(c, leaf ? leaf + SKIP_ONE : class_qn, depth);
    const cbm_gbuf_node_t *node = cbm_gbuf_find_by_qn(c->gbuf, class_qn);
    if (!node || !node->properties_json) {
        return;
    }
    yyjson_doc *doc = yyjson_read(node->properties_json, strlen(node->properties_json), 0);
    if (!doc) {
        return;
    }
    yyjson_val *bases = yyjson_obj_get(yyjson_doc_get_root(doc), "base_classes");
    size_t i, max;
    yyjson_val *base;
    yyjson_arr_foreach(bases, i, max, base) {
        const char *name = yyjson_get_str(base);
        if (!name || !name[0]) {
            continue;
        }
        const char *bleaf = strrchr(name, '.');
        bleaf = bleaf ? bleaf + SKIP_ONE : name;
        vb_closure_add_leaf(c, bleaf, depth + 1);
        const qn_array_t *barr = cbm_ht_get(c->r->by_name, bleaf);
        bool base_known = false;
        if (barr) {
            for (int b = 0; b < barr->count; b++) {
                if (vb_bc_label_class_like(cbm_registry_label_of(c->r, barr->items[b]))) {
                    base_known = true;
                }
                vb_closure_walk(c, barr->items[b], depth + 1);
            }
        }
        if (!base_known) {
            c->bases_complete = false;
        }
    }
    yyjson_doc_free(doc);
}

/* ── Prebuilt per-class Inherits closures ──
 * The resolve phase shares the registry read-only across workers, so the
 * ownership walk cannot memoize lazily. cbm_registry_build_vb_base_closures
 * runs next to cbm_registry_build_swift_owners (both pipelines, still
 * single-threaded) and computes each VB/C# class's closure once. Only
 * class-like defs expand (a Field or Method sharing a base's name used to
 * drag the walk through its properties JSON), an in-progress stack makes
 * Inherits cycles finite, and hitting a cap marks the closure truncated —
 * fail-open, never a false negative. */

typedef struct {
    cbm_registry_t *r;
    const cbm_gbuf_t *gbuf;
} vb_bc_build_t;

static bool vb_bc_label_class_like(const char *label) {
    return label && (strcmp(label, "Class") == 0 || strcmp(label, "Module") == 0 ||
                     strcmp(label, "Interface") == 0 || strcmp(label, "Structure") == 0);
}

static void vb_bc_add(char leaves[VB_BASE_LEAF_CAP][VB_BASE_LEAF_LEN],
                      uint8_t depths[VB_BASE_LEAF_CAP], int *count, const char *leaf, int depth,
                      bool *truncated) {
    if (!leaf || !leaf[0]) {
        return;
    }
    size_t len = strlen(leaf);
    if (len >= VB_BASE_LEAF_LEN) {
        return;
    }
    for (int i = 0; i < *count; i++) {
        if (strcasecmp(leaves[i], leaf) == 0) {
            if (depth < depths[i]) {
                depths[i] = (uint8_t)depth; /* the shorter ancestry path wins */
            }
            return;
        }
    }
    if (*count >= VB_BASE_LEAF_CAP) {
        *truncated = true;
        return;
    }
    memcpy(leaves[*count], leaf, len + 1);
    depths[*count] = (uint8_t)depth;
    (*count)++;
}

static void vb_bc_compute(vb_bc_build_t *b, const char *class_qn, const char **stack, int depth);

/* One def the base leaf names: compute (or reuse) its closure and merge. */
static void vb_bc_expand(vb_bc_build_t *b, const char *base_qn, const char **stack, int depth,
                         char leaves[VB_BASE_LEAF_CAP][VB_BASE_LEAF_LEN],
                         uint8_t depths[VB_BASE_LEAF_CAP], int *count, bool *truncated,
                         bool *complete) {
    for (int i = 0; i < depth; i++) {
        if (strcmp(stack[i], base_qn) == 0) {
            /* An Inherits cycle (invalid VB, but a leaf name shared across
             * namespaces can fake one): the cut makes the closure partial,
             * so fail open downstream rather than refuse a true owner. */
            *truncated = true;
            return;
        }
    }
    if (depth + 1 >= VB_BASE_WALK_DEPTH) {
        *truncated = true;
        return;
    }
    vb_bc_compute(b, base_qn, stack, depth + 1);
    const vb_base_closure_t *sub = cbm_ht_get(b->r->vb_base_closures, base_qn);
    if (!sub) {
        return;
    }
    for (int i = 0; i < sub->count; i++) {
        vb_bc_add(leaves, depths, count, sub->leaves[i], sub->depths[i] + 1, truncated);
    }
    *truncated = *truncated || sub->truncated;
    *complete = *complete && sub->bases_complete;
}

static void vb_bc_compute(vb_bc_build_t *b, const char *class_qn, const char **stack, int depth) {
    if (cbm_ht_get(b->r->vb_base_closures, class_qn)) {
        return; /* memoized */
    }
    char (*leaves)[VB_BASE_LEAF_LEN] =
        cbm_alloc(CBM_MEM_CLASS_OTHER, (size_t)VB_BASE_LEAF_CAP * VB_BASE_LEAF_LEN);
    uint8_t *depths = cbm_alloc(CBM_MEM_CLASS_OTHER, VB_BASE_LEAF_CAP);
    if (!leaves || !depths) {
        cbm_free(CBM_MEM_CLASS_OTHER, leaves);
        cbm_free(CBM_MEM_CLASS_OTHER, depths);
        return;
    }
    int count = 0;
    bool truncated = false;
    bool complete = true;
    const char *leaf = strrchr(class_qn, '.');
    vb_bc_add(leaves, depths, &count, leaf ? leaf + SKIP_ONE : class_qn, 0, &truncated);
    stack[depth] = class_qn;
    const cbm_gbuf_node_t *node = cbm_gbuf_find_by_qn(b->gbuf, class_qn);
    yyjson_doc *doc = node && node->properties_json
                          ? yyjson_read(node->properties_json, strlen(node->properties_json), 0)
                          : NULL;
    if (doc) {
        yyjson_val *bases = yyjson_obj_get(yyjson_doc_get_root(doc), "base_classes");
        size_t i, max;
        yyjson_val *base;
        yyjson_arr_foreach(bases, i, max, base) {
            const char *name = yyjson_get_str(base);
            if (!name || !name[0]) {
                continue;
            }
            const char *bleaf = strrchr(name, '.');
            bleaf = bleaf ? bleaf + SKIP_ONE : name;
            vb_bc_add(leaves, depths, &count, bleaf, 1, &truncated);
            const qn_array_t *barr = cbm_ht_get(b->r->by_name, bleaf);
            bool base_known = false;
            if (barr) {
                for (int k = 0; k < barr->count; k++) {
                    if (!vb_bc_label_class_like(cbm_registry_label_of(b->r, barr->items[k]))) {
                        continue;
                    }
                    base_known = true;
                    vb_bc_expand(b, barr->items[k], stack, depth, leaves, depths, &count,
                                 &truncated, &complete);
                }
            }
            /* A stated base the index does not hold (a framework class): the
             * hierarchy is unreadable past this point. */
            if (!base_known) {
                complete = false;
            }
        }
        yyjson_doc_free(doc);
    }
    vb_base_closure_t *bc = cbm_alloc(CBM_MEM_CLASS_OTHER, sizeof(*bc));
    if (bc) {
        size_t n = (size_t)(count > 0 ? count : 1);
        bc->leaves = cbm_alloc(CBM_MEM_CLASS_OTHER, n * VB_BASE_LEAF_LEN);
        bc->depths = cbm_alloc(CBM_MEM_CLASS_OTHER, n);
        char *key = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, class_qn);
        if (bc->leaves && bc->depths && key) {
            memcpy(bc->leaves, leaves, (size_t)count * VB_BASE_LEAF_LEN);
            memcpy(bc->depths, depths, (size_t)count);
            bc->count = count;
            bc->truncated = truncated;
            bc->bases_complete = complete;
            cbm_ht_set(b->r->vb_base_closures, key, bc);
        } else {
            cbm_free(CBM_MEM_CLASS_OTHER, key);
            cbm_free(CBM_MEM_CLASS_OTHER, bc->leaves);
            cbm_free(CBM_MEM_CLASS_OTHER, bc->depths);
            cbm_free(CBM_MEM_CLASS_OTHER, bc);
        }
    }
    cbm_free(CBM_MEM_CLASS_OTHER, leaves);
    cbm_free(CBM_MEM_CLASS_OTHER, depths);
}

static void vb_bc_build_bucket(const char *name, void *value, void *ud) {
    (void)name;
    vb_bc_build_t *b = ud;
    qn_array_t *arr = value;
    const uint8_t *langs = qn_lang_flags(arr);
    for (int i = 0; i < arr->count; i++) {
        if (langs && langs[i] != (uint8_t)CBM_LANG_VISUALBASIC &&
            langs[i] != (uint8_t)CBM_LANG_CSHARP) {
            continue;
        }
        if (!vb_bc_label_class_like(cbm_registry_label_of(b->r, arr->items[i]))) {
            continue;
        }
        const char *stack[VB_BASE_WALK_DEPTH];
        vb_bc_compute(b, arr->items[i], stack, 0);
    }
}

/* A flat string property of a node properties JSON ("key":"value"), copied
 * into `buf`; false when absent. The strstr scan (not a full JSON parse) is
 * what build_return_type_table does on the same text (pass_calls.c); the
 * values read here are type names and the extension marker, which carry no
 * escapes worth decoding. */
static bool vb_props_str(const char *json, const char *key, char *buf, size_t cap) {
    if (!json || !key || cap < PAIR_LEN) {
        return false;
    }
    char pat[CBM_SZ_64];
    snprintf(pat, sizeof(pat), "\"%s\":", key);
    const char *p = strstr(json, pat);
    if (!p) {
        return false;
    }
    p += strlen(pat);
    while (*p == ' ') {
        p++;
    }
    if (*p != '"') {
        return false;
    }
    p++;
    size_t n = 0;
    while (p[n] && p[n] != '"' && n + SKIP_ONE < cap) {
        buf[n] = p[n];
        n++;
    }
    if (p[n] != '"') {
        return false;
    }
    buf[n] = '\0';
    return true;
}

/* One by_name bucket of the member-type / extension build: Field defs feed
 * vb_member_types ("ownerQN|foldedMember" -> declared type), Method defs
 * with the extension prop feed vb_extensions (QN -> first parameter type). */
static void vb_mt_build_bucket(const char *name, void *value, void *ud) {
    (void)name;
    vb_bc_build_t *b = ud;
    qn_array_t *arr = value;
    const uint8_t *langs = qn_lang_flags(arr);
    for (int i = 0; i < arr->count; i++) {
        if (langs && langs[i] != (uint8_t)CBM_LANG_VISUALBASIC) {
            continue;
        }
        const char *label = cbm_registry_label_of(b->r, arr->items[i]);
        if (!label) {
            continue;
        }
        bool is_field = strcmp(label, "Field") == 0;
        bool is_method =
            !is_field && (strcmp(label, "Method") == 0 || strcmp(label, "Function") == 0);
        if (!is_field && !is_method) {
            continue;
        }
        const cbm_gbuf_node_t *node = cbm_gbuf_find_by_qn(b->gbuf, arr->items[i]);
        if (!node || !node->properties_json) {
            continue;
        }
        if (is_method) {
            char ext[CBM_SZ_8];
            if (!vb_props_str(node->properties_json, "extension", ext, sizeof(ext)) ||
                strcmp(ext, "true") != 0) {
                continue;
            }
            char recv[CBM_SZ_256];
            if (!vb_props_str(node->properties_json, "extension_recv", recv, sizeof(recv))) {
                recv[0] = '\0';
            }
            if (!cbm_ht_get(b->r->vb_extensions, arr->items[i])) {
                char *key = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, arr->items[i]);
                char *val = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, recv);
                if (key && val) {
                    cbm_ht_set(b->r->vb_extensions, key, val);
                } else {
                    cbm_free(CBM_MEM_CLASS_OTHER, key);
                    cbm_free(CBM_MEM_CLASS_OTHER, val);
                }
            }
            continue;
        }
        char type[CBM_SZ_256];
        if (!vb_props_str(node->properties_json, "return_type", type, sizeof(type)) || !type[0]) {
            continue;
        }
        /* The member's owner is its QN minus the last segment (a same-named
         * method twin carries the #field fence — cut it too). */
        const char *qn = arr->items[i];
        const char *dot = strrchr(qn, '.');
        if (!dot || dot == qn) {
            continue;
        }
        const char *mname = dot + SKIP_ONE;
        const char *fence = strchr(mname, '#');
        size_t mlen = fence ? (size_t)(fence - mname) : strlen(mname);
        char mfold[CBM_SZ_512];
        if (!vb_fold(mname, mlen, mfold, sizeof(mfold))) {
            continue;
        }
        char key[CBM_SZ_1K];
        int kn = snprintf(key, sizeof(key), "%.*s|%s", (int)(dot - qn), qn, mfold);
        if (kn <= 0 || (size_t)kn >= sizeof(key)) {
            continue;
        }
        if (!cbm_ht_get(b->r->vb_member_types, key)) {
            char *k = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, key);
            char *v = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, type);
            if (k && v) {
                cbm_ht_set(b->r->vb_member_types, k, v);
            } else {
                cbm_free(CBM_MEM_CLASS_OTHER, k);
                cbm_free(CBM_MEM_CLASS_OTHER, v);
            }
        }
        /* A Module's field is visible unqualified project-wide: the folded
         * bare name maps to its declared type (vb_module_globals). Two
         * Modules declaring the same global with different types must not
         * let the build order decide: blank the entry, which
         * vb_module_global_type reads as no answer (review #3402). */
        char vbm[CBM_SZ_8];
        if (b->r->vb_module_globals &&
            vb_props_str(node->properties_json, "vb_module", vbm, sizeof(vbm)) &&
            strcmp(vbm, "true") == 0) {
            char *existing = cbm_ht_get(b->r->vb_module_globals, mfold);
            if (existing) {
                if (existing[0] && strcasecmp(existing, type) != 0) {
                    existing[0] = '\0'; /* conflicting globals: refuse */
                }
            } else {
                char *k = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, mfold);
                char *v = cbm_mem_strdup(CBM_MEM_CLASS_OTHER, type);
                if (k && v) {
                    cbm_ht_set(b->r->vb_module_globals, k, v);
                } else {
                    cbm_free(CBM_MEM_CLASS_OTHER, k);
                    cbm_free(CBM_MEM_CLASS_OTHER, v);
                }
            }
        }
    }
}

void cbm_registry_build_vb_base_closures(cbm_registry_t *r, const cbm_gbuf_t *gbuf) {
    /* vb_folded is filled only by VB.NET definitions: no VB, no work. */
    if (!r || !gbuf || r->vb_base_closures || !r->vb_folded) {
        return;
    }
    r->vb_base_closures = cbm_ht_create(CBM_SZ_1K);
    if (!r->vb_base_closures) {
        return;
    }
    vb_bc_build_t b = {r, gbuf};
    cbm_ht_foreach(r->by_name, vb_bc_build_bucket, &b);
    /* The member-type and extension indexes ride the same one-time build:
     * both are read only through a receiver-typed VB resolve. */
    r->vb_member_types = cbm_ht_create(CBM_SZ_1K);
    r->vb_extensions = cbm_ht_create(CBM_SZ_256);
    r->vb_module_globals = cbm_ht_create(CBM_SZ_256);
    if (r->vb_member_types && r->vb_extensions && r->vb_module_globals) {
        cbm_ht_foreach(r->by_name, vb_mt_build_bucket, &b);
    }
}

/* Case-insensitive prefix test with a boundary: `receiver` starts with
 * `root` (VB folds case) followed by '.' or the end. */
static bool vb_receiver_rooted_at(const char *receiver, const char *root) {
    size_t i = 0;
    for (; root[i]; i++) {
        char ca = receiver[i] >= 'A' && receiver[i] <= 'Z' ? receiver[i] - 'A' + 'a' : receiver[i];
        char cb = root[i] >= 'A' && root[i] <= 'Z' ? root[i] - 'A' + 'a' : root[i];
        if (ca != cb) {
            return false;
        }
    }
    return receiver[i] == '\0' || receiver[i] == '.';
}

/* Fill `c` with the receiver's ownership closure; returns the leaf count
 * (0 = nothing usable: no receiver, a call in it, or an unknown root). */
static int vb_receiver_owner_closure(const cbm_registry_t *r, const cbm_gbuf_t *gbuf,
                                     const char *receiver, const char *caller_class,
                                     vb_owner_closure_t *c) {
    memset(c, 0, sizeof(*c));
    c->r = r;
    c->gbuf = gbuf;
    c->bases_complete = true;
    if (!receiver || !receiver[0] || strchr(receiver, '(') != NULL) {
        return 0;
    }
    /* Self receivers: the member belongs to the caller's own class (or its
     * bases — walk from the caller's class). */
    static const char *const self_roots[] = {"me", "myclass", "mybase"};
    for (size_t i = 0; i < sizeof(self_roots) / sizeof(self_roots[0]); i++) {
        if (vb_receiver_rooted_at(receiver, self_roots[i])) {
            if (caller_class) {
                vb_closure_add_leaf(c, caller_class, 0);
                const qn_array_t *arr = cbm_ht_get(r->by_name, caller_class);
                if (arr) {
                    for (int k = 0; k < arr->count; k++) {
                        vb_closure_walk(c, arr->items[k], 0);
                    }
                }
            }
            return c->leaf_count;
        }
    }
    const char *leaf = strrchr(receiver, '.');
    leaf = leaf ? leaf + SKIP_ONE : receiver;
    vb_closure_add_leaf(c, leaf, 0);
    /* A qualified reference through a derived class: the class named like the
     * receiver inherits the candidate's owner. */
    const qn_array_t *arr = cbm_ht_get(r->by_name, leaf);
    if (arr) {
        for (int k = 0; k < arr->count; k++) {
            const char *label = cbm_registry_label_of(r, arr->items[k]);
            if (!label || (strcmp(label, "Class") != 0 && strcmp(label, "Module") != 0 &&
                           strcmp(label, "Interface") != 0)) {
                continue;
            }
            vb_closure_walk(c, arr->items[k], 0);
        }
    }
    return c->leaf_count;
}

static bool vb_closure_owns(const vb_owner_closure_t *c, const char *candidate_qn) {
    for (int i = 0; i < c->leaf_count; i++) {
        if (vb_qn_owns_type(candidate_qn, c->leaves[i])) {
            return true;
        }
    }
    return false;
}

/* The smallest Inherits distance of a closure leaf owning the candidate,
 * or -1 when no leaf owns it. The VB member lookup binds the NEAREST
 * Shadows/Overrides member up the chain: among owned candidates only those
 * at this depth may answer (a nearer same-named member hides the rest). */
static int vb_closure_owns_depth(const vb_owner_closure_t *c, const char *candidate_qn) {
    int best = -1;
    for (int i = 0; i < c->leaf_count; i++) {
        if (vb_qn_owns_type(candidate_qn, c->leaves[i]) && (best < 0 || c->depths[i] < best)) {
            best = c->depths[i];
        }
    }
    return best;
}

/* The declared type's ownership closure for a receiver-typed call: the type
 * leaf plus its Inherits chain from the prebuilt cache, so `Dim d As
 * DerivedHelper` + `d.Run()` reaches a Run declared in BaseHelper. Without
 * the cache (registry tests, one-off tools) it is the declared type leaf
 * alone — the fallback walk needs the graph buffer, which this resolver
 * does not receive. */
static void vb_declared_type_closure(const cbm_registry_t *r, const char *type_leaf,
                                     vb_owner_closure_t *c) {
    memset(c, 0, sizeof(*c));
    c->r = r;
    c->gbuf = NULL;
    c->bases_complete = true;
    vb_closure_add_leaf(c, type_leaf, 0);
    if (!r->vb_base_closures) {
        return;
    }
    const qn_array_t *arr = cbm_ht_get(r->by_name, type_leaf);
    if (!arr) {
        return;
    }
    for (int k = 0; k < arr->count; k++) {
        if (!vb_bc_label_class_like(cbm_registry_label_of(r, arr->items[k]))) {
            continue;
        }
        vb_closure_walk(c, arr->items[k], 0);
    }
}

/* Receiver-type markers written by extraction (extract_calls.c; the
 * CBMVbCallReceiver comment documents the contract). MUST match. */
#define VB_CHAIN_MARK "<chain>"
#define VB_EXTERNAL_MARK "<external>"
#define VB_TYPE_MARK "<type>"
/* The file declares the receiver without a type (`Dim p`, an untyped
 * field): the declaration shadows any module global of the name, so the
 * receiver owns nothing the index could name (review #3402). Member reads
 * only — a call keeps NULL, the same-as-main name match. */
#define VB_UNTYPED_MARK "<untyped>"

/* The declared type a bare receiver names through a module global declared
 * in another file (`p.SourceFile` with `Public p As New Project` in a
 * Module elsewhere): the folded receiver leaf in vb_module_globals. NULL
 * when no module global of that name carries a type (review #3402). */
static const char *vb_module_global_type(const cbm_registry_t *r, const char *receiver) {
    if (!r->vb_module_globals || !receiver || !receiver[0] || strchr(receiver, '(') != NULL) {
        return NULL;
    }
    const char *leaf = strrchr(receiver, '.');
    leaf = leaf ? leaf + SKIP_ONE : receiver;
    char fold[CBM_SZ_512];
    if (!vb_fold(leaf, strlen(leaf), fold, sizeof(fold))) {
        return NULL;
    }
    const char *type = cbm_ht_get(r->vb_module_globals, fold);
    return type && type[0] ? type : NULL;
}

/* The ownership closure of a receiver extraction left untyped: the
 * receiver-as-type walk first; when the receiver names no type, the
 * module-globals index (`p.SourceFile` with `Public p As New Project` in
 * another file's Module) types it instead (review #3402), unless the file
 * declares the receiver without a type (`with_globals` false): that local
 * shadows any module global of the name, and only the walk answers. Returns
 * the leaf count (0 = nothing known of the receiver). */
static int vb_untyped_receiver_closure(const cbm_registry_t *r, const cbm_gbuf_t *gbuf,
                                       const char *receiver, const char *caller_class,
                                       bool with_globals, vb_owner_closure_t *c) {
    int n = vb_receiver_owner_closure(r, gbuf, receiver, caller_class, c);
    if (n <= 0 || !receiver || !with_globals) {
        return n;
    }
    /* vb_receiver_owner_closure adds the receiver's own leaf even when
     * nothing knows it; the walk found a real owner only when the receiver
     * is self-rooted or its leaf names a Class/Module/Interface. */
    static const char *const self_roots[] = {"me", "myclass", "mybase"};
    for (size_t i = 0; i < sizeof(self_roots) / sizeof(self_roots[0]); i++) {
        if (vb_receiver_rooted_at(receiver, self_roots[i])) {
            return n;
        }
    }
    const char *leaf = strrchr(receiver, '.');
    leaf = leaf ? leaf + SKIP_ONE : receiver;
    const qn_array_t *arr = cbm_ht_get(r->by_name, leaf);
    if (arr) {
        for (int k = 0; k < arr->count; k++) {
            const char *label = cbm_registry_label_of(r, arr->items[k]);
            if (label && (strcmp(label, "Class") == 0 || strcmp(label, "Module") == 0 ||
                          strcmp(label, "Interface") == 0)) {
                return n;
            }
        }
    }
    const char *gtype = vb_module_global_type(r, receiver);
    if (!gtype) {
        return n;
    }
    const char *gleaf = strrchr(gtype, '.');
    vb_declared_type_closure(r, gleaf ? gleaf + SKIP_ONE : gtype, c);
    c->gbuf = gbuf; /* the no-cache walk (tests) reads it */
    return c->leaf_count;
}

/* The declared type the chain receiver "<chain>T.M" names: the declared type
 * of member M of T (or of the nearest base declaring it), read from the
 * graph's Field defs (vb_member_types). NULL when the graph holds no such
 * member — the receiver then stays unknown to the instance-member closure. */
static const char *vb_chain_member_type(const cbm_registry_t *r, const char *chain) {
    if (!r->vb_member_types) {
        return NULL;
    }
    const char *body = chain + sizeof(VB_CHAIN_MARK) - 1;
    const char *dot = strrchr(body, '.');
    if (!dot || dot == body || !dot[SKIP_ONE]) {
        return NULL;
    }
    char mfold[CBM_SZ_512];
    if (!vb_fold(dot + SKIP_ONE, strlen(dot + SKIP_ONE), mfold, sizeof(mfold))) {
        return NULL;
    }
    /* The type text may be qualified (`Ns.HelpForm.Doc`): its leaf names the
     * type, as in cbm_registry_resolve_vb_receiver. */
    const char *tleaf = dot;
    while (tleaf > body && tleaf[-1] != '.') {
        tleaf--;
    }
    size_t tllen = (size_t)(dot - tleaf);
    char leaf_buf[VB_BASE_LEAF_LEN];
    if (tllen == 0 || tllen >= sizeof(leaf_buf)) {
        return NULL;
    }
    memcpy(leaf_buf, tleaf, tllen);
    leaf_buf[tllen] = '\0';
    vb_owner_closure_t closure;
    vb_declared_type_closure(r, leaf_buf, &closure);
    for (int i = 0; i < closure.leaf_count; i++) {
        const qn_array_t *arr = cbm_ht_get(r->by_name, closure.leaves[i]);
        if (!arr) {
            continue;
        }
        for (int k = 0; k < arr->count; k++) {
            if (!vb_bc_label_class_like(cbm_registry_label_of(r, arr->items[k]))) {
                continue;
            }
            char key[CBM_SZ_1K];
            int kn = snprintf(key, sizeof(key), "%s|%s", arr->items[k], mfold);
            if (kn <= 0 || (size_t)kn >= sizeof(key)) {
                continue;
            }
            const char *type = cbm_ht_get(r->vb_member_types, key);
            if (type && type[0]) {
                return type;
            }
        }
    }
    return NULL;
}

/* The receiver's leaf names a project type: only then does the extension
 * parameter check have something to test against — a framework hierarchy
 * (TextBox : Control) is unread here, so its receiver fails the check. */
static bool vb_type_known(const cbm_registry_t *r, const char *leaf) {
    const qn_array_t *arr = cbm_ht_get(r->by_name, leaf);
    if (!arr) {
        return false;
    }
    for (int i = 0; i < arr->count; i++) {
        if (vb_bc_label_class_like(cbm_registry_label_of(r, arr->items[i]))) {
            return true;
        }
    }
    return false;
}

/* The effective receiver of a "<type>T" text (a bare `Root.Member` root
 * nothing in the file binds, extract_calls.c): T itself when it names a
 * project type — a static call then, so *is_bare_type stays true and no
 * <Extension()> candidate may answer — else the declared type of a module
 * global named T in another file (`G.ProjectPath` with
 * `Public G As New GlobalClass` in a Module elsewhere; the global IS an
 * instance, so the bare mark clears), else T unchanged, an unknown
 * framework type (review #3402). */
static const char *vb_bare_type_text(const cbm_registry_t *r, const char *receiver_type,
                                     bool *is_bare_type) {
    *is_bare_type = false;
    if (strncmp(receiver_type, VB_TYPE_MARK, sizeof(VB_TYPE_MARK) - 1) != 0) {
        return receiver_type;
    }
    const char *t = receiver_type + sizeof(VB_TYPE_MARK) - 1;
    const char *leaf = strrchr(t, '.');
    leaf = leaf ? leaf + SKIP_ONE : t;
    if (vb_type_known(r, leaf)) {
        *is_bare_type = true;
        return t;
    }
    const char *g = vb_module_global_type(r, leaf);
    if (g) {
        return g;
    }
    *is_bare_type = true;
    return t;
}

static bool vb_closure_names_leaf(const vb_owner_closure_t *c, const char *leaf) {
    for (int i = 0; i < c->leaf_count; i++) {
        if (strcasecmp(c->leaves[i], leaf) == 0) {
            return true;
        }
    }
    return false;
}

/* Whether candidate `i` of a name bucket is in a language a VB.NET caller can
 * call. The bucket holds every language: a VB6 Widget.cls is no VB.NET type,
 * while C# and F# share the .NET family. The same rule as the cross-language
 * veto (cbm_lang_resolution_compatible), which the typed VB.NET steps run
 * after, so they apply it to their own candidates. */
static bool vb_candidate_language_ok(const uint8_t *langs, int i) {
    return !langs || cbm_lang_resolution_compatible(CBM_LANG_VISUALBASIC, (CBMLanguage)langs[i]);
}

#define CONF_VB_EXTENSION 0.55

/* Well-known BCL types whose instance members the index cannot see. A member
 * of the type shadows any same-named <Extension()> in real VB, but the
 * relaxed name match (vb_resolve_extension, name_match_ok) cannot know that
 * (review #3402: `List(Of T).Sort` reached a project's
 * `Sort(Of T)(IEnumerable(Of T))` extension). The table lists the instance
 * members such a call most often names; lower-case, compared
 * case-insensitively. Applies only when the declared type is no project type
 * — a project's own `List` keeps plain extension semantics. */
typedef struct {
    const char *type_leaf;
    const char *const *members;
} vb_bcl_type_t;

static const char *const VB_BCL_LIST_MEMBERS[] = {
    "add",           "addrange",    "asreadonly",    "binarysearch", "capacity",
    "clear",         "contains",    "convertall",    "copyto",       "count",
    "exists",        "find",        "findall",       "findindex",    "findlast",
    "findlastindex", "foreach",     "getenumerator", "getrange",     "indexof",
    "insert",        "insertrange", "item",          "lastindexof",  "remove",
    "removeall",     "removeat",    "removerange",   "reverse",      "sort",
    "toarray",       "trimexcess",  "trueforall",    NULL,
};
static const char *const VB_BCL_DICTIONARY_MEMBERS[] = {
    "add",  "clear", "contains", "containskey", "containsvalue", "count", "getenumerator",
    "item", "keys",  "remove",   "trygetvalue", "values",        NULL,
};
static const char *const VB_BCL_HASHSET_MEMBERS[] = {
    "add",
    "clear",
    "contains",
    "count",
    "exceptwith",
    "getenumerator",
    "intersectwith",
    "ispropersubsetof",
    "ispropersupersetof",
    "issubsetof",
    "issupersetof",
    "overlaps",
    "remove",
    "removewhere",
    "setequals",
    "symmetricexceptwith",
    "trimexcess",
    "unionwith",
    NULL,
};
static const char *const VB_BCL_QUEUE_MEMBERS[] = {
    "clear",         "contains", "copyto",  "count",      "dequeue", "enqueue",
    "getenumerator", "peek",     "toarray", "trimexcess", NULL,
};
static const char *const VB_BCL_STACK_MEMBERS[] = {
    "clear", "contains", "copyto", "count", "getenumerator", "peek", "pop", "push", "toarray", NULL,
};

static const vb_bcl_type_t VB_BCL_TYPES[] = {
    {"List", VB_BCL_LIST_MEMBERS},       {"Dictionary", VB_BCL_DICTIONARY_MEMBERS},
    {"HashSet", VB_BCL_HASHSET_MEMBERS}, {"Queue", VB_BCL_QUEUE_MEMBERS},
    {"Stack", VB_BCL_STACK_MEMBERS},     {NULL, NULL},
};

/* True when `member` names an instance member of the well-known BCL type
 * `type_leaf` (so no extension may answer a call of that name on it). */
static bool vb_bcl_instance_member(const char *type_leaf, const char *member) {
    if (!type_leaf || !member) {
        return false;
    }
    for (const vb_bcl_type_t *t = VB_BCL_TYPES; t->type_leaf; t++) {
        if (strcasecmp(t->type_leaf, type_leaf) != 0) {
            continue;
        }
        for (const char *const *m = t->members; *m; m++) {
            if (strcasecmp(*m, member) == 0) {
                return true;
            }
        }
        return false; /* a tabled type: only its own members shadow */
    }
    return false;
}

/* A receiver-typed VB call no instance member answered may still name a
 * project <Extension()> method (review #3402: staxrip's *Extensions modules
 * — `value.RightLast`, `tbProfileName.SendMessageCue`). The extension's
 * stated first parameter type must be evidenced by the receiver: it sits in
 * the receiver's ownership closure — for a framework type the index does
 * not hold, the closure is the declared type's own leaf, so
 * `Dim value As String` still reaches `RightLast(value As String)`. An
 * unstated parameter type answers only a receiver that names a project
 * type. Without any evidence — an unreadable chain, a bare type name (the
 * caller refuses those outright: a static call is never an extension
 * target), an unknown instance — no edge is better than a guess.
 *
 * name_match_ok lifts the evidence rule for a receiver whose hierarchy the
 * index cannot read: the declared type itself is outside the index
 * (`Double.ToInvariantString`, `List(Of String).Join`) or a stated base is
 * (`form.ScaleClientSize`, the extension taking Control above the stated
 * Form). There the closure can neither prove nor disprove the extension's
 * receiver type, and the name match is mostly right (review #3402 census).
 * The caller refuses the framework members the index cannot see first
 * (vb_bcl_instance_member: `List(Of T).Sort` next to a
 * `Sort(Of T)(IEnumerable(Of T))` extension). */
static cbm_resolution_t vb_resolve_extension(const cbm_registry_t *r, const qn_array_t *arr,
                                             const vb_owner_closure_t *closure, bool receiver_known,
                                             const char *module_qn, bool caller_test,
                                             bool name_match_ok) {
    if (!r->vb_extensions || !arr) {
        return empty_result();
    }
    char *matches[REG_MAX_CANDIDATES];
    uint8_t match_test[REG_MAX_CANDIDATES];
    uint8_t match_lang[REG_MAX_CANDIDATES];
    const uint8_t *flags = qn_test_flags(arr);
    const uint8_t *langs = qn_lang_flags(arr);
    int n = 0;
    for (int i = 0; i < arr->count && n < REG_MAX_CANDIDATES; i++) {
        const char *label = cbm_registry_label_of(r, arr->items[i]);
        if (!label || (strcmp(label, "Method") != 0 && strcmp(label, "Function") != 0)) {
            continue;
        }
        const char *recv = cbm_ht_get(r->vb_extensions, arr->items[i]);
        if (!recv || !vb_candidate_language_ok(langs, i)) {
            continue;
        }
        if (!recv[0]) {
            /* The extension states no receiver type: only a receiver that
             * names a project type — or one whose hierarchy is unreadable —
             * gives the name match any evidence. */
            if (!receiver_known && !name_match_ok) {
                continue;
            }
        } else if (closure && !closure->truncated) {
            const char *rleaf = strrchr(recv, '.');
            rleaf = rleaf ? rleaf + SKIP_ONE : recv;
            /* Readable hierarchy: the stated receiver must be in it. Relaxed
             * (the declared type or a stated base is outside the index): a
             * stated receiver that is a PROJECT type must still be in the
             * closure (no framework type derives from a project type, and
             * the closure holds every project type of the chain), so only a
             * framework receiver type answers by name alone. */
            if ((!name_match_ok || vb_type_known(r, rleaf)) &&
                !vb_closure_names_leaf(closure, rleaf)) {
                continue;
            }
        }
        matches[n] = arr->items[i];
        match_test[n] = flags[i];
        match_lang[n] = langs ? langs[i] : (uint8_t)CBM_LANG_COUNT;
        n++;
    }
    if (n == 0) {
        return empty_result();
    }
    const char *best =
        best_by_import_distance(r, (const char **)matches, match_test, langs ? match_lang : NULL, n,
                                module_qn, caller_test);
    if (!best) {
        return empty_result();
    }
    double conf = candidate_count_penalty(CONF_VB_EXTENSION, n);
    return (cbm_resolution_t){best, "vb_extension", conf, n};
}

cbm_resolution_t cbm_registry_resolve_vb_receiver(const cbm_registry_t *r, const char *callee_name,
                                                  const char *receiver_type, const char *module_qn,
                                                  const char **import_map_vals,
                                                  int import_map_count, bool caller_test) {
    if (!r || !callee_name || !receiver_type || !receiver_type[0]) {
        return empty_result();
    }
    /* Two or more unread hops (System.IO.File.Exists, My.Settings.Save):
     * nothing is known of the receiver, not even that it is an instance,
     * so no candidate answers by name, an <Extension()> one included. A
     * receiver the file declares without a type ("<untyped>") shadows any
     * module global of the name and owns nothing either. */
    if (strcmp(receiver_type, VB_EXTERNAL_MARK) == 0 ||
        strcmp(receiver_type, VB_UNTYPED_MARK) == 0) {
        return empty_result();
    }
    /* The declared type may be qualified (`A.B.Helper`): the leaf names the
     * type, the segments qualify it within the project. */
    const char *leaf = strrchr(receiver_type, '.');
    leaf = leaf ? leaf + SKIP_ONE : receiver_type;
    const qn_array_t *arr = cbm_ht_get(r->by_name, simple_name(callee_name));
    if (!arr || arr->count == 0) {
        return empty_result();
    }
    /* A chain receiver (<chain>T.M, extract_calls.c): the call goes through
     * member M of T, so the receiver's type is M's declared type, read from
     * the graph (Application.Log -> AppLog). An unreadable chain leaves the
     * receiver unknown: no instance bind and no extension guess — nothing
     * evidences the receiver's type (review #3402). */
    if (strncmp(receiver_type, VB_CHAIN_MARK, sizeof(VB_CHAIN_MARK) - 1) == 0) {
        const char *mt = vb_chain_member_type(r, receiver_type);
        if (!mt) {
            return empty_result();
        }
        receiver_type = mt;
        leaf = strrchr(receiver_type, '.');
        leaf = leaf ? leaf + SKIP_ONE : receiver_type;
    }
    /* A bare type-name receiver (<type>T, extract_calls.c): T names a
     * project type — a static call, which no <Extension()> may answer — or
     * T is no project type but a module global of that name declared in
     * another file, and the global's declared type carries the call
     * (review #3402). */
    bool bare_type = false;
    receiver_type = vb_bare_type_text(r, receiver_type, &bare_type);
    leaf = strrchr(receiver_type, '.');
    leaf = leaf ? leaf + SKIP_ONE : receiver_type;
    vb_owner_closure_t closure;
    vb_declared_type_closure(r, leaf, &closure);
    char *matches[REG_MAX_CANDIDATES];
    uint8_t match_test[REG_MAX_CANDIDATES];
    uint8_t match_lang[REG_MAX_CANDIDATES];
    int match_depth[REG_MAX_CANDIDATES];
    const uint8_t *flags = qn_test_flags(arr);
    const uint8_t *langs = qn_lang_flags(arr);
    int n = 0;
    int min_depth = -1;
    for (int i = 0; i < arr->count && n < REG_MAX_CANDIDATES; i++) {
        /* A call only ever targets a routine: same-named Fields/Variables or
         * the type itself must not displace the member. */
        const char *label = cbm_registry_label_of(r, arr->items[i]);
        if (label && strcmp(label, "Method") != 0 && strcmp(label, "Function") != 0) {
            continue;
        }
        if (!vb_candidate_language_ok(langs, i)) {
            continue;
        }
        /* The owner is the NEAREST type in the receiver's Inherits chain
         * declaring the member: a nearer Shadows/Overrides member hides
         * every same-named member further up (verified on a 3E-style
         * collection hierarchy: without the depth filter every MyBase.Add
         * bound the alphabetically-first ancestor's Add — fan-in sinks of
         * 1.3k+ phantom edges — instead of the nearest Shadows Add). A
         * truncated closure fails open, as everywhere else. */
        int depth = closure.truncated ? 0 : vb_closure_owns_depth(&closure, arr->items[i]);
        if (depth < 0) {
            continue;
        }
        matches[n] = arr->items[i];
        match_test[n] = flags[i];
        match_lang[n] = langs ? langs[i] : (uint8_t)CBM_LANG_COUNT;
        match_depth[n] = depth;
        if (min_depth < 0 || depth < min_depth) {
            min_depth = depth;
        }
        n++;
    }
    if (n == 0) {
        /* No instance member of the receiver's type answers: VB then
         * considers extension methods — but a bare type name is a static
         * call, never an extension target (review #3402). The weak
         * name-only pick stays refused either way. */
        if (bare_type) {
            return empty_result();
        }
        /* The evidence rule holds where the hierarchy is readable. Where it
         * is not — the declared type itself is outside the index, or a
         * stated base is — the closure can neither prove nor disprove an
         * extension's receiver type, and the name match is mostly right
         * (review #3402 census: `Double.ToInvariantString`,
         * `form.ScaleClientSize`). A truncated closure fails open the same
         * way. */
        bool known = vb_type_known(r, leaf);
        /* A framework instance member the index cannot see shadows any
         * same-named <Extension()>: `l.Sort()` on `Dim l As List(Of String)`
         * is List.Sort, never a project's Sort extension (review #3402's
         * remaining tradeoff). Only when the declared type is no project
         * type — a project's own List keeps plain extension semantics. */
        if (!known && vb_bcl_instance_member(leaf, simple_name(callee_name))) {
            return empty_result();
        }
        bool name_match_ok = !known || closure.truncated || !closure.bases_complete;
        return vb_resolve_extension(r, arr, &closure, known, module_qn, caller_test, name_match_ok);
    }
    if (!closure.truncated) {
        int w = 0;
        for (int i = 0; i < n; i++) {
            if (match_depth[i] == min_depth) {
                matches[w] = matches[i];
                match_test[w] = match_test[i];
                match_lang[w] = match_lang[i];
                w++;
            }
        }
        n = w;
    }
    const char *best =
        best_by_import_distance(r, (const char **)matches, match_test, langs ? match_lang : NULL, n,
                                module_qn, caller_test);
    if (!best) {
        return empty_result();
    }
    double conf = candidate_count_penalty(CONF_VB_RECEIVER_TYPE, n);
    return (cbm_resolution_t){best, "vb_receiver_type", conf, n};
}

/* The ownership closure of a receiver whose declared type extraction stated
 * (the call side array / CBMVbMemberRef receiver_type): the chain marker
 * resolves through the
 * graph's member types; "<external>", "<untyped>" and an unreadable chain
 * name nothing (0 leaves — the receiver IS typed, or shadows a module
 * global, so nothing may answer by name). */
static int vb_typed_receiver_closure(const cbm_registry_t *r, const char *receiver_type,
                                     vb_owner_closure_t *c) {
    memset(c, 0, sizeof(*c));
    c->r = r;
    c->gbuf = NULL;
    c->bases_complete = true;
    const char *t = receiver_type;
    if (strncmp(t, VB_CHAIN_MARK, sizeof(VB_CHAIN_MARK) - 1) == 0) {
        t = vb_chain_member_type(r, t);
        if (!t) {
            return 0;
        }
    }
    if (strcmp(t, VB_EXTERNAL_MARK) == 0 || strcmp(t, VB_UNTYPED_MARK) == 0 ||
        strchr(t, '(') != NULL) {
        return 0;
    }
    /* A bare type-name receiver (<type>T): T itself, or the declared type
     * of a module global named T in another file (review #3402). A member
     * READ resolves the same through either, so the mark is not kept. */
    bool bare_type = false;
    t = vb_bare_type_text(r, t, &bare_type);
    (void)bare_type;
    const char *leaf = strrchr(t, '.');
    leaf = leaf ? leaf + SKIP_ONE : t;
    vb_declared_type_closure(r, leaf, c);
    return c->leaf_count;
}

bool cbm_vb_receiver_owns_candidate(const cbm_registry_t *r, const cbm_gbuf_t *gbuf,
                                    const char *receiver, const char *receiver_type,
                                    const char *candidate_qn, const char *caller_class) {
    if (!candidate_qn || !candidate_qn[0]) {
        return false;
    }
    /* A candidate in a language VB.NET cannot call (a VB6 module's
     * variable) is owned by no VB.NET receiver. */
    if (!cbm_lang_resolution_compatible(CBM_LANG_VISUALBASIC,
                                        registry_entry_language(r, candidate_qn))) {
        return false;
    }
    vb_owner_closure_t closure;
    bool declared_untyped = receiver_type && strcmp(receiver_type, VB_UNTYPED_MARK) == 0;
    if (receiver_type && receiver_type[0] && !declared_untyped) {
        /* Typed receiver evidence decides ownership directly (review #3402):
         * `npu.ChildDevices` with `Dim npu As X` owns X's members, and an
         * unreadable chain or external receiver owns nothing. */
        if (vb_typed_receiver_closure(r, receiver_type, &closure) == 0) {
            return false;
        }
    } else if (vb_untyped_receiver_closure(r, gbuf, receiver, caller_class, !declared_untyped,
                                           &closure) == 0) {
        return false;
    }
    if (closure.truncated) {
        return true; /* fail open: a partial closure must not suppress */
    }
    return vb_closure_owns(&closure, candidate_qn);
}

#define CONF_VB_RECEIVER_MEMBER 0.85

/* A VB member-access value reference (`RMHomeConst.ADD`, `Me.Cache`): pick
 * the Field/Variable candidate the receiver's ownership closure owns,
 * instead of any same-named Field in the project. The weak name-only pick
 * binds the alphabetically/import-nearest candidate — on a generated-code
 * corpus hundreds of unrelated classes share one constant name, so the pick
 * lands anywhere and the suppression then drops the reference entirely
 * (TZ member-access-resolution A2: `RMHomeConst.ADD` bound nothing). */
cbm_resolution_t cbm_registry_resolve_vb_member_ref(const cbm_registry_t *r, const cbm_gbuf_t *gbuf,
                                                    const char *ref_name, const char *receiver,
                                                    const char *receiver_type,
                                                    const char *caller_class, const char *module_qn,
                                                    const char **import_map_vals,
                                                    int import_map_count, bool caller_test) {
    if (!r || !ref_name || !ref_name[0]) {
        return empty_result();
    }
    vb_owner_closure_t closure;
    /* A receiver the file declares without a type ("<untyped>") is no
     * typed evidence: it takes the untyped walk, minus the module globals
     * its declaration shadows. */
    bool declared_untyped = receiver_type && strcmp(receiver_type, VB_UNTYPED_MARK) == 0;
    if (receiver_type && receiver_type[0] && !declared_untyped) {
        /* The receiver's declared type decides (review #3402: a Field read
         * through a typed receiver, `npu.ChildDevices` with `Dim npu As X`,
         * is a real edge onto X's member). A typed receiver that names
         * nothing owns nothing — refuse, never fall back to the name pick. */
        if (vb_typed_receiver_closure(r, receiver_type, &closure) == 0) {
            return empty_result();
        }
    } else if (vb_untyped_receiver_closure(r, gbuf, receiver, caller_class, !declared_untyped,
                                           &closure) == 0) {
        return empty_result();
    }
    const qn_array_t *arr = cbm_ht_get(r->by_name, simple_name(ref_name));
    if (!arr || arr->count == 0) {
        return empty_result();
    }
    char *matches[REG_MAX_CANDIDATES];
    uint8_t match_test[REG_MAX_CANDIDATES];
    uint8_t match_lang[REG_MAX_CANDIDATES];
    int match_depth[REG_MAX_CANDIDATES];
    const uint8_t *flags = qn_test_flags(arr);
    const uint8_t *langs = qn_lang_flags(arr);
    int n = 0;
    int min_depth = -1;
    for (int i = 0; i < arr->count && n < REG_MAX_CANDIDATES; i++) {
        const char *label = cbm_registry_label_of(r, arr->items[i]);
        if (!label || (strcmp(label, "Field") != 0 && strcmp(label, "Variable") != 0) ||
            !vb_candidate_language_ok(langs, i)) {
            continue;
        }
        /* The nearest owner wins, as for calls (a nearer Shadows member
         * hides the rest). Fail open on a truncated closure: the ownership
         * filter may not drop the true owner, so fall back to the
         * unfiltered name pick. */
        int depth = closure.truncated ? 0 : vb_closure_owns_depth(&closure, arr->items[i]);
        if (depth < 0) {
            continue;
        }
        matches[n] = arr->items[i];
        match_test[n] = flags[i];
        match_lang[n] = langs ? langs[i] : (uint8_t)CBM_LANG_COUNT;
        match_depth[n] = depth;
        if (min_depth < 0 || depth < min_depth) {
            min_depth = depth;
        }
        n++;
    }
    if (n == 0) {
        return empty_result();
    }
    if (!closure.truncated) {
        int w = 0;
        for (int i = 0; i < n; i++) {
            if (match_depth[i] == min_depth) {
                matches[w] = matches[i];
                match_test[w] = match_test[i];
                match_lang[w] = match_lang[i];
                w++;
            }
        }
        n = w;
    }
    const char *best =
        best_by_import_distance(r, (const char **)matches, match_test, langs ? match_lang : NULL, n,
                                module_qn, caller_test);
    if (!best) {
        return empty_result();
    }
    double conf = candidate_count_penalty(CONF_VB_RECEIVER_MEMBER, n);
    return (cbm_resolution_t){best, "vb_receiver_member", conf, n};
}

/* The caller's own class: the segment of `enclosing_func_qn` before its
 * final name (`<module>.<Class>.<method>` → Class). Writes it into `out`;
 * empty when the QN has no class segment. Shared by both reference resolvers
 * (pass_usages.c / pass_parallel.c). */
void cbm_vb_caller_class(const char *enclosing_func_qn, char *out, size_t cap) {
    out[0] = '\0';
    if (!enclosing_func_qn || cap < PAIR_LEN) {
        return;
    }
    const char *last = strrchr(enclosing_func_qn, '.');
    if (!last || last == enclosing_func_qn) {
        return;
    }
    const char *prev = last - SKIP_ONE;
    while (prev > enclosing_func_qn && prev[-SKIP_ONE] != '.') {
        prev--;
    }
    size_t len = (size_t)(last - prev);
    if (len == 0 || len >= cap) {
        return;
    }
    memcpy(out, prev, len);
    out[len] = '\0';
}

/* <module>.<Class>.<member> for a self-rooted VB.NET call. An index.vb names
 * its classes and members without the `index` stem its module QN keeps
 * (lang_scope_len): the whole module QN is tried first, as the same-module
 * step does, then that scope. */
const cbm_gbuf_node_t *cbm_vb_self_member(const cbm_gbuf_t *gb, const char *module_qn,
                                          const char *enclosing_func_qn, const char *callee_name) {
    char caller_class[CBM_SZ_256];
    cbm_vb_caller_class(enclosing_func_qn, caller_class, sizeof(caller_class));
    if (!gb || !module_qn || !callee_name || !caller_class[0]) {
        return NULL;
    }
    const char *leaf = strrchr(callee_name, '.');
    leaf = leaf ? leaf + SKIP_ONE : callee_name;
    size_t whole = strlen(module_qn);
    size_t scope = lang_scope_len(module_qn, CBM_LANG_VISUALBASIC);
    char self_qn[CBM_SZ_512];
    snprintf(self_qn, sizeof(self_qn), "%s.%s.%s", module_qn, caller_class, leaf);
    const cbm_gbuf_node_t *node = cbm_gbuf_find_by_qn(gb, self_qn);
    if (!node && scope > 0 && scope < whole) {
        snprintf(self_qn, sizeof(self_qn), "%.*s.%s.%s", (int)scope, module_qn, caller_class, leaf);
        node = cbm_gbuf_find_by_qn(gb, self_qn);
    }
    return node;
}

/* ── Class-qualified route handlers (PHP, #1146) ─────────────────── */

/* Method QNs are path-based: <project>.<dirs>.<file stem>.<Class>.<method>.
 * A PHP class is named by its namespace instead, so a "Ns\\Class::method"
 * handler is placed on a QN by what places the class file itself. */
#define CONF_PSR4_MEMBER 0.95
#define CONF_NAMESPACE_PATH_MEMBER 0.90

static bool seg_eq_nocase(const char *a, size_t alen, const char *b, size_t blen) {
    if (alen != blen) {
        return false;
    }
    for (size_t i = 0; i < alen; i++) {
        char ca = (char)((a[i] >= 'A' && a[i] <= 'Z') ? a[i] - 'A' + 'a' : a[i]);
        char cb = (char)((b[i] >= 'A' && b[i] <= 'Z') ? b[i] - 'A' + 'a' : b[i]);
        if (ca != cb) {
            return false;
        }
    }
    return true;
}

/* Does qn end with ".<cls>.<member>"? Returns the offset of that tail or -1. */
static int qn_class_member_tail(const char *qn, const char *cls, size_t cls_len,
                                const char *member) {
    size_t qlen = strlen(qn);
    size_t mlen = strlen(member);
    if (qlen < cls_len + mlen + PAIR_LEN) {
        return CBM_NOT_FOUND;
    }
    const char *m = qn + qlen - mlen;
    const char *c = m - SKIP_ONE - cls_len;
    if (strcmp(m, member) != 0 || m[-SKIP_ONE] != '.' || strncmp(c, cls, cls_len) != 0 ||
        c[-SKIP_ONE] != '.') {
        return CBM_NOT_FOUND;
    }
    return (int)(c - SKIP_ONE - qn);
}

/* PSR-4: the class file Composer's autoloader loads for the FQN, the class it
 * defines, and that class's member — through the PSR-4 import resolver
 * (cbm_pipeline_psr4_member_qn), so a root whose folder does not mirror its
 * namespace (Acme\\Blog\\ -> packages/blog/src) places the class as well.
 * Returns its tri-state outcome; *out_qn is the member QN when RESOLVED. */
static cbm_psr4_member_t psr4_member_qn(const cbm_gbuf_t *gbuf, const char *fqn, size_t fqn_len,
                                        const char *member, const char **out_qn) {
    char cls_fqn[CBM_SZ_512];
    *out_qn = NULL;
    if (!gbuf || fqn_len >= sizeof(cls_fqn)) {
        return CBM_PSR4_MEMBER_NOT_COVERED;
    }
    memcpy(cls_fqn, fqn, fqn_len);
    cls_fqn[fqn_len] = '\0';
    return cbm_pipeline_psr4_member_qn(gbuf, cls_fqn, member, out_qn);
}

/* Do the directory segments of qn (between the project root segment and the
 * file stem, i.e. before offset tail = ".<Class>.<member>") end with every
 * segment of the namespace fqn[0, ns_len)? Case-insensitive: App\\Http is
 * conventionally app/Http. An empty namespace is trivially aligned. */
static bool namespace_matches_dirs(const char *qn, int tail, const char *fqn, size_t ns_len) {
    const char *root_dot = strchr(qn, '.');
    const char *stem_end = qn + tail;
    if (!root_dot || stem_end <= root_dot) {
        return false;
    }
    const char *dir_end = stem_end - SKIP_ONE; /* back over the file stem */
    while (*dir_end != '.') {
        dir_end--;
    }
    size_t ns_end = ns_len;
    while (ns_end > 0) {
        size_t ns_start = ns_end;
        while (ns_start > 0 && fqn[ns_start - SKIP_ONE] != '\\') {
            ns_start--;
        }
        if (dir_end <= root_dot) {
            return false; /* more namespace segments than directories */
        }
        const char *dir_start = dir_end;
        while (dir_start[-SKIP_ONE] != '.') {
            dir_start--;
        }
        if (!seg_eq_nocase(fqn + ns_start, ns_end - ns_start, dir_start,
                           (size_t)(dir_end - dir_start))) {
            return false;
        }
        dir_end = dir_start - SKIP_ONE;
        ns_end = ns_start > 0 ? ns_start - SKIP_ONE : 0;
    }
    return true;
}

/* Namespace/path alignment: the one "<Class>.<member>" candidate that sits
 * where its namespace says. NULL when none or several do. */
static const char *aligned_member_qn(const cbm_registry_t *r, const char *fqn, size_t ns_len,
                                     const char *cls, size_t cls_len, const char *member) {
    const qn_array_t *arr = cbm_ht_get(r->by_name, member);
    const char *match = NULL;
    for (int i = 0; arr && i < arr->count; i++) {
        const char *qn = arr->items[i];
        int tail = qn_class_member_tail(qn, cls, cls_len, member);
        if (tail == CBM_NOT_FOUND || !namespace_matches_dirs(qn, tail, fqn, ns_len)) {
            continue;
        }
        if (match) {
            return NULL; /* ambiguous */
        }
        match = qn;
    }
    return match;
}

static const char *rust_strip_rel_keywords(const char *ref, bool *had_kw) {
    if (had_kw) {
        *had_kw = false;
    }
    const char *p = ref;
    while (p) {
        if (strncmp(p, "crate::", 7) == 0) {
            p += 7;
        } else if (strncmp(p, "self::", 6) == 0) {
            p += 6;
        } else if (strncmp(p, "super::", 7) == 0) {
            p += 7;
        } else {
            break;
        }
        if (had_kw) {
            *had_kw = true;
        }
    }
    return p;
}

static bool rust_seg_eq(const char *a, size_t alen, const char *b, size_t blen) {
    if (alen == 0 || alen != blen) {
        return false;
    }
    for (size_t i = 0; i < alen; i++) {
        char ca = a[i] == '-' ? '_' : a[i];
        char cb = b[i] == '-' ? '_' : b[i];
        if (ca != cb) {
            return false;
        }
    }
    return true;
}

/* Every `::`-separated qualifier before the leaf of `qualified_ref` must match
 * an ancestry segment of `candidate_qn` in order (treating `-` and `_` alike so
 * crate names match directory/package names). Prevents an external crate path
 * such as `axum_extra::handler::ping` from falling back to a bare-name match on
 * a project `ping`. */
static bool rust_qualifiers_match_qn(const char *qualified_ref, const char *candidate_qn) {
    if (!qualified_ref || !candidate_qn) {
        return false;
    }
    const char *qn_last = strrchr(candidate_qn, '.');
    if (!qn_last || qn_last == candidate_qn) {
        return false;
    }
    const char *anc = candidate_qn;
    const char *seg = qualified_ref;
    for (;;) {
        const char *next_colons = strstr(seg, "::");
        if (!next_colons) {
            return true;
        }
        size_t slen = (size_t)(next_colons - seg);
        bool matched = false;
        while (anc < qn_last) {
            const char *dot = strchr(anc, '.');
            if (!dot || dot > qn_last) {
                dot = qn_last;
            }
            size_t alen = (size_t)(dot - anc);
            anc = dot < qn_last ? dot + SKIP_ONE : qn_last;
            if (rust_seg_eq(seg, slen, dot - alen, alen)) {
                matched = true;
                break;
            }
        }
        if (!matched) {
            return false;
        }
        seg = next_colons + PAIR_LEN;
    }
}

cbm_resolution_t cbm_registry_resolve_handler(const cbm_registry_t *r, const char *handler_ref,
                                              const char *module_qn, const char **import_map_keys,
                                              const char **import_map_vals, int import_map_count,
                                              const cbm_gbuf_t *gbuf, CBMLanguage lang) {
    if (!r || !handler_ref || !handler_ref[0]) {
        return empty_result();
    }
    if (lang == CBM_LANG_RUST && strstr(handler_ref, "::") != NULL) {
        const char *trimmed = rust_strip_rel_keywords(handler_ref, NULL);
        cbm_resolution_t res = cbm_registry_resolve_lang(r, trimmed, module_qn, import_map_keys,
                                                         import_map_vals, import_map_count, lang);
        if (!res.qualified_name || !res.qualified_name[0]) {
            return empty_result();
        }
        if (strstr(trimmed, "::") != NULL && res.strategy &&
            strcmp(res.strategy, "import_map") != 0 &&
            strcmp(res.strategy, "import_map_suffix") != 0 &&
            strcmp(res.strategy, "same_module") != 0 &&
            !rust_qualifiers_match_qn(trimmed, res.qualified_name)) {
            return empty_result();
        }
        return res;
    }
    const char *sep = lang == CBM_LANG_PHP ? strstr(handler_ref, "::") : NULL;
    if (!sep) {
        return cbm_registry_resolve_lang(r, handler_ref, module_qn, import_map_keys,
                                         import_map_vals, import_map_count, lang);
    }
    const char *member = sep + PAIR_LEN;
    size_t fqn_len = (size_t)(sep - handler_ref);
    size_t ns_len = fqn_len;
    while (ns_len > 0 && handler_ref[ns_len - SKIP_ONE] != '\\') {
        ns_len--;
    }
    const char *cls = handler_ref + ns_len;
    size_t cls_len = fqn_len - ns_len;
    ns_len = ns_len > 0 ? ns_len - SKIP_ONE : 0; /* drop the separator before the class */
    if (cls_len == 0 || !member[0]) {
        return empty_result();
    }
    const char *qn = NULL;
    switch (psr4_member_qn(gbuf, handler_ref, fqn_len, member, &qn)) {
    case CBM_PSR4_MEMBER_RESOLVED:
        return (cbm_resolution_t){qn, "php_psr4", CONF_PSR4_MEMBER, REG_RESOLVED};
    case CBM_PSR4_MEMBER_UNRESOLVED:
        /* A covered class lives where PSR-4 says or nowhere; a namespace-
         * mirroring folder elsewhere would be a guessed edge (#1186). */
        return empty_result();
    case CBM_PSR4_MEMBER_NOT_COVERED:
        break;
    }
    qn = aligned_member_qn(r, handler_ref, ns_len, cls, cls_len, member);
    if (qn) {
        return (cbm_resolution_t){qn, "php_namespace_path", CONF_NAMESPACE_PATH_MEMBER,
                                  REG_RESOLVED};
    }
    return empty_result();
}

static bool route_key_in_import_map(const char *name, size_t len, const char **keys, int count) {
    if (!name || len == 0 || !keys || count <= 0) {
        return false;
    }
    for (int i = 0; i < count; i++) {
        if (keys[i] && strlen(keys[i]) == len && strncmp(keys[i], name, len) == 0) {
            return true;
        }
    }
    return false;
}

static bool go_version_suffix_seg(const char *s, size_t len) {
    if (len < PAIR_LEN || s[0] != 'v' || s[1] < '2' || s[1] > '9') {
        return false;
    }
    for (size_t i = PAIR_LEN; i < len; i++) {
        if (s[i] < '0' || s[i] > '9') {
            return false;
        }
    }
    return true;
}

static bool go_is_external_import_pkg(const char *name, size_t len, const CBMFileResult *fr,
                                      const char **import_keys, int import_count) {
    if (!name || len == 0 || !fr || route_key_in_import_map(name, len, import_keys, import_count)) {
        return false;
    }
    for (int i = 0; i < fr->imports.count; i++) {
        const CBMImport *imp = &fr->imports.items[i];
        if (imp->local_name && strcmp(imp->local_name, ".") != 0 &&
            strcmp(imp->local_name, "_") != 0 && strlen(imp->local_name) == len &&
            strncmp(imp->local_name, name, len) == 0) {
            return true;
        }
        if (imp->module_path) {
            const char *last = strrchr(imp->module_path, '/');
            if (last && go_version_suffix_seg(last + SKIP_ONE, strlen(last + SKIP_ONE))) {
                const char *prev = last;
                while (prev > imp->module_path && prev[-SKIP_ONE] != '/') {
                    prev--;
                }
                if ((size_t)(last - prev) == len && strncmp(prev, name, len) == 0) {
                    return true;
                }
            }
        }
    }
    return false;
}

static bool rust_is_project_crate(const char *name, size_t len, const char *project_name) {
    if (!name || len == 0 || len >= CBM_SZ_256) {
        return false;
    }
    if (project_name && rust_seg_eq(name, len, project_name, strlen(project_name))) {
        return true;
    }
    CBMHashTable *pkgmap = cbm_pipeline_get_pkgmap();
    if (!pkgmap) {
        return false;
    }
    char buf[CBM_SZ_256];
    memcpy(buf, name, len);
    buf[len] = '\0';
    if (cbm_ht_get(pkgmap, buf) != NULL) {
        return true;
    }
    for (size_t i = 0; i < len; i++) {
        if (buf[i] == '_') {
            buf[i] = '-';
        }
    }
    return cbm_ht_get(pkgmap, buf) != NULL;
}

static bool rust_qn_under_child_module(const char *qn, const char *module_qn,
                                       const char *enclosing_qn, const char *head, size_t hlen) {
    if (!qn || !module_qn || !head || hlen == 0) {
        return false;
    }
    static const char *const root_tails[] = {".main", ".lib", ".mod"};
    size_t base_len = strlen(module_qn);
    for (size_t i = 0; i < sizeof(root_tails) / sizeof(root_tails[0]); i++) {
        size_t tlen = strlen(root_tails[i]);
        if (base_len > tlen && strcmp(module_qn + base_len - tlen, root_tails[i]) == 0) {
            base_len -= tlen;
            break;
        }
    }
    const char *prefixes[2] = {module_qn, enclosing_qn};
    size_t lens[2] = {strlen(module_qn), enclosing_qn ? strlen(enclosing_qn) : 0};
    /* Check `<base_qn>.<head>.` first (file child module of main.rs/lib.rs/mod.rs). */
    if (strncmp(qn, module_qn, base_len) == 0 && qn[base_len] == '.' &&
        rust_seg_eq(qn + base_len + SKIP_ONE, hlen, head, hlen) &&
        qn[base_len + SKIP_ONE + hlen] == '.') {
        return true;
    }
    /* Check `<module_qn>.<head>.` and inline module prefixes up to `enclosing_qn`. */
    for (int p = 0; p < 2; p++) {
        if (!prefixes[p] || lens[p] == 0) {
            continue;
        }
        size_t plen = lens[p];
        while (plen >= base_len) {
            if (strncmp(qn, prefixes[p], plen) == 0 && qn[plen] == '.' &&
                rust_seg_eq(qn + plen + SKIP_ONE, hlen, head, hlen) &&
                qn[plen + SKIP_ONE + hlen] == '.') {
                return true;
            }
            if (plen == base_len) {
                break;
            }
            while (plen > base_len && prefixes[p][plen - SKIP_ONE] != '.') {
                plen--;
            }
            if (plen > base_len && prefixes[p][plen - SKIP_ONE] == '.') {
                plen--;
            }
        }
    }
    return false;
}

static bool rust_prepare_route_handler_ref(const char *handler_ref, const char *project_name,
                                           const CBMFileResult *fr, const char **import_keys,
                                           int import_count, const char **out_ref,
                                           bool *out_need_child_check, const char **out_head,
                                           size_t *out_hlen) {
    *out_ref = handler_ref;
    *out_need_child_check = false;
    *out_head = NULL;
    *out_hlen = 0;
    bool global = strncmp(handler_ref, "::", PAIR_LEN) == 0;
    const char *p = global ? handler_ref + PAIR_LEN : handler_ref;
    bool had_kw = false;
    if (!global) {
        const char *after_kw = rust_strip_rel_keywords(p, &had_kw);
        if (had_kw) {
            *out_ref = after_kw;
            return true;
        }
    }
    const char *colons = strstr(p, "::");
    if (!colons) {
        *out_ref = p;
        return !global;
    }
    size_t rlen = (size_t)(colons - p);
    if (rlen == 0) {
        return false;
    }
    if (rust_is_project_crate(p, rlen, project_name)) {
        *out_ref = colons + PAIR_LEN;
        return true;
    }
    if (global) {
        return false; /* `::ext_crate::...` not matching any project crate */
    }
    if (route_key_in_import_map(p, rlen, import_keys, import_count)) {
        *out_ref = p;
        return true;
    }
    if (fr) {
        for (int i = 0; i < fr->imports.count; i++) {
            const CBMImport *imp = &fr->imports.items[i];
            if (imp->local_name && strlen(imp->local_name) == rlen &&
                strncmp(imp->local_name, p, rlen) == 0) {
                return false; /* explicitly imported external root */
            }
        }
    }
    *out_ref = p;
    *out_need_child_check = true;
    *out_head = p;
    *out_hlen = rlen;
    return true;
}

static bool go_same_pkg_dir(const char *path_a, const char *path_b) {
    if (!path_a || !path_b) {
        return false;
    }
    const char *sa = strrchr(path_a, '/');
    const char *sb = strrchr(path_b, '/');
    size_t la = sa ? (size_t)(sa - path_a) : 0;
    size_t lb = sb ? (size_t)(sb - path_b) : 0;
    return la == lb && (la == 0 || strncmp(path_a, path_b, la) == 0);
}

static const cbm_gbuf_node_t *go_unique_pkg_callable(const cbm_registry_t *r,
                                                     const cbm_gbuf_t *gbuf, const char *name,
                                                     const char *rel_path, const char *want_label) {
    if (!r || !gbuf || !name || !name[0] || !rel_path || !want_label) {
        return NULL;
    }
    const qn_array_t *arr = cbm_ht_get(r->by_name, name);
    const cbm_gbuf_node_t *found = NULL;
    for (int i = 0; arr && i < arr->count; i++) {
        const cbm_gbuf_node_t *node = cbm_gbuf_find_by_qn(gbuf, arr->items[i]);
        if (!node || !node->label || strcmp(node->label, want_label) != 0 ||
            !go_same_pkg_dir(node->file_path, rel_path)) {
            continue;
        }
        if (found && found->id != node->id) {
            return NULL;
        }
        found = node;
    }
    return found;
}

static bool go_props_has_param_name(const cbm_gbuf_node_t *node, const char *ident) {
    if (!node || !node->properties_json || !ident || !ident[0]) {
        return false;
    }
    yyjson_doc *doc = yyjson_read(node->properties_json, strlen(node->properties_json), 0);
    if (!doc) {
        return false;
    }
    bool hit = false;
    yyjson_val *arr = yyjson_obj_get(yyjson_doc_get_root(doc), "param_names");
    if (yyjson_is_arr(arr)) {
        size_t idx = 0;
        size_t max = 0;
        yyjson_val *val = NULL;
        yyjson_arr_foreach(arr, idx, max, val) {
            const char *s = yyjson_get_str(val);
            if (s && strcmp(s, ident) == 0) {
                hit = true;
                break;
            }
        }
    }
    yyjson_doc_free(doc);
    return hit;
}

/* The top-level comma-separated item of `list` at `index`, trimmed; false when
 * there is none. Brackets and string literals are skipped as a whole. */
static bool go_list_item(const char *list, size_t len, int index, const char **out,
                         size_t *out_len) {
    int depth = 0;
    char quote = 0;
    size_t start = 0;
    for (size_t i = 0; i <= len; i++) {
        char c = i < len ? list[i] : ',';
        if (quote && i < len) {
            if (c == '\\' && quote != '`') {
                i++;
            } else if (c == quote) {
                quote = 0;
            }
            continue;
        }
        if (c == '"' || c == '`' || c == '\'') {
            quote = c;
        } else if (c == '(' || c == '[' || c == '{') {
            depth++;
        } else if (c == ')' || c == ']' || c == '}') {
            depth--;
        } else if (c == ',' && (depth == 0 || i == len)) {
            if (index-- == 0) {
                size_t end = i;
                while (start < end && ascii_is_space(list[start])) {
                    start++;
                }
                while (end > start && ascii_is_space(list[end - SKIP_ONE])) {
                    end--;
                }
                *out = list + start;
                *out_len = end - start;
                return end > start;
            }
            start = i + SKIP_ONE;
        }
    }
    return false;
}

/* The position of the one net/http handler among a Go function's parameters, -1
 * when it has none, -2 when it has several. */
static int go_handler_param_index(const cbm_gbuf_node_t *node) {
    enum { GO_NO_HANDLER = -1, GO_MANY_HANDLERS = -2 };
    if (!node || !node->properties_json) {
        return GO_NO_HANDLER;
    }
    yyjson_doc *doc = yyjson_read(node->properties_json, strlen(node->properties_json), 0);
    if (!doc) {
        return GO_NO_HANDLER;
    }
    int found = GO_NO_HANDLER;
    const char *sig = yyjson_get_str(yyjson_obj_get(yyjson_doc_get_root(doc), "signature"));
    size_t len = sig ? strlen(sig) : 0;
    if (len > PAIR_LEN && sig[0] == '(' && sig[len - SKIP_ONE] == ')') {
        const char *item = NULL;
        size_t item_len = 0;
        for (int i = 0; go_list_item(sig + SKIP_ONE, len - PAIR_LEN, i, &item, &item_len); i++) {
            const char *type = memchr(item, ' ', item_len);
            size_t type_len = type ? item_len - (size_t)(type - item) - SKIP_ONE : 0;
            type = type ? type + SKIP_ONE : item;
            bool handler = (type_len == strlen("http.Handler") &&
                            memcmp(type, "http.Handler", type_len) == 0) ||
                           (type_len == strlen("http.HandlerFunc") &&
                            memcmp(type, "http.HandlerFunc", type_len) == 0);
            if (handler) {
                /* `a, b http.Handler`: the item before has no type of its own */
                const char *prev = NULL;
                size_t prev_len = 0;
                bool shared =
                    i > 0 &&
                    go_list_item(sig + SKIP_ONE, len - PAIR_LEN, i - SKIP_ONE, &prev, &prev_len) &&
                    !memchr(prev, ' ', prev_len);
                found = found == GO_NO_HANDLER && !shared ? i : GO_MANY_HANDLERS;
            }
        }
    }
    yyjson_doc_free(doc);
    return found;
}

static bool go_node_takes_handler_param(const cbm_gbuf_node_t *node) {
    if (!node || !node->properties_json) {
        return false;
    }
    yyjson_doc *doc = yyjson_read(node->properties_json, strlen(node->properties_json), 0);
    if (!doc) {
        return false;
    }
    bool wrapper = false;
    yyjson_val *arr = yyjson_obj_get(yyjson_doc_get_root(doc), "param_types");
    if (yyjson_is_arr(arr) && yyjson_arr_size(arr) == SKIP_ONE) {
        const char *pt = yyjson_get_str(yyjson_arr_get_first(arr));
        if (pt && (strstr(pt, "Handler") != NULL || strncmp(pt, "func(", 5) == 0)) {
            wrapper = true;
        }
    }
    yyjson_doc_free(doc);
    return wrapper || go_handler_param_index(node) != -1;
}

static bool go_is_ident_or_selector(const char *s, size_t len) {
    if (!s || len == 0 || (s[0] >= '0' && s[0] <= '9') || s[0] == '.' || s[len - SKIP_ONE] == '.') {
        return false;
    }
    for (size_t i = 0; i < len; i++) {
        char c = s[i];
        bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
                  c == '_' || c == '.';
        if (!ok || (c == '.' && i > 0 && s[i - SKIP_ONE] == '.')) {
            return false;
        }
    }
    return true;
}

static const cbm_gbuf_node_t *go_resolve_call_outer(
    const cbm_registry_t *r, const cbm_gbuf_t *gbuf, const char *project_name, const char *rel_path,
    const cbm_gbuf_node_t *source_node, const CBMCall *route_call, const char *callee_ref,
    const CBMFileResult *fr, const char **import_keys, const char **import_vals, int import_count) {
    const char *dot = strchr(callee_ref, '.');
    if (dot && go_is_external_import_pkg(callee_ref, (size_t)(dot - callee_ref), fr, import_keys,
                                         import_count)) {
        return NULL;
    }
    if (fr && route_call) {
        for (int i = 0; i < fr->calls.count; i++) {
            const CBMCall *ic = &fr->calls.items[i];
            if (ic == route_call || ic->site_start_byte < route_call->site_start_byte ||
                ic->site_end_byte > route_call->site_end_byte || !ic->callee_name ||
                strcmp(ic->callee_name, callee_ref) != 0) {
                continue;
            }
            const CBMResolvedCall *lsp =
                cbm_pipeline_find_lsp_resolution(&fr->resolved_calls, ic, false);
            if (lsp && lsp->callee_qn) {
                const cbm_gbuf_node_t *n =
                    cbm_pipeline_lsp_target_node(gbuf, project_name, lsp->callee_qn, false);
                if (n) {
                    return n;
                }
            }
        }
    }
    if (dot) {
        if (strchr(dot + SKIP_ONE, '.') != NULL) {
            return NULL;
        }
        char pkg[CBM_SZ_256];
        size_t plen = (size_t)(dot - callee_ref);
        if (plen == 0 || plen >= sizeof(pkg)) {
            return NULL;
        }
        memcpy(pkg, callee_ref, plen);
        pkg[plen] = '\0';
        cbm_resolution_t res =
            resolve_import_map(r, pkg, dot + SKIP_ONE, import_keys, import_vals, import_count);
        if (res.qualified_name && res.qualified_name[0]) {
            const cbm_gbuf_node_t *n = cbm_gbuf_find_by_qn(gbuf, res.qualified_name);
            if (n && n->label && strcmp(n->label, "Function") == 0) {
                return n;
            }
        }
        return NULL;
    }
    if (go_props_has_param_name(source_node, callee_ref)) {
        return NULL;
    }
    return go_unique_pkg_callable(r, gbuf, callee_ref, rel_path, "Function");
}

static const cbm_gbuf_node_t *go_resolve_wrapped_ref(
    const cbm_registry_t *r, const cbm_gbuf_t *gbuf, const char *rel_path,
    const cbm_gbuf_node_t *source_node, const char *outer_callee, const cbm_gbuf_node_t *outer_node,
    const char *inner, const CBMFileResult *fr, const char **import_keys, const char **import_vals,
    int import_count, bool *out_abstain) {
    const char *first_dot = strchr(inner, '.');
    if (!first_dot) {
        if (go_props_has_param_name(source_node, inner)) {
            return NULL;
        }
        return go_unique_pkg_callable(r, gbuf, inner, rel_path, "Function");
    }
    size_t root_len = (size_t)(first_dot - inner);
    if (go_is_external_import_pkg(inner, root_len, fr, import_keys, import_count)) {
        *out_abstain = true;
        return NULL;
    }
    const char *last_dot = strrchr(inner, '.');
    const char *member = last_dot + SKIP_ONE;
    if (first_dot == last_dot &&
        route_key_in_import_map(inner, root_len, import_keys, import_count)) {
        char pkg[CBM_SZ_256];
        if (root_len < sizeof(pkg)) {
            memcpy(pkg, inner, root_len);
            pkg[root_len] = '\0';
            cbm_resolution_t res =
                resolve_import_map(r, pkg, member, import_keys, import_vals, import_count);
            const cbm_gbuf_node_t *n =
                res.qualified_name ? cbm_gbuf_find_by_qn(gbuf, res.qualified_name) : NULL;
            if (n && n->label && strcmp(n->label, "Function") == 0) {
                return n;
            }
        }
        return NULL;
    }
    size_t recv_len = (size_t)(last_dot - inner);
    if (outer_node && outer_node->qualified_name && outer_callee &&
        strncmp(outer_callee, inner, recv_len) == 0 && outer_callee[recv_len] == '.') {
        const char *oqn_dot = strrchr(outer_node->qualified_name, '.');
        if (oqn_dot) {
            char sibling_qn[CBM_SZ_1K];
            int n = snprintf(sibling_qn, sizeof(sibling_qn), "%.*s.%s",
                             (int)(oqn_dot - outer_node->qualified_name),
                             outer_node->qualified_name, member);
            if (n > 0 && (size_t)n < sizeof(sibling_qn)) {
                /* A composed QN is a name guess: a typed-only node is absent
                 * here, so the package fallback below decides as on a graph
                 * without it (cbm_registry_add_typed_only). */
                const cbm_gbuf_node_t *sib = cbm_gbuf_find_named_by_qn(gbuf, sibling_qn);
                if (sib && sib->label && strcmp(sib->label, "Method") == 0) {
                    return sib;
                }
            }
        }
    }
    return go_unique_pkg_callable(r, gbuf, member, rel_path, "Method");
}

/* The function or method the type resolver found for `ref` (`list`, `api.List`)
 * inside `route_call`; NULL when it found none or several. A field, a constant
 * or a variable holding a handler is none. */
static const cbm_gbuf_node_t *go_exact_handler_ref(const cbm_gbuf_t *gbuf, const char *project_name,
                                                   const CBMCall *route_call, const char *ref,
                                                   const CBMFileResult *fr) {
    const char *dot = strrchr(ref, '.');
    const char *leaf = dot ? dot + SKIP_ONE : ref;
    const cbm_gbuf_node_t *found = NULL;
    for (int i = 0; fr && i < fr->resolved_calls.count; i++) {
        const CBMResolvedCall *row = &fr->resolved_calls.items[i];
        if (row->kind != CBM_RESOLVED_CALL_REFERENCE || !row->callee_qn ||
            row->confidence < CBM_LSP_CONFIDENCE_FLOOR ||
            row->site_start_byte < route_call->site_start_byte ||
            row->site_end_byte > route_call->site_end_byte) {
            continue;
        }
        const char *end = strrchr(row->callee_qn, '.');
        if (strcmp(end ? end + SKIP_ONE : row->callee_qn, leaf) != 0) {
            continue;
        }
        const cbm_gbuf_node_t *node =
            cbm_pipeline_lsp_target_node(gbuf, project_name, row->callee_qn, false);
        if (!node || !node->label ||
            (strcmp(node->label, "Function") != 0 && strcmp(node->label, "Method") != 0)) {
            continue;
        }
        if (found && found->id != node->id) {
            return NULL;
        }
        found = node;
    }
    return found;
}

bool cbm_go_type_holds_handler(const char *type) {
    return strcmp(type, "http.Handler") == 0 || strcmp(type, "http.HandlerFunc") == 0 ||
           (strncmp(type, "func(", strlen("func(")) == 0 && strstr(type, "http.ResponseWriter"));
}

static bool go_field_holds_handler(const cbm_gbuf_node_t *node) {
    if (!node->label || strcmp(node->label, "Field") != 0 || !node->properties_json) {
        return false;
    }
    yyjson_doc *doc = yyjson_read(node->properties_json, strlen(node->properties_json), 0);
    const char *type = yyjson_get_str(yyjson_obj_get(yyjson_doc_get_root(doc), "return_type"));
    bool holds = type && cbm_go_type_holds_handler(type);
    yyjson_doc_free(doc);
    return holds;
}

/* `s.InfoHandler`, a struct field that holds the handler: no one function, but
 * the field is what the project registers. The one field of that name whose
 * declared type is a handler, else NULL. */
static const cbm_gbuf_node_t *go_handler_field(const cbm_gbuf_t *gbuf, const char *ref) {
    const cbm_gbuf_node_t **nodes = NULL;
    const cbm_gbuf_node_t *found = NULL;
    int count = 0;
    if (cbm_gbuf_find_by_name(gbuf, strrchr(ref, '.') + SKIP_ONE, &nodes, &count) != 0) {
        return NULL;
    }
    for (int i = 0; i < count; i++) {
        if (!go_field_holds_handler(nodes[i])) {
            continue;
        }
        if (found) {
            return NULL;
        }
        found = nodes[i];
    }
    return found;
}

/* `http.HandlerFunc(f)` converts f to a handler: no wrapper, the handler is f. */
static const char GO_HANDLER_CONVERSION[] = "http.HandlerFunc";

static const cbm_gbuf_node_t *go_resolve_call_handler(
    const cbm_registry_t *r, const cbm_gbuf_t *gbuf, const char *project_name, const char *rel_path,
    const cbm_gbuf_node_t *source_node, const CBMCall *call, const char *handler_ref,
    const CBMFileResult *fr, const char **import_keys, const char **import_vals, int import_count) {
    const cbm_gbuf_node_t *outer_node =
        go_resolve_call_outer(r, gbuf, project_name, rel_path, source_node, call, handler_ref, fr,
                              import_keys, import_vals, import_count);

    /* Inspect the call's argument text (`api.ready(api.searchLabelNames)`,
     * `withAuth(h)`): peel up to 4 nested 1-arg calls to check for a wrapped
     * handler reference or an external inner call. */
    const char *expr = call->args[call->arg_count - SKIP_ONE].expr;
    const char *cur = expr;
    size_t cur_len = strlen(expr);
    char cur_callee[CBM_SZ_256];
    snprintf(cur_callee, sizeof(cur_callee), "%s", handler_ref);
    enum { GO_MAX_WRAP_DEPTH = 4 };
    const cbm_gbuf_node_t *level_node = outer_node;
    const cbm_gbuf_node_t *made_by = NULL; /* factory under wrappers: `withAuth(newCart(d))` */
    bool wrapped_only = true;              /* every level so far takes a handler */
    for (int depth = 0; depth < GO_MAX_WRAP_DEPTH; depth++) {
        while (cur_len > 0 && ascii_is_space(cur[0])) {
            cur++;
            cur_len--;
        }
        while (cur_len > 0 && ascii_is_space(cur[cur_len - SKIP_ONE])) {
            cur_len--;
        }
        const char *lp = memchr(cur, '(', cur_len);
        if (!lp || cur[cur_len - SKIP_ONE] != ')') {
            break;
        }
        size_t fn_len = (size_t)(lp - cur);
        while (fn_len > 0 && ascii_is_space(cur[fn_len - SKIP_ONE])) {
            fn_len--;
        }
        if (!go_is_ident_or_selector(cur, fn_len) || fn_len >= sizeof(cur_callee)) {
            break;
        }
        memcpy(cur_callee, cur, fn_len);
        cur_callee[fn_len] = '\0';
        const char *fn_dot = strchr(cur_callee, '.');
        bool conversion = strcmp(cur_callee, GO_HANDLER_CONVERSION) == 0;
        if (fn_dot && !conversion &&
            go_is_external_import_pkg(cur_callee, (size_t)(fn_dot - cur_callee), fr, import_keys,
                                      import_count)) {
            return NULL;
        }
        if (depth > 0) {
            level_node =
                go_resolve_call_outer(r, gbuf, project_name, rel_path, source_node, call,
                                      cur_callee, fr, import_keys, import_vals, import_count);
            if (wrapped_only && !conversion && !go_node_takes_handler_param(level_node)) {
                made_by = level_node;
            }
        }
        wrapped_only = wrapped_only && (conversion || go_node_takes_handler_param(level_node));
        const char *inner = lp + SKIP_ONE;
        size_t inner_len = (size_t)((cur + cur_len - SKIP_ONE) - inner);
        while (inner_len > 0 && ascii_is_space(inner[0])) {
            inner++;
            inner_len--;
        }
        while (inner_len > 0 && ascii_is_space(inner[inner_len - SKIP_ONE])) {
            inner_len--;
        }
        if (inner_len == 0) {
            break; /* 0-arg call such as `makeHandler()` */
        }
        /* Of several arguments the handler is the one the wrapper declares as
         * its http.Handler parameter; no such parameter, no answer. */
        const char *item = NULL;
        size_t item_len = 0;
        if (go_list_item(inner, inner_len, SKIP_ONE, &item, &item_len)) {
            int at = go_handler_param_index(level_node);
            if (at < 0 || !go_list_item(inner, inner_len, at, &inner, &inner_len)) {
                break;
            }
        }
        if (go_is_ident_or_selector(inner, inner_len) && inner_len < CBM_SZ_256) {
            char inner_buf[CBM_SZ_256];
            memcpy(inner_buf, inner, inner_len);
            inner_buf[inner_len] = '\0';
            bool abstain = false;
            const cbm_gbuf_node_t *wrapped =
                conversion || call->mux_route
                    ? go_exact_handler_ref(gbuf, project_name, call, inner_buf, fr)
                    : go_resolve_wrapped_ref(r, gbuf, rel_path, source_node, cur_callee, level_node,
                                             inner_buf, fr, import_keys, import_vals, import_count,
                                             &abstain);
            if (abstain) {
                return NULL;
            }
            if (wrapped) {
                return wrapped;
            }
            break;
        }
        cur = inner;
        cur_len = inner_len;
    }

    bool outer_wraps = strcmp(handler_ref, GO_HANDLER_CONVERSION) == 0 ||
                       (outer_node && go_node_takes_handler_param(outer_node));
    return outer_wraps ? made_by : outer_node;
}

const cbm_gbuf_node_t *cbm_pipeline_resolve_route_handler(
    const cbm_registry_t *r, const cbm_gbuf_t *gbuf, const char *project_name,
    const cbm_gbuf_node_t *source_node, const CBMCall *call, const char *handler_ref,
    const char *module_qn, const CBMFileResult *file_result, const char **import_map_keys,
    const char **import_map_vals, int import_map_count, CBMLanguage lang) {
    if (!r || !gbuf || !handler_ref || !handler_ref[0]) {
        return NULL;
    }
    bool rust_need_child_check = false;
    const char *rust_head = NULL;
    size_t rust_hlen = 0;
    if (lang == CBM_LANG_RUST && strstr(handler_ref, "::") != NULL) {
        if (!rust_prepare_route_handler_ref(handler_ref, project_name, file_result, import_map_keys,
                                            import_map_count, &handler_ref, &rust_need_child_check,
                                            &rust_head, &rust_hlen)) {
            return NULL;
        }
    }
    if (lang == CBM_LANG_GO) {
        const char *dot = strchr(handler_ref, '.');
        if (dot && strcmp(handler_ref, GO_HANDLER_CONVERSION) != 0 &&
            go_is_external_import_pkg(handler_ref, (size_t)(dot - handler_ref), file_result,
                                      import_map_keys, import_map_count)) {
            return NULL;
        }
        /* `.Handler(h)` of a mux chain carries the handler alone. */
        int handler_args = call && call->mux_route && call->arg_count == SKIP_ONE ? 1 : PAIR_LEN;
        bool is_go_call = call && call->arg_count == handler_args && call->args &&
                          call->args[handler_args - SKIP_ONE].expr &&
                          strchr(call->args[handler_args - SKIP_ONE].expr, '(') != NULL;
        if (call && call->mux_route && !is_go_call) {
            const cbm_gbuf_node_t *exact =
                go_exact_handler_ref(gbuf, project_name, call, handler_ref, file_result);
            return exact || !dot ? exact : go_handler_field(gbuf, handler_ref);
        }
        if (is_go_call) {
            const char *rel_path = source_node ? source_node->file_path : NULL;
            return go_resolve_call_handler(r, gbuf, project_name, rel_path, source_node, call,
                                           handler_ref, file_result, import_map_keys,
                                           import_map_vals, import_map_count);
        }
    }
    cbm_resolution_t hres = {0};
    if (lang == CBM_LANG_PYTHON && call) {
        hres = cbm_registry_resolve_lexical(r, handler_ref, call->enclosing_func_qn, module_qn);
    }
    if (!hres.qualified_name) {
        hres = cbm_registry_resolve_handler(r, handler_ref, module_qn, import_map_keys,
                                            import_map_vals, import_map_count, gbuf, lang);
    }
    if (!hres.qualified_name || !hres.qualified_name[0]) {
        return NULL;
    }
    if (rust_need_child_check &&
        !rust_qn_under_child_module(hres.qualified_name, module_qn,
                                    call ? call->enclosing_func_qn : NULL, rust_head, rust_hlen)) {
        return NULL;
    }
    return cbm_gbuf_find_by_qn(gbuf, hres.qualified_name);
}

cbm_resolution_t cbm_registry_resolve_lineage(const cbm_registry_t *r, const char *callee_name,
                                              const char *module_qn, const char **import_map_keys,
                                              const char **import_map_vals, int import_map_count) {
    if (!r || !callee_name) {
        return empty_result();
    }
    /* Relation-permitting variant for SQL FROM/JOIN lineage usages ONLY.
     * Deliberately uncached: the per-file cache is keyed by bare callee_name
     * and stores the relation-vetoed answer of the default variant — sharing
     * it would poison one variant with the other's semantics. SQL files hold
     * few distinct relation refs, so the chain walk stays cheap. Both
     * callers are SQL files (lang == CBM_LANG_SQL), so an index.sql's own
     * scope takes only what that index.sql made. */
    return registry_resolve_chain(r, callee_name, module_qn, import_map_keys, import_map_vals,
                                  import_map_count,
                                  cbm_fqn_module_symbol_scope_len(module_qn, CBM_LANG_SQL), false,
                                  CBM_LANG_COUNT, CBM_LANG_SQL, false);
}

/* Python looks a bare name up in the calling def's own scope, then in each
 * enclosing def's scope, and only then in the module and the builtins; a class
 * body is never among them. So a bare `index()` in create_app, or `visit(...)`
 * in a def nested in method Tree.visit, names the def bound in the nearest
 * enclosing def -- create_app.index, Tree.visit.visit -- before anything a
 * module-wide strategy would find. Walks scope_qn outward while its prefixes
 * are registered defs or classes (skipping the classes) and stops at the
 * caller's module (`module_qn`), which the other strategies own -- a
 * same-QN function of a package __init__.py is never an enclosing scope.
 * Empty unless such a local exists. Uncached: the answer depends on the
 * caller, not only on the name. */
cbm_resolution_t cbm_registry_resolve_lexical(const cbm_registry_t *r, const char *callee_name,
                                              const char *scope_qn, const char *module_qn) {
    char scope[CBM_SZ_512];
    char candidate[CBM_SZ_512];
    size_t len = scope_qn ? strlen(scope_qn) : 0;
    size_t floor = python_def_prefix_len(module_qn, scope_qn);
    if (!r || !callee_name || !callee_name[0] || strchr(callee_name, '.') ||
        strstr(callee_name, "::") || len == 0 || len >= sizeof(scope) || floor == 0) {
        return empty_result();
    }
    memcpy(scope, scope_qn, len + SKIP_ONE);
    while (strlen(scope) > floor) {
        const char *label = cbm_ht_get(r->exact, scope);
        if (!label) {
            break;
        }
        if (registry_label_is_callable(label)) {
            int n = snprintf(candidate, sizeof(candidate), "%s.%s", scope, callee_name);
            const char *stored_key =
                n > 0 && (size_t)n < sizeof(candidate) ? cbm_ht_get_key(r->exact, candidate) : NULL;
            /* A typed-only definition is a miss, as if it were not defined: the
             * walk goes on outward (cbm_registry_add_typed_only). */
            if (stored_key && !registry_is_typed_only(r, stored_key)) {
                return (cbm_resolution_t){stored_key, "lexical_scope", CONF_LEXICAL_SCOPE,
                                          REG_RESOLVED};
            }
        }
        char *dot = strrchr(scope, '.');
        if (!dot) {
            break;
        }
        *dot = '\0';
    }
    return empty_result();
}

/* The earliest line a definition of one QN starts on in the caller's file:
 * every same-QN definition the graph buffer folded into the node counts (its
 * spans), not only the surviving one, which keeps the LATEST (`module M =
 * struct let f () = 1  let g () = f ()  let f () = 2 end`: g's f is the
 * first). `file` NULL: any file. */
typedef struct {
    const char *file;
    int earliest;
} ocaml_def_line_t;

static void ocaml_earliest_span(const char *file, int start, int end, void *ud) {
    (void)end;
    ocaml_def_line_t *seen = ud;
    if (start > 0 && (!seen->file || (file && strcmp(file, seen->file) == 0)) &&
        (seen->earliest == 0 || start < seen->earliest)) {
        seen->earliest = start;
    }
}

/* OCaml binds a name from the line its `let` is written on: inside
 * `module DB = struct let get () = create () ... let create () = 1 end` the
 * bare `create` in get names an outer create, never DB.create below it. A
 * `let rec f ... and g ...` group is one definition (a value_definition named
 * by its first binding), so the group around a call is the caller itself. A
 * candidate is visible when its earliest definition in the caller's file
 * starts on the call's line or before it (a one-line `module M = struct let f
 * x = x let g x = f x end` keeps f); with no graph node or no line, none is: a
 * missing position never binds. */
static bool ocaml_binding_precedes(const cbm_gbuf_t *gb, const char *qn, const char *caller_file,
                                   int call_line) {
    const cbm_gbuf_node_t *def = gb && call_line > 0 ? cbm_gbuf_find_by_qn(gb, qn) : NULL;
    if (!def) {
        return false;
    }
    ocaml_def_line_t seen = {caller_file, 0};
    cbm_gbuf_foreach_span(gb, def, ocaml_earliest_span, &seen);
    return seen.earliest > 0 && seen.earliest <= call_line;
}

/* A caller written `let rec` (CBM_PROP_OCAML_REC on its node) sees itself. */
static bool ocaml_caller_is_rec(const cbm_gbuf_node_t *caller) {
    return caller && caller->properties_json &&
           strstr(caller->properties_json,
                  "\"" CBM_PROP_OCAML_REC "\":\"" CBM_OCAML_REC_TRUE "\"") != NULL;
}

/* OCaml looks a bare name up in the module that holds the caller, then in
 * each module around it, and only then at the top of the file: inside
 * `module B = struct module Inner = struct ... end end`, a bare `g` in
 * file.B.Inner.create names file.B.Inner.g, else file.B.g, before file.g
 * (which the same-module step finds) shadowed by them. Walks scope_qn outward
 * and stops above the file's module; the caller itself is skipped unless it
 * is written `let rec`, and a binding written after the call is passed over
 * for the next module out. Empty unless such a def exists. Known limit: a
 * local `open M` or `include M` in the caller's module (or `let open M in`)
 * brings M's names in ahead of the outer modules; no import or call row says
 * so here, so a bare call M shadows still binds by this walk. */
cbm_resolution_t cbm_registry_resolve_ocaml_enclosing(const cbm_registry_t *r, const cbm_gbuf_t *gb,
                                                      const char *callee_name, const char *scope_qn,
                                                      const char *module_qn, int call_line) {
    char scope[CBM_SZ_512];
    char candidate[CBM_SZ_512];
    size_t len = scope_qn ? strlen(scope_qn) : 0;
    size_t floor = module_qn ? strlen(module_qn) : 0;
    if (!r || !callee_name || !callee_name[0] || strchr(callee_name, '.') || len == 0 ||
        len >= sizeof(scope) || floor == 0 || len <= floor ||
        strncmp(scope_qn, module_qn, floor) != 0 || scope_qn[floor] != '.') {
        return empty_result();
    }
    memcpy(scope, scope_qn, len + SKIP_ONE);
    const cbm_gbuf_node_t *caller = gb ? cbm_gbuf_find_by_qn(gb, scope_qn) : NULL;
    const char *caller_file = caller ? caller->file_path : NULL;
    const bool sees_itself = ocaml_caller_is_rec(caller);
    /* The caller itself is no module of its own: start at its parent. */
    char *dot = strrchr(scope, '.');
    while (dot && (size_t)(dot - scope) > floor) {
        *dot = '\0';
        int n = snprintf(candidate, sizeof(candidate), "%s.%s", scope, callee_name);
        const char *stored_key =
            n > 0 && (size_t)n < sizeof(candidate) ? cbm_ht_get_key(r->exact, candidate) : NULL;
        const char *label = stored_key ? cbm_ht_get(r->exact, stored_key) : NULL;
        /* `let f x = ... f ...` without `rec` names an outer f, not itself
         * (`let resize t = ... resize t ...` in module Bytes is the file's);
         * `let rec f x = ... f ...` names itself. */
        if (stored_key && label && registry_label_is_callable(label) &&
            (sees_itself || strcmp(stored_key, scope_qn) != 0) &&
            ocaml_binding_precedes(gb, stored_key, caller_file, call_line)) {
            return (cbm_resolution_t){stored_key, "lexical_scope", CONF_LEXICAL_SCOPE,
                                      REG_RESOLVED};
        }
        dot = strrchr(scope, '.');
    }
    return empty_result();
}

/* VB6's own object, `Me.` (any case: VB6 names are case-insensitive). */
static const char VB6_ME_PREFIX[] = "Me.";
enum { VB6_ME_PREFIX_LEN = sizeof(VB6_ME_PREFIX) - SKIP_ONE };

/* VB6: a bare name in a class module (.cls, .frm, .ctl, .dsr, .pag) means
 * the module's own procedure or member first, as VB6 binds it, and `Me.name`
 * always does. The module's members live in its one class
 * (<module>.<Class>.<name>), which the caller's QN names
 * (<module>.<Class>.<Proc>): the same-module step looks under <module> and
 * misses them, so the class is tried before anything by name. A standard
 * module's (.bas) procedures are <module>.<name>, which the same-module step
 * finds. An index.cls names its class and members without the `index` stem its
 * module QN keeps (lang_scope_len): the whole module QN is tried first, as the
 * same-module step does. Empty when the class has no such member. */
static cbm_resolution_t vb6_resolve_own_class(const cbm_registry_t *r, const char *callee_name,
                                              const char *scope_qn, const char *module_qn) {
    const char *name = callee_name;
    if (name && strncasecmp(name, VB6_ME_PREFIX, VB6_ME_PREFIX_LEN) == 0) {
        name += VB6_ME_PREFIX_LEN;
    }
    size_t mlen = module_qn ? strlen(module_qn) : 0;
    if (mlen > 0 && scope_qn &&
        (strncmp(scope_qn, module_qn, mlen) != 0 || scope_qn[mlen] != '.')) {
        mlen = lang_scope_len(module_qn, CBM_LANG_VB6);
    }
    if (!r || !name || !name[0] || strchr(name, '.') || strstr(name, "::") || !scope_qn ||
        mlen == 0 || strncmp(scope_qn, module_qn, mlen) != 0 || scope_qn[mlen] != '.') {
        return empty_result();
    }
    const char *cls = scope_qn + mlen + SKIP_ONE;
    const char *dot = strchr(cls, '.');
    char candidate[CBM_SZ_512];
    int n = dot ? snprintf(candidate, sizeof(candidate), "%.*s.%s", (int)(dot - scope_qn), scope_qn,
                           name)
                : -1;
    if (n <= 0 || n >= (int)sizeof(candidate)) {
        return empty_result();
    }
    candidate[dot - scope_qn] = '\0';
    if (!cbm_label_is_type_like(cbm_registry_label_of(r, candidate))) {
        return empty_result();
    }
    candidate[dot - scope_qn] = '.';
    const char *hit = cbm_ht_get_key(r->exact, candidate);
    const char *label = hit ? cbm_registry_label_of(r, hit) : NULL;
    if (!hit || registry_is_typed_only(r, hit) || !label ||
        !(registry_label_is_callable(label) || strcmp(label, "Variable") == 0 ||
          strcmp(label, "Field") == 0)) {
        return empty_result();
    }
    return (cbm_resolution_t){hit, "same_module", CONF_SAME_MODULE, REG_RESOLVED};
}

/* VB6: whether the member `qn` can take a call with `nargs` arguments, written
 * with a type character or not (`typed`), by what its definition says
 * (CBM_PROP_VB6_MEMBER on its node): `Left$(s, 3)` and `Left(s, 2)` call the
 * String function Left, never a `Property Get Left() As Single` (no index, a
 * scalar value), nor a scalar variable, and a typed call (`Time$`) never
 * names a Property or a scalar. A Function, a Sub, an array (`mItems(1)`), a
 * Property taking an index (`Item(i)`) or returning an object (`Tabs(1)`:
 * the collection's default member) fit an untyped call, so an own Function
 * named like a built-in still wins. A member without the mark fits. */
static bool vb6_call_fits(const cbm_gbuf_t *gb, const char *qn, int nargs, bool typed) {
    const cbm_gbuf_node_t *node = gb && qn ? cbm_gbuf_find_by_qn(gb, qn) : NULL;
    const char *props = node ? node->properties_json : NULL;
    if (!props) {
        return true;
    }
    static const char property[] = "\"" CBM_PROP_VB6_MEMBER "\":\"" CBM_VB6_MEMBER_PROPERTY "\"";
    static const char property_args[] =
        "\"" CBM_PROP_VB6_MEMBER "\":\"" CBM_VB6_MEMBER_PROPERTY_ARGS "\"";
    static const char scalar[] = "\"" CBM_PROP_VB6_MEMBER "\":\"" CBM_VB6_MEMBER_SCALAR "\"";
    bool takes_none = strstr(props, property) || strstr(props, scalar);
    if (typed && (takes_none || strstr(props, property_args))) {
        return false;
    }
    return nargs <= 0 || !takes_none;
}

cbm_resolution_t cbm_registry_resolve_vb6_call(const cbm_registry_t *r, const cbm_gbuf_t *gb,
                                               const CBMCall *call, const char *module_qn,
                                               const char **import_map_keys,
                                               const char **import_map_vals, int import_map_count,
                                               bool caller_test) {
    /* `Dim DayState() As Long` ... `DayState(1)`: the local, no call */
    if (!r || !call || !call->callee_name || call->callee_is_locally_bound) {
        return empty_result();
    }
    int nargs = call->arg_count;
    bool typed = call->vb6_type_char;
    /* `.Add x` in `With mCol`: mCol's Add, never the own one */
    cbm_resolution_t own =
        call->vb6_with_member
            ? empty_result()
            : vb6_resolve_own_class(r, call->callee_name, call->enclosing_func_qn, module_qn);
    if (own.qualified_name && own.qualified_name[0] &&
        vb6_call_fits(gb, own.qualified_name, nargs, typed)) {
        return own;
    }
    cbm_resolution_t res =
        resolve_call_lang(r, call->callee_name, module_qn, import_map_keys, import_map_vals,
                          import_map_count, CBM_LANG_VB6, caller_test);
    /* A built-in such as Left$ does not go on to another file's property of
     * that name either. */
    if (res.qualified_name && res.qualified_name[0] &&
        !vb6_call_fits(gb, res.qualified_name, nargs, typed)) {
        return empty_result();
    }
    return res;
}

/* #1260: a callee whose receiver chain names its class (IRIS Embedded
 * Python's iris.cls("Pkg.Name").Method(), rewritten to Pkg.Name.Method). An
 * answer the file's imports reach stands; any other answer must pass the
 * receiver-chain check the registry's name-only exits make, so a name guess
 * never binds a method of a class the literal does not name. */
bool cbm_registry_named_class_admits(const cbm_registry_t *r, const char *callee_name,
                                     const char *chosen_qn, const char **import_map_vals,
                                     int import_map_count, CBMLanguage lang) {
    if (!r || !callee_name || !chosen_qn || !chosen_qn[0]) {
        return true;
    }
    return is_import_reachable(chosen_qn, import_map_vals, import_map_count, lang) ||
           receiver_chain_admits(r, callee_name, chosen_qn, lang, false, false);
}

/* The registry step both call resolvers (pass_calls.c, pass_parallel.c) run
 * once the LSP has not answered: a VB6 class module's own member first
 * (vb6_resolve_own_class), a Python bare name bound in an enclosing def first
 * (the LSP binds those locals itself; this covers the sites it did not
 * resolve), then the language-aware chain. One entry point, so the two
 * resolvers cannot diverge on the rule. */
cbm_resolution_t cbm_registry_resolve_call_scoped(const cbm_registry_t *r, const char *callee_name,
                                                  const char *module_qn,
                                                  const char **import_map_keys,
                                                  const char **import_map_vals,
                                                  int import_map_count, CBMLanguage lang,
                                                  const char *scope_qn, bool caller_test) {
    if (lang == CBM_LANG_VB6) {
        cbm_resolution_t own = vb6_resolve_own_class(r, callee_name, scope_qn, module_qn);
        if (own.qualified_name && own.qualified_name[0]) {
            return own;
        }
    }
    if (lang == CBM_LANG_PYTHON) {
        cbm_resolution_t lexical =
            cbm_registry_resolve_lexical(r, callee_name, scope_qn, module_qn);
        if (lexical.qualified_name && lexical.qualified_name[0]) {
            return lexical;
        }
    }
    return resolve_call_lang(r, callee_name, module_qn, import_map_keys, import_map_vals,
                             import_map_count, lang, caller_test);
}

/* ── Fuzzy Resolve ──────────────────────────────────────────────── */

/* Filter candidates by import reachability. Returns count of reachable. */
/* Keeps `out_flags` and `out_langs` in step with `out`: the verdicts are
 * stored per entry and cannot be recomputed from the QN, so a filtered view has
 * to carry its own, and the languages travel with them. */
static int filter_import_reachable(const char **candidates, const uint8_t *flags,
                                   const uint8_t *langs, int count, const char **import_vals,
                                   int import_count, const char **out, uint8_t *out_flags,
                                   uint8_t *out_langs, int max_out) {
    int n = 0;
    for (int i = 0; i < count && n < max_out; i++) {
        if (is_import_reachable(candidates[i], import_vals, import_count, CBM_LANG_COUNT)) {
            out_flags[n] = flags[i];
            out_langs[n] = langs[i];
            out[n++] = candidates[i];
        }
    }
    return n;
}

cbm_fuzzy_result_t cbm_registry_fuzzy_resolve(const cbm_registry_t *r, const char *callee_name,
                                              const char *module_qn, const char **import_map_keys,
                                              const char **import_map_vals, int import_map_count) {
    (void)import_map_keys;
    cbm_fuzzy_result_t no_match = {{0}, false};
    if (!r || !callee_name) {
        return no_match;
    }

    /* Extract simple name (last segment after dots) */
    const char *lookup = simple_name(callee_name);
    qn_array_t *arr = cbm_ht_get(r->by_name, lookup);
    if (!arr || arr->count == 0) {
        return no_match;
    }
    if (arr->count > REG_MAX_CANDIDATES) {
        return no_match; /* unresolvably ambiguous — see REG_MAX_CANDIDATES */
    }

    bool have_imports = (import_map_vals && import_map_count > 0);

    /* Single candidate */
    if (arr->count == SKIP_ONE) {
        double conf = CONF_FUZZY_SINGLE;
        if (have_imports && !is_import_reachable(arr->items[0], import_map_vals, import_map_count,
                                                 CBM_LANG_COUNT)) {
            conf *= DEFAULT_CONFIDENCE;
        }
        return (cbm_fuzzy_result_t){{arr->items[0], "fuzzy", conf, REG_RESOLVED}, true};
    }

    /* Multiple candidates: filter by import reachability */
    const char *filtered[CBM_SZ_256];
    uint8_t filtered_flags[CBM_SZ_256];
    uint8_t filtered_langs[CBM_SZ_256];
    int fcount = arr->count;
    const char **fptr = (const char **)arr->items;
    const uint8_t *fflags = qn_test_flags(arr);
    const uint8_t *flangs = qn_lang_flags(arr);

    if (have_imports) {
        fcount = filter_import_reachable((const char **)arr->items, qn_test_flags(arr),
                                         qn_lang_flags(arr), arr->count, import_map_vals,
                                         import_map_count, filtered, filtered_flags, filtered_langs,
                                         CBM_SZ_256);
        fptr = filtered;
        fflags = filtered_flags;
        flangs = filtered_langs;
    }

    if (fcount == 0) {
        /* No import-reachable — use originals with penalty */
        const char *best =
            best_by_import_distance(r, (const char **)arr->items, qn_test_flags(arr),
                                    qn_lang_flags(arr), arr->count, module_qn, false);
        if (!best) {
            return no_match;
        }
        return (cbm_fuzzy_result_t){
            {best, "fuzzy",
             candidate_count_penalty(CONF_FUZZY_MULTI * REG_HALF_PENALTY, arr->count), arr->count},
            true};
    }
    if (fcount == SKIP_ONE) {
        return (cbm_fuzzy_result_t){
            {fptr[0], "fuzzy", candidate_count_penalty(CONF_FUZZY_SINGLE, arr->count), arr->count},
            true};
    }
    const char *best = best_by_import_distance(r, fptr, fflags, flangs, fcount, module_qn, false);
    if (!best) {
        return no_match;
    }
    return (cbm_fuzzy_result_t){
        {best, "fuzzy", candidate_count_penalty(CONF_FUZZY_MULTI, fcount), fcount}, true};
}

/* ── FindEndingWith ─────────────────────────────────────────────── */

struct few_ctx {
    const char *target; /* ".suffix" */
    size_t target_len;
    const char **results;
    int count;
    int cap;
};

static void few_scan(const char *key, void *value, void *ud) {
    (void)value;
    struct few_ctx *ctx = ud;
    size_t klen = strlen(key);
    if (klen >= ctx->target_len && strcmp(key + klen - ctx->target_len, ctx->target) == 0) {
        if (ctx->count >= ctx->cap) {
            ctx->cap = ctx->cap ? ctx->cap * PAIR_LEN : REG_INIT_CAP;
            ctx->results = safe_realloc(ctx->results, (size_t)ctx->cap * sizeof(char *));
        }
        ctx->results[ctx->count++] = key;
    }
}

int cbm_registry_find_ending_with(const cbm_registry_t *r, const char *suffix, const char ***out) {
    if (!r || !suffix || !out) {
        if (out) {
            *out = NULL;
        }
        return 0;
    }

    /* Build ".suffix" target */
    size_t slen = strlen(suffix);
    char *target = cbm_alloc(CBM_MEM_CLASS_OTHER, slen + REG_SUFFIX_ALLOC);
    target[0] = '.';
    memcpy(target + SKIP_ONE, suffix, slen + SKIP_ONE);

    struct few_ctx ctx = {target, slen + SKIP_ONE, NULL, 0, 0};
    cbm_ht_foreach(r->exact, few_scan, &ctx);

    cbm_free(CBM_MEM_CLASS_OTHER, target);
    *out = ctx.results;
    return ctx.count;
}

/* Public wrapper for is_import_reachable (testing). */
bool cbm_registry_is_import_reachable(const char *candidate_qn, const char **import_vals,
                                      int import_count, CBMLanguage lang) {
    return is_import_reachable(candidate_qn, import_vals, import_count, lang);
}
