#include "type_registry.h"
#include "lsp_work.h"
#include <stdio.h>
#include <string.h>
#include <stdlib.h>

// FNV-1a 64-bit hash. Public domain. Inline so no extra dep.
static uint64_t fnv1a(const char *s) {
    uint64_t h = 0xcbf29ce484222325ULL;
    if (!s)
        return h;
    while (*s) {
        h ^= (unsigned char)*s++;
        h *= 0x100000001b3ULL;
    }
    return h;
}

static uint64_t fnv1a_pair(const char *a, const char *b) {
    uint64_t h = 0xcbf29ce484222325ULL;
    if (a) {
        while (*a) {
            h ^= (unsigned char)*a++;
            h *= 0x100000001b3ULL;
        }
    }
    h ^= 0xff; // separator
    h *= 0x100000001b3ULL;
    if (b) {
        while (*b) {
            h ^= (unsigned char)*b++;
            h *= 0x100000001b3ULL;
        }
    }
    return h;
}

static int next_pow2(int n) {
    int p = 1;
    while (p < n)
        p <<= 1;
    return p;
}

static void build_qn_index(CBMTypeRegistry *reg, CBMArena *idx_arena, bool for_funcs) {
    int count = for_funcs ? reg->func_count : reg->type_count;
    if (count == 0)
        return;
    int bucket_count = next_pow2(count * 2);
    if (bucket_count < 16)
        bucket_count = 16;

    int *buckets = (int *)cbm_arena_alloc(idx_arena, (size_t)bucket_count * sizeof(int));
    CBMRegistryHashEntry *entries = (CBMRegistryHashEntry *)cbm_arena_alloc(
        idx_arena, (size_t)count * sizeof(CBMRegistryHashEntry));
    if (!buckets || !entries)
        return;
    for (int i = 0; i < bucket_count; i++)
        buckets[i] = -1;

    /* Chains are built by prepending, so the entry inserted LAST is found
     * first. Insert descending when the registry asked for first-registered
     * answers (see index_first_registered). */
    bool first = reg->index_first_registered;
    for (int k = 0; k < count; k++) {
        int i = first ? count - 1 - k : k;
        const char *qn = for_funcs ? reg->funcs[i].qualified_name : reg->types[i].qualified_name;
        if (!qn)
            continue;
        uint64_t h = fnv1a(qn);
        int slot = (int)(h & (uint64_t)(bucket_count - 1));
        entries[i].hash = h;
        entries[i].payload_index = i;
        entries[i].next_index = buckets[slot];
        entries[i].slot = slot;
        buckets[slot] = i;
    }
    if (for_funcs) {
        reg->func_qn_buckets = buckets;
        reg->func_qn_entries = entries;
        reg->func_qn_bucket_count = bucket_count;
        reg->func_qn_entry_count = count;
    } else {
        reg->type_qn_buckets = buckets;
        reg->type_qn_entries = entries;
        reg->type_qn_bucket_count = bucket_count;
        reg->type_qn_entry_count = count;
    }
}

static void build_method_index(CBMTypeRegistry *reg, CBMArena *idx_arena) {
    if (reg->func_count == 0)
        return;
    int bucket_count = next_pow2(reg->func_count * 2);
    if (bucket_count < 16)
        bucket_count = 16;
    int *buckets = (int *)cbm_arena_alloc(idx_arena, (size_t)bucket_count * sizeof(int));
    CBMRegistryHashEntry *entries = (CBMRegistryHashEntry *)cbm_arena_alloc(
        idx_arena, (size_t)reg->func_count * sizeof(CBMRegistryHashEntry));
    if (!buckets || !entries)
        return;
    for (int i = 0; i < bucket_count; i++)
        buckets[i] = -1;

    int idx = 0;
    bool first = reg->index_first_registered; /* see build_qn_index */
    for (int k = 0; k < reg->func_count; k++) {
        int i = first ? reg->func_count - 1 - k : k;
        const CBMRegisteredFunc *f = &reg->funcs[i];
        if (!f->receiver_type || !f->short_name)
            continue;
        uint64_t h = fnv1a_pair(f->receiver_type, f->short_name);
        int slot = (int)(h & (uint64_t)(bucket_count - 1));
        entries[idx].hash = h;
        entries[idx].payload_index = i;
        entries[idx].next_index = buckets[slot];
        entries[idx].slot = slot;
        buckets[slot] = idx;
        idx++;
    }
    reg->method_buckets = buckets;
    reg->method_entries = entries;
    reg->method_bucket_count = bucket_count;
    reg->method_entry_count = idx;
}

/* Index: bare(embedded_type) -> chain of TYPE indices declaring it. One entry per
 * (type, embedded_type). Types are iterated DESCENDING and prepended so each bucket
 * chain ends up in ASCENDING type-index order (preserves the Rust loops' first-match
 * tie-break); a type's multiple entries land adjacent so the iterator can dedup them. */
static void build_type_embed_index(CBMTypeRegistry *reg, CBMArena *idx_arena) {
    int ecount = 0;
    for (int i = 0; i < reg->type_count; i++) {
        const char **e = reg->types[i].embedded_types;
        if (!e)
            continue;
        for (int j = 0; e[j]; j++)
            ecount++;
    }
    if (ecount == 0)
        return;
    int bucket_count = next_pow2(ecount * 2);
    if (bucket_count < 16)
        bucket_count = 16;
    int *buckets = (int *)cbm_arena_alloc(idx_arena, (size_t)bucket_count * sizeof(int));
    CBMRegistryHashEntry *entries = (CBMRegistryHashEntry *)cbm_arena_alloc(
        idx_arena, (size_t)ecount * sizeof(CBMRegistryHashEntry));
    if (!buckets || !entries)
        return;
    for (int i = 0; i < bucket_count; i++)
        buckets[i] = -1;
    int idx = 0;
    for (int i = reg->type_count - 1; i >= 0; i--) {
        const char **e = reg->types[i].embedded_types;
        if (!e)
            continue;
        for (int j = 0; e[j]; j++) {
            const char *s = e[j];
            if (!s)
                continue;
            const char *dot = strrchr(s, '.');
            const char *bare = dot ? dot + 1 : s;
            uint64_t h = fnv1a(bare);
            int slot = (int)(h & (uint64_t)(bucket_count - 1));
            entries[idx].hash = h;
            entries[idx].payload_index = i;
            entries[idx].next_index = buckets[slot];
            entries[idx].slot = slot;
            buckets[slot] = idx;
            idx++;
        }
    }
    reg->type_embed_buckets = buckets;
    reg->type_embed_entries = entries;
    reg->type_embed_bucket_count = bucket_count;
    reg->type_embed_entry_count = idx;
}

/* Optional index: final qualified-name segment -> chain of TYPE indices.
 * Descending iteration plus prepend preserves ascending registry scan order.
 * Consumers opt in after the QN index captures the finalized tail boundary. */
void cbm_registry_build_type_short_index(CBMTypeRegistry *reg) {
    if (!reg)
        return;
    reg->type_short_buckets = NULL;
    reg->type_short_entries = NULL;
    reg->type_short_bucket_count = 0;
    if (!reg->arena || !reg->type_qn_buckets || reg->type_qn_bucket_count <= 0)
        return;
    CBMArena *idx_arena = reg->arena;
    int count = 0;
    for (int i = 0; i < reg->type_count; i++) {
        if (reg->types[i].qualified_name)
            count++;
    }
    if (count == 0)
        return;
    int bucket_count = next_pow2(count * 2);
    if (bucket_count < 16)
        bucket_count = 16;
    int *buckets = (int *)cbm_arena_alloc(idx_arena, (size_t)bucket_count * sizeof(int));
    CBMRegistryHashEntry *entries = (CBMRegistryHashEntry *)cbm_arena_alloc(
        idx_arena, (size_t)count * sizeof(CBMRegistryHashEntry));
    if (!buckets || !entries)
        return;
    for (int i = 0; i < bucket_count; i++)
        buckets[i] = -1;
    int idx = 0;
    for (int i = reg->type_count - 1; i >= 0; i--) {
        const char *qn = reg->types[i].qualified_name;
        if (!qn)
            continue;
        const char *dot = strrchr(qn, '.');
        const char *short_name = dot ? dot + 1 : qn;
        uint64_t h = fnv1a(short_name);
        int slot = (int)(h & (uint64_t)(bucket_count - 1));
        entries[idx].hash = h;
        entries[idx].payload_index = i;
        entries[idx].next_index = buckets[slot];
        entries[idx].slot = slot;
        buckets[slot] = idx;
        idx++;
    }
    reg->type_short_buckets = buckets;
    reg->type_short_entries = entries;
    reg->type_short_bucket_count = bucket_count;
}

/* Index: short_name -> chain of FREE-function (receiver_type==NULL) indices.
 * Descending-iterate + prepend for ascending chain order (as above). */
static void build_type_short_index(CBMTypeRegistry *reg, CBMArena *idx_arena) {
    int tcount = 0;
    for (int i = 0; i < reg->type_count; i++) {
        if (reg->types[i].short_name)
            tcount++;
    }
    if (tcount == 0)
        return;
    int bucket_count = next_pow2(tcount * 2);
    if (bucket_count < 16)
        bucket_count = 16;
    int *buckets = (int *)cbm_arena_alloc(idx_arena, (size_t)bucket_count * sizeof(int));
    CBMRegistryHashEntry *entries = (CBMRegistryHashEntry *)cbm_arena_alloc(
        idx_arena, (size_t)tcount * sizeof(CBMRegistryHashEntry));
    if (!buckets || !entries)
        return;
    for (int i = 0; i < bucket_count; i++)
        buckets[i] = -1;
    int idx = 0;
    /* Reverse insertion so each chain yields ASCENDING types[] order — callers
     * that used first-match-in-registration-order keep their tie-breaks. */
    for (int i = reg->type_count - 1; i >= 0; i--) {
        const CBMRegisteredType *t = &reg->types[i];
        if (!t->short_name)
            continue;
        uint64_t h = fnv1a(t->short_name);
        int slot = (int)(h & (uint64_t)(bucket_count - 1));
        entries[idx].hash = h;
        entries[idx].payload_index = i;
        entries[idx].next_index = buckets[slot];
        entries[idx].slot = slot;
        buckets[slot] = idx;
        idx++;
    }
    reg->type_short_buckets = buckets;
    reg->type_short_entries = entries;
    reg->type_short_bucket_count = bucket_count;
    reg->type_short_entry_count = idx;
}

static void build_ffunc_short_index(CBMTypeRegistry *reg, CBMArena *idx_arena) {
    int fcount = 0;
    for (int i = 0; i < reg->func_count; i++) {
        const CBMRegisteredFunc *f = &reg->funcs[i];
        if (!f->receiver_type && f->short_name)
            fcount++;
    }
    if (fcount == 0)
        return;
    int bucket_count = next_pow2(fcount * 2);
    if (bucket_count < 16)
        bucket_count = 16;
    int *buckets = (int *)cbm_arena_alloc(idx_arena, (size_t)bucket_count * sizeof(int));
    CBMRegistryHashEntry *entries = (CBMRegistryHashEntry *)cbm_arena_alloc(
        idx_arena, (size_t)fcount * sizeof(CBMRegistryHashEntry));
    if (!buckets || !entries)
        return;
    for (int i = 0; i < bucket_count; i++)
        buckets[i] = -1;
    int idx = 0;
    for (int i = reg->func_count - 1; i >= 0; i--) {
        const CBMRegisteredFunc *f = &reg->funcs[i];
        if (f->receiver_type || !f->short_name)
            continue;
        uint64_t h = fnv1a(f->short_name);
        int slot = (int)(h & (uint64_t)(bucket_count - 1));
        entries[idx].hash = h;
        entries[idx].payload_index = i;
        entries[idx].next_index = buckets[slot];
        entries[idx].slot = slot;
        buckets[slot] = idx;
        idx++;
    }
    reg->ffunc_short_buckets = buckets;
    reg->ffunc_short_entries = entries;
    reg->ffunc_short_bucket_count = bucket_count;
    reg->ffunc_short_entry_count = idx;
}

void cbm_registry_types_by_short_name(const CBMTypeRegistry *reg, const char *short_name,
                                      CBMTypeShortIter *out) {
    out->reg = reg;
    out->chain = false;
    out->key = short_name;
    out->shadow = NULL;
    out->hash = fnv1a(short_name);
    if (reg->type_qn_buckets && reg->type_qn_bucket_count > 0) {
        if (reg->type_short_buckets && reg->type_short_bucket_count > 0) {
            int slot = (int)(out->hash & (uint64_t)(reg->type_short_bucket_count - 1));
            out->chain_idx = reg->type_short_buckets[slot];
            out->tail_i = reg->type_qn_entry_count;
        } else {
            out->chain_idx = -1;
            out->tail_i = 0; /* auxiliary-index allocation failed: preserve full-scan semantics */
        }
        out->tail_end = reg->type_count;
    } else {
        out->chain_idx = -1;
        out->tail_i = 0;
        out->tail_end = reg->type_count;
    }
}

static int type_short_next_local(CBMTypeShortIter *it) {
    const CBMTypeRegistry *reg = it->reg;
    while (it->chain_idx >= 0) {
        const CBMRegistryHashEntry *e = &reg->type_short_entries[it->chain_idx];
        int p = e->payload_index;
        uint64_t h = e->hash;
        it->chain_idx = e->next_index;
        if (h != it->hash)
            continue;
        return p;
    }
    if (it->tail_i < it->tail_end)
        return it->tail_i++;
    return -1;
}

static const CBMRegisteredType *lookup_type_self(const CBMTypeRegistry *reg,
                                                 const char *qualified_name);
static const CBMRegisteredFunc *lookup_func_self(const CBMTypeRegistry *reg,
                                                 const char *qualified_name);

/* A tail this short is scanned; it is not worth a memo. */
enum { CBM_REGISTRY_TAIL_SCAN = 64 };

/* The first row from `from` on that registered the name, or -1. The memo answers
 * for the rows it holds, and the rows behind it are scanned. */
static int tail_first_func(const CBMTypeRegistry *reg, int from, const char *qualified_name) {
    const CBMRegistryTail *tail = &reg->func_tail;
    if (tail->start == from && tail->synced > from) {
        CBM_LSP_WORK(1);
        int row = cbm_idxmemo_get(&tail->first, qualified_name);
        if (row >= 0)
            return row;
        from = tail->synced;
    }
    for (int i = from; i < reg->func_count; i++) {
        CBM_LSP_WORK(1);
        if (reg->funcs[i].qualified_name &&
            strcmp(reg->funcs[i].qualified_name, qualified_name) == 0)
            return i;
    }
    return -1;
}

static int tail_first_type(const CBMTypeRegistry *reg, int from, const char *qualified_name) {
    const CBMRegistryTail *tail = &reg->type_tail;
    if (tail->start == from && tail->synced > from) {
        CBM_LSP_WORK(1);
        int row = cbm_idxmemo_get(&tail->first, qualified_name);
        if (row >= 0)
            return row;
        from = tail->synced;
    }
    for (int i = from; i < reg->type_count; i++) {
        CBM_LSP_WORK(1);
        if (reg->types[i].qualified_name &&
            strcmp(reg->types[i].qualified_name, qualified_name) == 0)
            return i;
    }
    return -1;
}

/* Brings a long tail's memo up to date. An index built since starts it over, and a
 * row the memo could not take stays behind `synced`, where lookups scan for it. */
static void tail_sync_funcs(CBMTypeRegistry *reg) {
    CBMRegistryTail *tail = &reg->func_tail;
    int from = reg->func_qn_buckets && reg->func_qn_bucket_count > 0 ? reg->func_qn_entry_count : 0;
    if (!reg->tail_arena || reg->func_count - from < CBM_REGISTRY_TAIL_SCAN)
        return;
    if (tail->start != from) {
        memset(&tail->first, 0, sizeof(tail->first));
        tail->start = from;
        tail->synced = from;
    }
    for (; tail->synced < reg->func_count; tail->synced++) {
        const char *qn = reg->funcs[tail->synced].qualified_name;
        if (!qn)
            continue;
        CBM_LSP_WORK(1);
        cbm_idxmemo_put_if_absent(&tail->first, reg->tail_arena, qn, tail->synced);
        if (cbm_idxmemo_get(&tail->first, qn) < 0)
            return;
    }
}

static void tail_sync_types(CBMTypeRegistry *reg) {
    CBMRegistryTail *tail = &reg->type_tail;
    int from = reg->type_qn_buckets && reg->type_qn_bucket_count > 0 ? reg->type_qn_entry_count : 0;
    if (!reg->tail_arena || reg->type_count - from < CBM_REGISTRY_TAIL_SCAN)
        return;
    if (tail->start != from) {
        memset(&tail->first, 0, sizeof(tail->first));
        tail->start = from;
        tail->synced = from;
    }
    for (; tail->synced < reg->type_count; tail->synced++) {
        const char *qn = reg->types[tail->synced].qualified_name;
        if (!qn)
            continue;
        CBM_LSP_WORK(1);
        cbm_idxmemo_put_if_absent(&tail->first, reg->tail_arena, qn, tail->synced);
        if (cbm_idxmemo_get(&tail->first, qn) < 0)
            return;
    }
}

/* A base entry is shadowed when the head holds an entry with the same QN. */
static bool type_shadowed(const CBMTypeRegistry *shadow, const CBMTypeRegistry *reg, int i) {
    if (!shadow || shadow == reg || !reg->types[i].qualified_name) {
        return false;
    }
    return lookup_type_self(shadow, reg->types[i].qualified_name) != NULL;
}
static bool func_shadowed(const CBMTypeRegistry *shadow, const CBMTypeRegistry *reg, int i) {
    if (!shadow || shadow == reg || !reg->funcs[i].qualified_name) {
        return false;
    }
    return lookup_func_self(shadow, reg->funcs[i].qualified_name) != NULL;
}

static void type_short_open_linear(const CBMTypeRegistry *reg, CBMTypeShortIter *out) {
    out->reg = reg;
    out->hash = 0;
    out->chain_idx = -1;
    out->tail_i = 0;
    out->tail_end = reg->type_count;
}

int cbm_type_short_iter_next(CBMTypeShortIter *it) {
    for (;;) {
        int p = type_short_next_local(it);
        if (p >= 0) {
            if (it->chain && type_shadowed(it->shadow, it->reg, p)) {
                continue;
            }
            return p;
        }
        if (!it->chain || !it->reg->fallback) {
            return -1;
        }
        const CBMTypeRegistry *next = it->reg->fallback;
        const char *key = it->key;
        const CBMTypeRegistry *shadow = it->shadow;
        if (key) {
            cbm_registry_types_by_short_name(next, key, it);
        } else {
            type_short_open_linear(next, it);
        }
        it->chain = true;
        it->key = key;
        it->shadow = shadow;
    }
}

void cbm_registry_types_by_short_name_chain(const CBMTypeRegistry *head, const char *short_name,
                                            CBMTypeShortIter *out) {
    cbm_registry_types_by_short_name(head, short_name, out);
    out->chain = true;
    out->shadow = head;
}

size_t cbm_qn_shared_tail(const char *a, const char *b) {
    if (!a || !b) {
        return 0;
    }
    size_t alen = strlen(a);
    size_t i = alen;
    size_t j = strlen(b);
    while (i > 0 && j > 0 && a[i - 1] == b[j - 1]) {
        i--;
        j--;
    }
    while (i < alen && ((i > 0 && a[i - 1] != '.') || (j > 0 && b[j - 1] != '.'))) {
        i++;
        j++;
    }
    return alen - i;
}

void cbm_registry_all_types_chain(const CBMTypeRegistry *head, CBMTypeShortIter *out) {
    type_short_open_linear(head, out);
    out->chain = true;
    out->key = NULL;
    out->shadow = head;
}

void cbm_registry_types_by_embedded_bare(const CBMTypeRegistry *reg, const char *bare,
                                         CBMTypeEmbedIter *out) {
    out->reg = reg;
    out->chain = false;
    out->key = bare;
    out->shadow = NULL;
    out->hash = fnv1a(bare);
    out->prev_type = -1;
    if (reg->type_qn_buckets && reg->type_qn_bucket_count > 0) {
        /* finalized: walk the embed chain (if built) then the post-finalize tail */
        if (reg->type_embed_buckets && reg->type_embed_bucket_count > 0) {
            int slot = (int)(out->hash & (uint64_t)(reg->type_embed_bucket_count - 1));
            out->chain_idx = reg->type_embed_buckets[slot];
        } else {
            out->chain_idx = -1;
        }
        out->tail_i = reg->type_qn_entry_count;
        out->tail_end = reg->type_count;
    } else {
        /* unfinalized: full linear scan over all types (identical candidate set) */
        out->chain_idx = -1;
        out->tail_i = 0;
        out->tail_end = reg->type_count;
    }
}

static int type_embed_next_local(CBMTypeEmbedIter *it) {
    const CBMTypeRegistry *reg = it->reg;
    while (it->chain_idx >= 0) {
        const CBMRegistryHashEntry *e = &reg->type_embed_entries[it->chain_idx];
        int p = e->payload_index;
        uint64_t h = e->hash;
        it->chain_idx = e->next_index;
        if (h != it->hash)
            continue; /* hash collision */
        if (p == it->prev_type)
            continue; /* same type, multiple matching embeds — yield once */
        it->prev_type = p;
        return p;
    }
    if (it->tail_i < it->tail_end)
        return it->tail_i++;
    return -1;
}

int cbm_type_embed_iter_next(CBMTypeEmbedIter *it) {
    for (;;) {
        int p = type_embed_next_local(it);
        if (p >= 0) {
            if (it->chain && type_shadowed(it->shadow, it->reg, p)) {
                continue;
            }
            return p;
        }
        if (!it->chain || !it->reg->fallback) {
            return -1;
        }
        const CBMTypeRegistry *next = it->reg->fallback;
        const char *key = it->key;
        const CBMTypeRegistry *shadow = it->shadow;
        cbm_registry_types_by_embedded_bare(next, key, it);
        it->chain = true;
        it->shadow = shadow;
    }
}

void cbm_registry_types_by_embedded_bare_chain(const CBMTypeRegistry *head, const char *bare,
                                               CBMTypeEmbedIter *out) {
    cbm_registry_types_by_embedded_bare(head, bare, out);
    out->chain = true;
    out->shadow = head;
}

void cbm_registry_free_funcs_by_short_name(const CBMTypeRegistry *reg, const char *short_name,
                                           CBMFreeFuncIter *out) {
    out->reg = reg;
    out->chain = false;
    out->key = short_name;
    out->shadow = NULL;
    out->hash = fnv1a(short_name);
    if (reg->func_qn_buckets && reg->func_qn_bucket_count > 0) {
        if (reg->ffunc_short_buckets && reg->ffunc_short_bucket_count > 0) {
            int slot = (int)(out->hash & (uint64_t)(reg->ffunc_short_bucket_count - 1));
            out->chain_idx = reg->ffunc_short_buckets[slot];
        } else {
            out->chain_idx = -1;
        }
        out->tail_i = reg->func_qn_entry_count;
        out->tail_end = reg->func_count;
    } else {
        out->chain_idx = -1;
        out->tail_i = 0;
        out->tail_end = reg->func_count;
    }
}

static int free_func_next_local(CBMFreeFuncIter *it) {
    const CBMTypeRegistry *reg = it->reg;
    while (it->chain_idx >= 0) {
        const CBMRegistryHashEntry *e = &reg->ffunc_short_entries[it->chain_idx];
        int p = e->payload_index;
        uint64_t h = e->hash;
        it->chain_idx = e->next_index;
        if (h != it->hash)
            continue;
        return p; /* each free func has one short_name → no dedup needed */
    }
    if (it->tail_i < it->tail_end)
        return it->tail_i++;
    return -1;
}

static void free_func_open_linear(const CBMTypeRegistry *reg, CBMFreeFuncIter *out) {
    out->reg = reg;
    out->hash = 0;
    out->chain_idx = -1;
    out->tail_i = 0;
    out->tail_end = reg->func_count;
}

int cbm_free_func_iter_next(CBMFreeFuncIter *it) {
    for (;;) {
        int p = free_func_next_local(it);
        if (p >= 0) {
            if (it->chain && func_shadowed(it->shadow, it->reg, p)) {
                continue;
            }
            return p;
        }
        if (!it->chain || !it->reg->fallback) {
            return -1;
        }
        const CBMTypeRegistry *next = it->reg->fallback;
        const char *key = it->key;
        const CBMTypeRegistry *shadow = it->shadow;
        if (key) {
            cbm_registry_free_funcs_by_short_name(next, key, it);
        } else {
            free_func_open_linear(next, it);
        }
        it->chain = true;
        it->key = key;
        it->shadow = shadow;
    }
}

void cbm_registry_free_funcs_by_short_name_chain(const CBMTypeRegistry *head,
                                                 const char *short_name, CBMFreeFuncIter *out) {
    cbm_registry_free_funcs_by_short_name(head, short_name, out);
    out->chain = true;
    out->shadow = head;
}

void cbm_registry_all_funcs_chain(const CBMTypeRegistry *head, CBMFreeFuncIter *out) {
    free_func_open_linear(head, out);
    out->chain = true;
    out->key = NULL;
    out->shadow = head;
}

void cbm_registry_methods(const CBMTypeRegistry *reg, const char *receiver_qn,
                          const char *method_name, CBMMethodIter *out) {
    memset(out, 0, sizeof(*out)); /* chain=false, shadow=NULL */
    out->reg = reg;
    out->receiver_qn = receiver_qn;
    out->method_name = method_name;
    out->chain_idx = -1;
    if (!reg || !receiver_qn || !method_name) {
        return;
    }
    out->hash = fnv1a_pair(receiver_qn, method_name);
    if (reg->method_buckets && reg->method_bucket_count > 0) {
        int slot = (int)(out->hash & (uint64_t)(reg->method_bucket_count - 1));
        out->chain_idx = reg->method_buckets[slot];
        out->tail_i = reg->func_qn_entry_count;
        out->tail_end = reg->func_count;
    } else {
        out->tail_i = 0;
        out->tail_end = reg->func_count;
    }
}

static int method_next_local(CBMMethodIter *it) {
    const CBMTypeRegistry *reg = it->reg;
    while (it->chain_idx >= 0) {
        const CBMRegistryHashEntry *e = &reg->method_entries[it->chain_idx];
        int p = e->payload_index;
        uint64_t h = e->hash;
        it->chain_idx = e->next_index;
        if (h != it->hash) {
            continue;
        }
        const CBMRegisteredFunc *f = &reg->funcs[p];
        if (f->receiver_type && f->short_name && strcmp(f->receiver_type, it->receiver_qn) == 0 &&
            strcmp(f->short_name, it->method_name) == 0) {
            return p;
        }
    }
    while (it->tail_i < it->tail_end) {
        int p = it->tail_i++;
        const CBMRegisteredFunc *f = &reg->funcs[p];
        if (f->receiver_type && f->short_name && strcmp(f->receiver_type, it->receiver_qn) == 0 &&
            strcmp(f->short_name, it->method_name) == 0) {
            return p;
        }
    }
    return -1;
}

int cbm_method_iter_next(CBMMethodIter *it) {
    if (!it || !it->reg || !it->receiver_qn || !it->method_name) {
        return -1;
    }
    for (;;) {
        int p = method_next_local(it);
        if (p >= 0) {
            if (it->chain && func_shadowed(it->shadow, it->reg, p)) {
                continue;
            }
            return p;
        }
        if (!it->chain || !it->reg->fallback) {
            return -1;
        }
        const CBMTypeRegistry *next = it->reg->fallback;
        const CBMTypeRegistry *shadow = it->shadow;
        cbm_registry_methods(next, it->receiver_qn, it->method_name, it);
        it->chain = true;
        it->shadow = shadow;
    }
}

void cbm_registry_methods_chain(const CBMTypeRegistry *head, const char *receiver_qn,
                                const char *method_name, CBMMethodIter *out) {
    cbm_registry_methods(head, receiver_qn, method_name, out);
    out->chain = true;
    out->shadow = head;
}

CBMRegisteredFunc *cbm_registry_func_for_update(CBMTypeRegistry *head, const char *qualified_name) {
    if (!head || !qualified_name || head->read_only) {
        return NULL;
    }
    const CBMRegisteredFunc *own = lookup_func_self(head, qualified_name);
    if (own) {
        return (CBMRegisteredFunc *)own;
    }
    for (const CBMTypeRegistry *r = head->fallback; r; r = r->fallback) {
        const CBMRegisteredFunc *base = lookup_func_self(r, qualified_name);
        if (base) {
            int before = head->func_count;
            cbm_registry_add_func(head, *base);
            if (head->func_count == before + 1) {
                return &head->funcs[before];
            }
            return NULL;
        }
    }
    return NULL;
}

CBMRegisteredType *cbm_registry_type_for_update(CBMTypeRegistry *head, const char *qualified_name) {
    if (!head || !qualified_name || head->read_only) {
        return NULL;
    }
    const CBMRegisteredType *own = lookup_type_self(head, qualified_name);
    if (own) {
        return (CBMRegisteredType *)own;
    }
    for (const CBMTypeRegistry *r = head->fallback; r; r = r->fallback) {
        const CBMRegisteredType *base = lookup_type_self(r, qualified_name);
        if (base) {
            CBMRegisteredType copy = *base;
            /* Field refinements overwrite entries in this array. The type
             * objects remain immutable, but the writable overlay must own
             * the pointer array rather than mutate its shared fallback. */
            if (base->field_types) {
                size_t count = 0;
                /* Types are parallel to names; a named field may have no
                 * type, so an interior NULL does not terminate that array. */
                while (base->field_names ? base->field_names[count] != NULL
                                         : base->field_types[count] != NULL) {
                    count++;
                }
                const CBMType **field_types = (const CBMType **)cbm_arena_alloc(
                    head->arena, (count + 1) * sizeof(*field_types));
                if (!field_types) {
                    return NULL;
                }
                memcpy(field_types, base->field_types, (count + 1) * sizeof(*field_types));
                copy.field_types = field_types;
            }
            int before = head->type_count;
            cbm_registry_add_type(head, copy);
            if (head->type_count == before + 1) {
                return &head->types[before];
            }
            return NULL;
        }
    }
    return NULL;
}

void cbm_registry_finalize_into(CBMTypeRegistry *reg, CBMArena *idx_arena) {
    if (!reg || !idx_arena)
        return;
    build_qn_index(reg, idx_arena, /*for_funcs=*/true);
    build_qn_index(reg, idx_arena, /*for_funcs=*/false);
    build_method_index(reg, idx_arena);
    build_type_embed_index(reg, idx_arena);
    build_ffunc_short_index(reg, idx_arena);
    build_type_short_index(reg, idx_arena);
}

void cbm_registry_index_types_into(CBMTypeRegistry *reg, CBMArena *idx_arena) {
    if (!reg || !idx_arena)
        return;
    bool first = reg->index_first_registered;
    reg->index_first_registered = true;
    build_qn_index(reg, idx_arena, /*for_funcs=*/false);
    build_type_short_index(reg, idx_arena);
    reg->index_first_registered = first;
}

CBMRegisteredFunc *cbm_registry_first_own_func(CBMTypeRegistry *reg, const char *qualified_name) {
    if (!reg || !qualified_name) {
        return NULL;
    }
    int indexed = 0, lowest = -1;
    if (reg->func_qn_buckets && reg->func_qn_bucket_count > 0) {
        indexed = reg->func_qn_entry_count;
        uint64_t h = fnv1a(qualified_name);
        int slot = (int)(h & (uint64_t)(reg->func_qn_bucket_count - 1));
        for (int idx = reg->func_qn_buckets[slot]; idx >= 0;
             idx = reg->func_qn_entries[idx].next_index) {
            CBM_LSP_WORK(1);
            int p = reg->func_qn_entries[idx].payload_index;
            if (reg->func_qn_entries[idx].hash == h && reg->funcs[p].qualified_name &&
                strcmp(reg->funcs[p].qualified_name, qualified_name) == 0 &&
                (lowest < 0 || p < lowest)) {
                lowest = p;
            }
        }
    }
    if (lowest < 0)
        lowest = tail_first_func(reg, indexed, qualified_name);
    return lowest >= 0 ? &reg->funcs[lowest] : NULL;
}

CBMRegisteredType *cbm_registry_first_own_type(CBMTypeRegistry *reg, const char *qualified_name) {
    if (!reg || !qualified_name) {
        return NULL;
    }
    int indexed = 0, lowest = -1;
    if (reg->type_qn_buckets && reg->type_qn_bucket_count > 0) {
        indexed = reg->type_qn_entry_count;
        uint64_t h = fnv1a(qualified_name);
        int slot = (int)(h & (uint64_t)(reg->type_qn_bucket_count - 1));
        for (int idx = reg->type_qn_buckets[slot]; idx >= 0;
             idx = reg->type_qn_entries[idx].next_index) {
            CBM_LSP_WORK(1);
            int p = reg->type_qn_entries[idx].payload_index;
            if (reg->type_qn_entries[idx].hash == h && reg->types[p].qualified_name &&
                strcmp(reg->types[p].qualified_name, qualified_name) == 0 &&
                (lowest < 0 || p < lowest)) {
                lowest = p;
            }
        }
    }
    if (lowest < 0)
        lowest = tail_first_type(reg, indexed, qualified_name);
    return lowest >= 0 ? &reg->types[lowest] : NULL;
}

void cbm_registry_finalize(CBMTypeRegistry *reg) {
    if (!reg)
        return;
    cbm_registry_finalize_into(reg, reg->arena);
}

void cbm_registry_init(CBMTypeRegistry *reg, CBMArena *arena) {
    memset(reg, 0, sizeof(CBMTypeRegistry));
    reg->arena = arena;
}

void cbm_registry_add_func(CBMTypeRegistry *reg, CBMRegisteredFunc func) {
    if (reg->read_only) {
        return; /* sealed Tier-2 shared registry: refuse post-finalize mutation (O(n^2)+race guard)
                 */
    }
    if (reg->func_count >= reg->func_cap) {
        int new_cap = reg->func_cap == 0 ? 64 : reg->func_cap * 2;
        CBMRegisteredFunc *new_items = (CBMRegisteredFunc *)cbm_arena_alloc(
            reg->arena, (size_t)new_cap * sizeof(CBMRegisteredFunc));
        if (!new_items)
            return;
        if (reg->funcs && reg->func_count > 0) {
            memcpy(new_items, reg->funcs, (size_t)reg->func_count * sizeof(CBMRegisteredFunc));
        }
        reg->funcs = new_items;
        reg->func_cap = new_cap;
    }
    reg->funcs[reg->func_count++] = func;
    tail_sync_funcs(reg);
}

void cbm_registry_add_type(CBMTypeRegistry *reg, CBMRegisteredType type) {
    if (reg->read_only) {
        return; /* sealed Tier-2 shared registry: refuse post-finalize mutation (O(n^2)+race guard)
                 */
    }
    if (reg->type_count >= reg->type_cap) {
        int new_cap = reg->type_cap == 0 ? 64 : reg->type_cap * 2;
        CBMRegisteredType *new_items = (CBMRegisteredType *)cbm_arena_alloc(
            reg->arena, (size_t)new_cap * sizeof(CBMRegisteredType));
        if (!new_items)
            return;
        if (reg->types && reg->type_count > 0) {
            memcpy(new_items, reg->types, (size_t)reg->type_count * sizeof(CBMRegisteredType));
        }
        reg->types = new_items;
        reg->type_cap = new_cap;
    }
    reg->types[reg->type_count++] = type;
    tail_sync_types(reg);
}

/* Whether the file behind `vis` may see an entry registered from `origin`
 * (CBMRegistryVisibility; no hook or no origin: yes). */
static bool registry_entry_visible(const CBMRegistryVisibility *vis, const char *origin) {
    return !vis || !vis->visible || !origin || vis->visible(vis->ud, origin);
}

static bool method_entry_matches(const CBMRegisteredFunc *f, const char *receiver_qn,
                                 const char *method_name, const CBMRegistryVisibility *vis) {
    return f->receiver_type && f->short_name && strcmp(f->receiver_type, receiver_qn) == 0 &&
           strcmp(f->short_name, method_name) == 0 &&
           registry_entry_visible(vis, f->origin_module);
}

static const CBMRegisteredFunc *lookup_method_self(const CBMTypeRegistry *reg,
                                                   const char *receiver_qn,
                                                   const char *method_name,
                                                   const CBMRegistryVisibility *vis) {
    // Hashed path when registry is finalized.
    if (reg->method_buckets && reg->method_bucket_count > 0) {
        uint64_t h = fnv1a_pair(receiver_qn, method_name);
        int slot = (int)(h & (uint64_t)(reg->method_bucket_count - 1));
        for (int idx = reg->method_buckets[slot]; idx >= 0;
             idx = reg->method_entries[idx].next_index) {
            CBM_LSP_WORK(1);
            if (reg->method_entries[idx].hash != h)
                continue;
            const CBMRegisteredFunc *f = &reg->funcs[reg->method_entries[idx].payload_index];
            if (method_entry_matches(f, receiver_qn, method_name, vis)) {
                return f;
            }
        }
        /* Funcs added AFTER finalize are not in the buckets — scan only that
         * tail (func_qn_entry_count == func_count at finalize time) so
         * post-finalize additions stay visible instead of silently vanishing. */
        for (int i = reg->func_qn_entry_count; i < reg->func_count; i++) {
            const CBMRegisteredFunc *f = &reg->funcs[i];
            CBM_LSP_WORK(1);
            if (method_entry_matches(f, receiver_qn, method_name, vis)) {
                return f;
            }
        }
        return NULL;
    }

    for (int i = 0; i < reg->func_count; i++) {
        const CBMRegisteredFunc *f = &reg->funcs[i];
        CBM_LSP_WORK(1);
        if (method_entry_matches(f, receiver_qn, method_name, vis)) {
            return f;
        }
    }
    return NULL;
}

/* The chain is walked from the head with the head's visibility: a fallback's
 * own `visibility` is never read. */
const CBMRegisteredFunc *cbm_registry_lookup_method(const CBMTypeRegistry *reg,
                                                    const char *receiver_qn,
                                                    const char *method_name) {
    if (!reg || !receiver_qn || !method_name)
        return NULL;
    const CBMRegistryVisibility *vis = reg->visibility;
    for (const CBMTypeRegistry *r = reg; r; r = r->fallback) {
        const CBMRegisteredFunc *f = lookup_method_self(r, receiver_qn, method_name, vis);
        if (f) {
            return f;
        }
    }
    return NULL;
}

static const CBMRegisteredType *lookup_type_self_vis(const CBMTypeRegistry *reg,
                                                     const char *qualified_name,
                                                     const CBMRegistryVisibility *vis) {
    if (reg->type_qn_buckets && reg->type_qn_bucket_count > 0) {
        uint64_t h = fnv1a(qualified_name);
        int slot = (int)(h & (uint64_t)(reg->type_qn_bucket_count - 1));
        for (int idx = reg->type_qn_buckets[slot]; idx >= 0;
             idx = reg->type_qn_entries[idx].next_index) {
            CBM_LSP_WORK(1);
            if (reg->type_qn_entries[idx].hash != h)
                continue;
            int p = reg->type_qn_entries[idx].payload_index;
            if (reg->types[p].qualified_name &&
                strcmp(reg->types[p].qualified_name, qualified_name) == 0 &&
                registry_entry_visible(vis, reg->types[p].origin_module)) {
                return &reg->types[p];
            }
        }
        /* Tail-scan types added after finalize (see lookup_method_self). */
        for (int row = tail_first_type(reg, reg->type_qn_entry_count, qualified_name); row >= 0;
             row = tail_first_type(reg, row + 1, qualified_name)) {
            if (registry_entry_visible(vis, reg->types[row].origin_module)) {
                return &reg->types[row];
            }
        }
        return NULL;
    }

    for (int row = tail_first_type(reg, 0, qualified_name); row >= 0;
         row = tail_first_type(reg, row + 1, qualified_name)) {
        if (registry_entry_visible(vis, reg->types[row].origin_module)) {
            return &reg->types[row];
        }
    }
    return NULL;
}

static const CBMRegisteredType *lookup_type_self(const CBMTypeRegistry *reg,
                                                 const char *qualified_name) {
    return lookup_type_self_vis(reg, qualified_name, NULL);
}

const CBMRegisteredType *cbm_registry_lookup_type(const CBMTypeRegistry *reg,
                                                  const char *qualified_name) {
    if (!reg || !qualified_name)
        return NULL;
    const CBMRegistryVisibility *vis = reg->visibility;
    for (const CBMTypeRegistry *r = reg; r; r = r->fallback) {
        const CBMRegisteredType *t = lookup_type_self_vis(r, qualified_name, vis);
        if (t) {
            return t;
        }
    }
    return NULL;
}

static const CBMRegisteredFunc *lookup_func_self_vis(const CBMTypeRegistry *reg,
                                                     const char *qualified_name,
                                                     const CBMRegistryVisibility *vis) {
    if (reg->func_qn_buckets && reg->func_qn_bucket_count > 0) {
        uint64_t h = fnv1a(qualified_name);
        int slot = (int)(h & (uint64_t)(reg->func_qn_bucket_count - 1));
        for (int idx = reg->func_qn_buckets[slot]; idx >= 0;
             idx = reg->func_qn_entries[idx].next_index) {
            CBM_LSP_WORK(1);
            if (reg->func_qn_entries[idx].hash != h)
                continue;
            int p = reg->func_qn_entries[idx].payload_index;
            if (reg->funcs[p].qualified_name &&
                strcmp(reg->funcs[p].qualified_name, qualified_name) == 0 &&
                registry_entry_visible(vis, reg->funcs[p].origin_module)) {
                return &reg->funcs[p];
            }
        }
        /* Tail-scan funcs added after finalize (see lookup_method_self). */
        for (int row = tail_first_func(reg, reg->func_qn_entry_count, qualified_name); row >= 0;
             row = tail_first_func(reg, row + 1, qualified_name)) {
            if (registry_entry_visible(vis, reg->funcs[row].origin_module)) {
                return &reg->funcs[row];
            }
        }
        return NULL;
    }

    for (int row = tail_first_func(reg, 0, qualified_name); row >= 0;
         row = tail_first_func(reg, row + 1, qualified_name)) {
        if (registry_entry_visible(vis, reg->funcs[row].origin_module)) {
            return &reg->funcs[row];
        }
    }
    return NULL;
}

static const CBMRegisteredFunc *lookup_func_self(const CBMTypeRegistry *reg,
                                                 const char *qualified_name) {
    return lookup_func_self_vis(reg, qualified_name, NULL);
}

const CBMRegisteredFunc *cbm_registry_lookup_func(const CBMTypeRegistry *reg,
                                                  const char *qualified_name) {
    if (!reg || !qualified_name)
        return NULL;
    const CBMRegistryVisibility *vis = reg->visibility;
    for (const CBMTypeRegistry *r = reg; r; r = r->fallback) {
        const CBMRegisteredFunc *f = lookup_func_self_vis(r, qualified_name, vis);
        if (f) {
            return f;
        }
    }
    return NULL;
}

/* lookup_func_self_vis's walk, collecting the matches up to one more than
 * `cap` (see cbm_registry_lookup_funcs). */
static int lookup_funcs_self_vis(const CBMTypeRegistry *reg, const char *qualified_name,
                                 const CBMRegistryVisibility *vis, const CBMRegisteredFunc **out,
                                 int cap) {
    int n = 0;
    if (reg->func_qn_buckets && reg->func_qn_bucket_count > 0) {
        uint64_t h = fnv1a(qualified_name);
        int slot = (int)(h & (uint64_t)(reg->func_qn_bucket_count - 1));
        for (int idx = reg->func_qn_buckets[slot]; idx >= 0;
             idx = reg->func_qn_entries[idx].next_index) {
            CBM_LSP_WORK(1);
            if (n > cap)
                return n;
            if (reg->func_qn_entries[idx].hash != h)
                continue;
            int p = reg->func_qn_entries[idx].payload_index;
            if (reg->funcs[p].qualified_name &&
                strcmp(reg->funcs[p].qualified_name, qualified_name) == 0 &&
                registry_entry_visible(vis, reg->funcs[p].origin_module)) {
                if (n < cap)
                    out[n] = &reg->funcs[p];
                n++;
            }
        }
        for (int row = tail_first_func(reg, reg->func_qn_entry_count, qualified_name);
             row >= 0 && n <= cap; row = tail_first_func(reg, row + 1, qualified_name)) {
            if (registry_entry_visible(vis, reg->funcs[row].origin_module)) {
                if (n < cap)
                    out[n] = &reg->funcs[row];
                n++;
            }
        }
        return n;
    }
    for (int row = tail_first_func(reg, 0, qualified_name); row >= 0 && n <= cap;
         row = tail_first_func(reg, row + 1, qualified_name)) {
        if (registry_entry_visible(vis, reg->funcs[row].origin_module)) {
            if (n < cap)
                out[n] = &reg->funcs[row];
            n++;
        }
    }
    return n;
}

int cbm_registry_lookup_funcs(const CBMTypeRegistry *reg, const char *qualified_name,
                              const CBMRegisteredFunc **out, int cap) {
    if (!reg || !qualified_name || (cap > 0 && !out))
        return 0;
    const CBMRegistryVisibility *vis = reg->visibility;
    for (const CBMTypeRegistry *r = reg; r; r = r->fallback) {
        int n = lookup_funcs_self_vis(r, qualified_name, vis, out, cap);
        if (n > 0) {
            return n;
        }
    }
    return 0;
}

const char *cbm_registry_type_under(const CBMTypeRegistry *reg, CBMArena *arena, const char *prefix,
                                    const char *name) {
    enum { QN_BUF = 4096 };
    char buf[QN_BUF];
    if (!prefix || !prefix[0] || !name) {
        return NULL;
    }
    int n = snprintf(buf, sizeof(buf), "%s.%s", prefix, name);
    if (n <= 0 || (size_t)n >= sizeof(buf) || !cbm_registry_lookup_type(reg, buf)) {
        return NULL;
    }
    return cbm_arena_strdup(arena, buf);
}

const CBMRegisteredType *cbm_registry_resolve_alias(const CBMTypeRegistry *reg,
                                                    const char *type_qn) {
    if (!reg || !type_qn)
        return NULL;
    const CBMRegisteredType *rt = cbm_registry_lookup_type(reg, type_qn);
    for (int i = 0; i < 16 && rt && rt->alias_of; i++) {
        const CBMRegisteredType *next = cbm_registry_lookup_type(reg, rt->alias_of);
        if (!next)
            return rt;
        rt = next;
    }
    return rt;
}

const CBMRegisteredFunc *cbm_registry_lookup_method_aliased(const CBMTypeRegistry *reg,
                                                            const char *receiver_qn,
                                                            const char *method_name) {
    if (!reg || !receiver_qn || !method_name)
        return NULL;

    // Direct lookup first
    const CBMRegisteredFunc *f = cbm_registry_lookup_method(reg, receiver_qn, method_name);
    if (f)
        return f;

    // Follow alias chain
    const CBMRegisteredType *rt = cbm_registry_lookup_type(reg, receiver_qn);
    for (int i = 0; i < 16 && rt && rt->alias_of; i++) {
        f = cbm_registry_lookup_method(reg, rt->alias_of, method_name);
        if (f)
            return f;
        rt = cbm_registry_lookup_type(reg, rt->alias_of);
    }
    return NULL;
}

/* Binary search of a sorted string array; -1 when absent. The key is `prefix`
 * alone (name == NULL) or `prefix.name`, compared without building it. */
static int registry_bsearch_qn(const char *const *arr, int count, const char *prefix,
                               const char *name) {
    size_t prefix_len = strlen(prefix);
    int lo = 0;
    int hi = count - 1;
    while (lo <= hi) {
        int mid = lo + (hi - lo) / 2;
        const char *s = arr[mid];
        int cmp = strncmp(s, prefix, prefix_len);
        if (cmp == 0) {
            const char *rest = s + prefix_len;
            if (!name) {
                cmp = *rest ? 1 : 0;
            } else if (*rest != '.') {
                cmp = (unsigned char)*rest - (unsigned char)'.';
            } else {
                cmp = strcmp(rest + 1, name);
            }
        }
        if (cmp == 0)
            return mid;
        if (cmp < 0)
            lo = mid + 1;
        else
            hi = mid - 1;
    }
    return -1;
}

bool cbm_registry_is_module(const CBMTypeRegistry *reg, const char *module_qn) {
    if (!module_qn)
        return false;
    for (const CBMTypeRegistry *r = reg; r; r = r->fallback) {
        CBM_LSP_WORK(1);
        if (r->module_qns &&
            registry_bsearch_qn(r->module_qns, r->module_count, module_qn, NULL) >= 0)
            return true;
    }
    return false;
}

const char *cbm_registry_call_forms(const CBMTypeRegistry *reg, const char *qn) {
    while (reg && reg->call_form_count == 0)
        reg = reg->fallback;
    CBM_LSP_WORK(1);
    int at =
        reg && qn ? registry_bsearch_qn(reg->call_form_qns, reg->call_form_count, qn, NULL) : -1;
    return at >= 0 ? reg->call_forms[at] : NULL;
}

bool cbm_registry_is_external(const CBMTypeRegistry *reg, const char *qn) {
    while (reg && !reg->module_external)
        reg = reg->fallback;
    char scope[1024];
    size_t len = reg && qn ? strlen(qn) : 0;
    if (len == 0 || len >= sizeof(scope))
        return false;
    memcpy(scope, qn, len + 1);
    for (char *dot = strrchr(scope, '.'); dot; dot = strrchr(scope, '.')) {
        *dot = '\0';
        CBM_LSP_WORK(1);
        int at = registry_bsearch_qn(reg->module_qns, reg->module_count, scope, NULL);
        if (at >= 0)
            return reg->module_external[at];
    }
    return false;
}

const char *cbm_registry_lookup_export(const CBMTypeRegistry *reg, const char *module_qn,
                                       const char *name) {
    if (!module_qn || !name)
        return NULL;
    for (const CBMTypeRegistry *r = reg; r; r = r->fallback) {
        CBM_LSP_WORK(1);
        if (!r->export_keys)
            continue;
        int i = registry_bsearch_qn(r->export_keys, r->export_count, module_qn, name);
        if (i >= 0)
            return r->export_targets[i];
    }
    return NULL;
}

const CBMRegisteredFunc *cbm_registry_lookup_symbol(const CBMTypeRegistry *reg,
                                                    const char *package_qn, const char *name) {
    if (!reg || !package_qn || !name)
        return NULL;

    // Build expected QN: package_qn.name
    size_t pkg_len = strlen(package_qn);
    size_t name_len = strlen(name);
    size_t total_len = pkg_len + 1 + name_len;

    char buf[512];
    if (total_len >= sizeof(buf))
        return NULL;

    memcpy(buf, package_qn, pkg_len);
    buf[pkg_len] = '.';
    memcpy(buf + pkg_len + 1, name, name_len);
    buf[total_len] = '\0';

    return cbm_registry_lookup_func(reg, buf);
}

/* A stable total order, independent of qsort's treatment of equal keys. */
static int registry_qn_entry_cmp(const void *left, const void *right) {
    const CBMRegistryQNEntry *a = left;
    const CBMRegistryQNEntry *b = right;
    int cmp = strcmp(a->qualified_name, b->qualified_name);
    return cmp ? cmp : (a->func_index > b->func_index) - (a->func_index < b->func_index);
}

#ifdef CBM_ENABLE_TEST_SEAMS
static _Thread_local int registry_qn_order_allocations_left = -1;
void cbm_registry_test_qn_order_fail_after(int successful_allocations) {
    registry_qn_order_allocations_left = successful_allocations;
}
#endif

void cbm_registry_build_func_qn_order(CBMTypeRegistry *reg, CBMArena *arena) {
    if (!reg || !arena || reg->read_only)
        return;
    /* A failed rebuild must not leave an old snapshot authoritative. */
    reg->func_qn_sorted = NULL;
    reg->func_qn_sorted_count = 0;
    reg->func_qn_sorted_upto = 0;
    if (reg->func_count <= 0 ||
        (size_t)reg->func_count > (SIZE_MAX - 7) / sizeof(CBMRegistryQNEntry))
        return;
#ifdef CBM_ENABLE_TEST_SEAMS
    if (registry_qn_order_allocations_left == 0)
        return;
    if (registry_qn_order_allocations_left > 0)
        registry_qn_order_allocations_left--;
#endif
    CBMRegistryQNEntry *sorted = cbm_arena_alloc(arena, (size_t)reg->func_count * sizeof(*sorted));
    if (!sorted)
        return;
    int count = 0;
    for (int i = 0; i < reg->func_count; i++) {
        if (reg->funcs[i].qualified_name) {
            sorted[count].qualified_name = reg->funcs[i].qualified_name;
            sorted[count].func_index = i;
            count++;
        }
    }
    qsort(sorted, (size_t)count, sizeof(*sorted), registry_qn_entry_cmp);
    reg->func_qn_sorted = sorted;
    reg->func_qn_sorted_count = count;
    reg->func_qn_sorted_upto = reg->func_count;
}

static bool registry_link_has_func_qn_prefix(const CBMTypeRegistry *reg, const char *prefix,
                                             size_t length, uint64_t *visits) {
    int scan_from = 0;
    if (reg->func_qn_sorted && reg->func_qn_sorted_upto <= reg->func_count) {
        int lo = 0, hi = reg->func_qn_sorted_count;
        while (lo < hi) {
            int mid = lo + (hi - lo) / 2;
            if (visits)
                (*visits)++;
            if (strcmp(reg->func_qn_sorted[mid].qualified_name, prefix) < 0)
                lo = mid + 1;
            else
                hi = mid;
        }
        if (lo < reg->func_qn_sorted_count) {
            if (visits)
                (*visits)++;
            if (strncmp(reg->func_qn_sorted[lo].qualified_name, prefix, length) == 0)
                return true;
        }
        scan_from = reg->func_qn_sorted_upto;
    }
    for (int i = scan_from; i < reg->func_count; i++) {
        if (visits)
            (*visits)++;
        const char *qn = reg->funcs[i].qualified_name;
        if (qn && strncmp(qn, prefix, length) == 0)
            return true;
    }
    return false;
}

bool cbm_registry_has_func_qn_prefix(const CBMTypeRegistry *reg, const char *prefix,
                                     uint64_t *visits) {
    if (!prefix)
        return false;
    size_t length = strlen(prefix);
    /* The old iterator omits shadowed fallback QNs, whose equal head QN has
     * the same prefix answer. This boolean union needs no winner selection. */
    for (const CBMTypeRegistry *link = reg; link; link = link->fallback) {
        if (registry_link_has_func_qn_prefix(link, prefix, length, visits))
            return true;
    }
    return false;
}

static int registry_type_qn_entry_cmp(const void *left, const void *right) {
    const CBMRegistryTypeQNEntry *a = left;
    const CBMRegistryTypeQNEntry *b = right;
    int cmp = strcmp(a->qualified_name, b->qualified_name);
    return cmp ? cmp : (a->type_index > b->type_index) - (a->type_index < b->type_index);
}

#ifdef CBM_ENABLE_TEST_SEAMS
static _Thread_local int registry_type_qn_order_allocations_left = -1;
static _Thread_local int registry_qn_prefix_block_allocations_left = -1;
void cbm_registry_test_type_qn_order_fail_after(int successful_allocations) {
    registry_type_qn_order_allocations_left = successful_allocations;
}
void cbm_registry_test_qn_prefix_block_fail_after(int successful_allocations) {
    registry_qn_prefix_block_allocations_left = successful_allocations;
}
#endif

void cbm_registry_build_type_qn_order(CBMTypeRegistry *reg, CBMArena *arena) {
    if (!reg || !arena || reg->read_only)
        return;
    reg->type_qn_sorted = NULL;
    reg->type_qn_sorted_count = 0;
    reg->type_qn_sorted_upto = 0;
    if (!reg->types || reg->type_count <= 0 ||
        (size_t)reg->type_count > (SIZE_MAX - 7) / sizeof(CBMRegistryTypeQNEntry))
        return;
#ifdef CBM_ENABLE_TEST_SEAMS
    if (registry_type_qn_order_allocations_left == 0)
        return;
    if (registry_type_qn_order_allocations_left > 0)
        registry_type_qn_order_allocations_left--;
#endif
    CBMRegistryTypeQNEntry *sorted =
        cbm_arena_alloc(arena, (size_t)reg->type_count * sizeof(*sorted));
    if (!sorted)
        return;
    int count = 0;
    for (int i = 0; i < reg->type_count; i++) {
        if (reg->types[i].qualified_name) {
            sorted[count].qualified_name = reg->types[i].qualified_name;
            sorted[count].type_index = i;
            count++;
        }
    }
    qsort(sorted, (size_t)count, sizeof(*sorted), registry_type_qn_entry_cmp);
    reg->type_qn_sorted = sorted;
    reg->type_qn_sorted_count = count;
    reg->type_qn_sorted_upto = reg->type_count;
}

bool cbm_registry_type_shadowed(const CBMTypeRegistry *head, const CBMTypeRegistry *reg,
                                int index) {
    return reg && reg->types && index >= 0 && index < reg->type_count &&
           type_shadowed(head, reg, index);
}

static const char *registry_prefix_sorted_qn(const CBMQNPrefixIter *it, int index) {
    return it->types ? it->reg->type_qn_sorted[index].qualified_name
                     : it->reg->func_qn_sorted[index].qualified_name;
}

static int registry_prefix_sorted_index(const CBMQNPrefixIter *it, int index) {
    return it->types ? it->reg->type_qn_sorted[index].type_index
                     : it->reg->func_qn_sorted[index].func_index;
}

static int registry_prefix_index_cmp(const void *left, const void *right) {
    int a = *(const int *)left, b = *(const int *)right;
    return (a > b) - (a < b);
}

/* Count/fill the exact range. For a direct query, jump over dotted subtrees
 * with a binary upper bound on the prefix INCLUDING its separating dot. The
 * undotted siblings A-b and AB must remain visible around A.child. */
static int registry_prefix_collect(CBMQNPrefixIter *it, int start, int sorted_count, int covered,
                                   int *indices, int capacity) {
    int count = 0;
    for (int pos = start; pos < sorted_count;) {
        const char *qn = registry_prefix_sorted_qn(it, pos);
        it->visits++;
        if (!qn)
            return -1;
        if (strncmp(qn, it->prefix, it->prefix_len) != 0)
            break;
        const char *dot = it->direct_only ? strchr(qn + it->prefix_len, '.') : NULL;
        if (dot) {
            size_t subtree_len = (size_t)(dot - qn) + 1;
            int lo = pos + 1, hi = sorted_count;
            while (lo < hi) {
                int mid = lo + (hi - lo) / 2;
                const char *candidate = registry_prefix_sorted_qn(it, mid);
                it->visits++;
                if (!candidate)
                    return -1;
                if (strncmp(candidate, qn, subtree_len) <= 0)
                    lo = mid + 1;
                else
                    hi = mid;
            }
            pos = lo;
            continue;
        }
        int index = registry_prefix_sorted_index(it, pos++);
        if (index < 0 || index >= covered || (indices && count >= capacity))
            return -1;
        if (indices)
            indices[count] = index;
        count++;
    }
    return count;
}

static bool registry_prefix_open(const CBMTypeRegistry *reg, const char *prefix, bool direct_only,
                                 bool types, CBMArena *scratch, CBMQNPrefixIter *out) {
    if (!out)
        return false;
    memset(out, 0, sizeof(*out));
    out->reg = reg;
    out->prefix = prefix;
    out->types = types;
    out->direct_only = direct_only;
    if (!reg || !prefix || (types ? !reg->types : !reg->funcs))
        return true;
    out->prefix_len = strlen(prefix);
    int total = types ? reg->type_count : reg->func_count;
    out->tail_end = total > 0 ? total : 0;
    int covered = types ? reg->type_qn_sorted_upto : reg->func_qn_sorted_upto;
    int sorted_count = types ? reg->type_qn_sorted_count : reg->func_qn_sorted_count;
    bool has_order = types ? reg->type_qn_sorted != NULL : reg->func_qn_sorted != NULL;
    if (!has_order || covered < 0 || covered > total || sorted_count < 0 || sorted_count > covered)
        return true; /* initialized full-link fallback */

    int lo = 0, hi = sorted_count;
    while (lo < hi) {
        int mid = lo + (hi - lo) / 2;
        const char *qn = registry_prefix_sorted_qn(out, mid);
        out->visits++;
        if (!qn)
            return true;
        if (strcmp(qn, prefix) < 0)
            lo = mid + 1;
        else
            hi = mid;
    }
    int count = registry_prefix_collect(out, lo, sorted_count, covered, NULL, 0);
    if (count < 0)
        return true;
    if (count == 0) {
        out->tail_i = covered;
        return true;
    }
    if (!scratch || (size_t)count > (SIZE_MAX - 7) / sizeof(int))
        return true;
#ifdef CBM_ENABLE_TEST_SEAMS
    if (registry_qn_prefix_block_allocations_left == 0)
        return true;
    if (registry_qn_prefix_block_allocations_left > 0)
        registry_qn_prefix_block_allocations_left--;
#endif
    int *indices = cbm_arena_alloc(scratch, (size_t)count * sizeof(*indices));
    if (!indices ||
        registry_prefix_collect(out, lo, sorted_count, covered, indices, count) != count)
        return true;
    qsort(indices, (size_t)count, sizeof(*indices), registry_prefix_index_cmp);
    /* Publish only a complete block; every earlier return scans from zero. */
    out->indices = indices;
    out->count = count;
    out->tail_i = covered;
    return true;
}

bool cbm_registry_types_with_qn_prefix(const CBMTypeRegistry *reg, const char *prefix,
                                       bool direct_only, CBMArena *scratch, CBMQNPrefixIter *out) {
    return registry_prefix_open(reg, prefix, direct_only, true, scratch, out);
}

bool cbm_registry_funcs_with_qn_prefix(const CBMTypeRegistry *reg, const char *prefix,
                                       bool direct_only, CBMArena *scratch, CBMQNPrefixIter *out) {
    return registry_prefix_open(reg, prefix, direct_only, false, scratch, out);
}

int cbm_qn_prefix_iter_next(CBMQNPrefixIter *it) {
    if (!it || !it->reg || !it->prefix)
        return -1;
    if (it->pos < it->count)
        return it->indices[it->pos++];
    while (it->tail_i < it->tail_end) {
        int index = it->tail_i++;
        const char *qn =
            it->types ? it->reg->types[index].qualified_name : it->reg->funcs[index].qualified_name;
        it->visits++;
        if (qn && strncmp(qn, it->prefix, it->prefix_len) == 0 &&
            (!it->direct_only || !strchr(qn + it->prefix_len, '.')))
            return index;
    }
    return -1;
}

// Count parameters in a FUNC signature.
static int count_func_params(const CBMRegisteredFunc *f) {
    if (!f || !f->signature || f->signature->kind != CBM_TYPE_FUNC)
        return -1;
    if (!f->signature->data.func.param_types)
        return 0;
    int count = 0;
    while (f->signature->data.func.param_types[count])
        count++;
    return count;
}

const CBMRegisteredFunc *cbm_registry_lookup_method_by_args(const CBMTypeRegistry *reg,
                                                            const char *receiver_qn,
                                                            const char *method_name,
                                                            int arg_count) {
    if (!reg || !receiver_qn || !method_name)
        return NULL;

    const CBMRegisteredFunc *first_match = NULL;
    const CBMRegisteredFunc *range_match = NULL;

    // Hashed path when finalized: walk only the (receiver,name) overload chain
    // instead of every registered func. The chain holds exactly the funcs whose
    // (receiver_type, short_name) hash to this key, so results are identical to
    // the linear scan below — just O(overloads) instead of O(func_count). This
    // matters on project-wide registries: a header with thousands of method
    // calls × tens of thousands of registered funcs was O(calls×funcs) (#410).
    if (reg->method_buckets && reg->method_bucket_count > 0) {
        // The chain is in descending registration order, but the linear scan
        // resolves ties by LOWEST registration index (first exact match, else
        // first range match, else first match). Track the lowest index in each
        // category so the hashed path returns the identical func.
        int exact_pi = -1, range_pi = -1, first_pi = -1;
        uint64_t h = fnv1a_pair(receiver_qn, method_name);
        int slot = (int)(h & (uint64_t)(reg->method_bucket_count - 1));
        for (int idx = reg->method_buckets[slot]; idx >= 0;
             idx = reg->method_entries[idx].next_index) {
            if (reg->method_entries[idx].hash != h)
                continue;
            int pi = reg->method_entries[idx].payload_index;
            const CBMRegisteredFunc *f = &reg->funcs[pi];
            if (!f->receiver_type || !f->short_name || strcmp(f->receiver_type, receiver_qn) != 0 ||
                strcmp(f->short_name, method_name) != 0)
                continue;
            if (first_pi < 0 || pi < first_pi)
                first_pi = pi;
            int pc = count_func_params(f);
            if (pc == arg_count) {
                if (exact_pi < 0 || pi < exact_pi)
                    exact_pi = pi;
                continue;
            }
            int min_pc = (f->min_params >= 0) ? f->min_params : pc;
            if (arg_count >= min_pc && arg_count <= pc) {
                if (range_pi < 0 || pi < range_pi)
                    range_pi = pi;
            }
        }
        /* Mirror lookup_method_self's post-finalize visibility contract.  The
         * hash chain covers the finalize-time prefix only; overloads added
         * later must participate in the same exact/range/first ordering. */
        for (int pi = reg->func_qn_entry_count; pi < reg->func_count; pi++) {
            const CBMRegisteredFunc *f = &reg->funcs[pi];
            if (!f->receiver_type || !f->short_name || strcmp(f->receiver_type, receiver_qn) != 0 ||
                strcmp(f->short_name, method_name) != 0)
                continue;
            if (first_pi < 0 || pi < first_pi)
                first_pi = pi;
            int pc = count_func_params(f);
            if (pc == arg_count) {
                if (exact_pi < 0 || pi < exact_pi)
                    exact_pi = pi;
                continue;
            }
            int min_pc = (f->min_params >= 0) ? f->min_params : pc;
            if (arg_count >= min_pc && arg_count <= pc && (range_pi < 0 || pi < range_pi)) {
                range_pi = pi;
            }
        }
        int sel = exact_pi >= 0 ? exact_pi : (range_pi >= 0 ? range_pi : first_pi);
        if (sel >= 0)
            return &reg->funcs[sel];
        if (reg->fallback) {
            return cbm_registry_lookup_method_by_args(reg->fallback, receiver_qn, method_name,
                                                      arg_count);
        }
        return NULL;
    }

    for (int i = 0; i < reg->func_count; i++) {
        const CBMRegisteredFunc *f = &reg->funcs[i];
        if (f->receiver_type && f->short_name && strcmp(f->receiver_type, receiver_qn) == 0 &&
            strcmp(f->short_name, method_name) == 0) {
            if (!first_match)
                first_match = f;
            int pc = count_func_params(f);
            if (pc == arg_count)
                return f; // exact match
            // Accept if arg_count is in [min_params, pc] (default args)
            int min_pc = (f->min_params >= 0) ? f->min_params : pc;
            if (!range_match && arg_count >= min_pc && arg_count <= pc) {
                range_match = f;
            }
        }
    }
    const CBMRegisteredFunc *res = range_match ? range_match : first_match;
    if (!res && reg->fallback) {
        return cbm_registry_lookup_method_by_args(reg->fallback, receiver_qn, method_name,
                                                  arg_count);
    }
    return res;
}

// --- Overload scoring by parameter type ---

// Unwrap pointer/reference to get the core QN for comparison.
static const char *type_to_qn_simple(const CBMType *t) {
    if (!t)
        return NULL;
    // Unwrap references and pointers
    while (t) {
        switch (t->kind) {
        case CBM_TYPE_POINTER:
            t = t->data.pointer.elem;
            continue;
        case CBM_TYPE_REFERENCE:
            t = t->data.reference.elem;
            continue;
        case CBM_TYPE_RVALUE_REF:
            t = t->data.reference.elem;
            continue;
        case CBM_TYPE_NAMED:
            return t->data.named.qualified_name;
        case CBM_TYPE_TEMPLATE:
            return t->data.template_type.template_name;
        case CBM_TYPE_BUILTIN:
            return t->data.builtin.name;
        default:
            return NULL;
        }
    }
    return NULL;
}

// Check if two types are compatible via implicit conversion.
static bool c_types_compatible(const char *expected_qn, const char *actual_qn) {
    if (!expected_qn || !actual_qn)
        return false;
    // const char* / char* -> std::string, std::string_view
    if (strcmp(actual_qn, "char") == 0) {
        if (strcmp(expected_qn, "std.string") == 0 ||
            strcmp(expected_qn, "std.basic_string") == 0 ||
            strcmp(expected_qn, "std.string_view") == 0 ||
            strcmp(expected_qn, "std.basic_string_view") == 0 ||
            strcmp(expected_qn, "absl.string_view") == 0)
            return true;
    }
    // Numeric promotions: all numeric builtins are interconvertible
    static const char *numerics[] = {"int",       "long",    "short",    "float",    "double",
                                     "unsigned",  "size_t",  "int8_t",   "int16_t",  "int32_t",
                                     "int64_t",   "uint8_t", "uint16_t", "uint32_t", "uint64_t",
                                     "ptrdiff_t", NULL};
    bool exp_numeric = false, act_numeric = false;
    for (int i = 0; numerics[i]; i++) {
        if (strcmp(expected_qn, numerics[i]) == 0)
            exp_numeric = true;
        if (strcmp(actual_qn, numerics[i]) == 0)
            act_numeric = true;
    }
    if (exp_numeric && act_numeric)
        return true;
    // bool <-> int
    if ((strcmp(expected_qn, "bool") == 0 && act_numeric) ||
        (exp_numeric && strcmp(actual_qn, "bool") == 0))
        return true;
    return false;
}

// Score an overload match: higher = better. 0 = wrong arg count (no match).
static int score_overload_match(const CBMRegisteredFunc *f, const CBMType **arg_types,
                                int arg_count) {
    int pc = count_func_params(f);
    int min_pc = (f->min_params >= 0) ? f->min_params : pc;
    if (arg_count < min_pc || arg_count > pc)
        return 0; // out of range
    if (!arg_types || !f->signature || !f->signature->data.func.param_types)
        return 50;
    int score = 50;
    for (int i = 0; i < arg_count; i++) {
        const CBMType *expected = f->signature->data.func.param_types[i];
        const CBMType *actual = arg_types[i];
        if (!expected || !actual || cbm_type_is_unknown(actual))
            continue; // neutral
        const char *exp_qn = type_to_qn_simple(expected);
        const char *act_qn = type_to_qn_simple(actual);
        if (!exp_qn || !act_qn)
            continue;
        if (strcmp(exp_qn, act_qn) == 0) {
            score += 10; // exact type match
        } else if (c_types_compatible(exp_qn, act_qn)) {
            score += 5; // implicit conversion
        }
    }
    return score;
}

const CBMRegisteredFunc *cbm_registry_lookup_method_by_types(const CBMTypeRegistry *reg,
                                                             const char *receiver_qn,
                                                             const char *method_name,
                                                             const CBMType **arg_types,
                                                             int arg_count) {
    if (!reg || !receiver_qn || !method_name)
        return NULL;
    // If no type info, fall back to arg-count matching
    if (!arg_types)
        return cbm_registry_lookup_method_by_args(reg, receiver_qn, method_name, arg_count);

    const CBMRegisteredFunc *best = NULL;
    int best_score = 0;
    const CBMRegisteredFunc *first_match = NULL;

    // Hashed path when finalized: score only the (receiver,name) overload chain
    // instead of every registered func. Identical result set to the linear scan
    // below (same membership test), but O(overloads) instead of O(func_count) —
    // the hot per-call lookup that made large-header resolve O(calls×funcs)
    // (#410: a 10989-def header took ~34s/file in the resolve phase).
    if (reg->method_buckets && reg->method_bucket_count > 0) {
        // The chain is in descending registration order. The linear scan keeps
        // the first (lowest-index) func at the best score (strict '>'), and
        // falls back to the lowest-index match. Track lowest index per category
        // so the hashed path returns the identical func.
        int best_pi = -1, first_pi = -1;
        uint64_t h = fnv1a_pair(receiver_qn, method_name);
        int slot = (int)(h & (uint64_t)(reg->method_bucket_count - 1));
        for (int idx = reg->method_buckets[slot]; idx >= 0;
             idx = reg->method_entries[idx].next_index) {
            if (reg->method_entries[idx].hash != h)
                continue;
            int pi = reg->method_entries[idx].payload_index;
            const CBMRegisteredFunc *f = &reg->funcs[pi];
            if (!f->receiver_type || !f->short_name || strcmp(f->receiver_type, receiver_qn) != 0 ||
                strcmp(f->short_name, method_name) != 0)
                continue;
            if (first_pi < 0 || pi < first_pi)
                first_pi = pi;
            int s = score_overload_match(f, arg_types, arg_count);
            if (s > best_score || (s == best_score && best_pi >= 0 && pi < best_pi)) {
                best_score = s;
                best_pi = pi;
            }
        }
        for (int pi = reg->func_qn_entry_count; pi < reg->func_count; pi++) {
            const CBMRegisteredFunc *f = &reg->funcs[pi];
            if (!f->receiver_type || !f->short_name || strcmp(f->receiver_type, receiver_qn) != 0 ||
                strcmp(f->short_name, method_name) != 0)
                continue;
            if (first_pi < 0 || pi < first_pi)
                first_pi = pi;
            int s = score_overload_match(f, arg_types, arg_count);
            if (s > best_score || (s == best_score && best_pi >= 0 && pi < best_pi)) {
                best_score = s;
                best_pi = pi;
            }
        }
        // best_score starts at 0; a score of 0 means "wrong arg count" → no
        // match, exactly as the linear scan (which never sets best on s==0).
        int sel = (best_pi >= 0 && best_score > 0) ? best_pi : first_pi;
        if (sel >= 0)
            return &reg->funcs[sel];
        if (reg->fallback) {
            return cbm_registry_lookup_method_by_types(reg->fallback, receiver_qn, method_name,
                                                       arg_types, arg_count);
        }
        return NULL;
    }

    for (int i = 0; i < reg->func_count; i++) {
        const CBMRegisteredFunc *f = &reg->funcs[i];
        if (f->receiver_type && f->short_name && strcmp(f->receiver_type, receiver_qn) == 0 &&
            strcmp(f->short_name, method_name) == 0) {
            if (!first_match)
                first_match = f;
            int s = score_overload_match(f, arg_types, arg_count);
            if (s > best_score) {
                best_score = s;
                best = f;
            }
        }
    }
    const CBMRegisteredFunc *res = best ? best : first_match;
    if (!res && reg->fallback) {
        return cbm_registry_lookup_method_by_types(reg->fallback, receiver_qn, method_name,
                                                   arg_types, arg_count);
    }
    return res;
}

const CBMRegisteredFunc *cbm_registry_lookup_symbol_by_types(const CBMTypeRegistry *reg,
                                                             const char *package_qn,
                                                             const char *name,
                                                             const CBMType **arg_types,
                                                             int arg_count) {
    if (!reg || !package_qn || !name)
        return NULL;
    if (!arg_types)
        return cbm_registry_lookup_symbol_by_args(reg, package_qn, name, arg_count);

    size_t pkg_len = strlen(package_qn);
    size_t name_len = strlen(name);
    size_t total_len = pkg_len + 1 + name_len;
    char buf[512];
    if (total_len >= sizeof(buf))
        return NULL;
    memcpy(buf, package_qn, pkg_len);
    buf[pkg_len] = '.';
    memcpy(buf + pkg_len + 1, name, name_len);
    buf[total_len] = '\0';

    const CBMRegisteredFunc *best = NULL;
    int best_score = 0;
    const CBMRegisteredFunc *first_match = NULL;

    // Hashed path when finalized: walk only the QN overload chain. The func QN
    // index chains every func sharing a qualified_name, so this scores the exact
    // same overload set as the linear scan, in O(overloads) not O(func_count).
    if (reg->func_qn_buckets && reg->func_qn_bucket_count > 0) {
        int best_pi = -1, first_pi = -1;
        uint64_t h = fnv1a(buf);
        int slot = (int)(h & (uint64_t)(reg->func_qn_bucket_count - 1));
        for (int idx = reg->func_qn_buckets[slot]; idx >= 0;
             idx = reg->func_qn_entries[idx].next_index) {
            if (reg->func_qn_entries[idx].hash != h)
                continue;
            int pi = reg->func_qn_entries[idx].payload_index;
            const CBMRegisteredFunc *f = &reg->funcs[pi];
            if (!f->qualified_name || strcmp(f->qualified_name, buf) != 0)
                continue;
            if (first_pi < 0 || pi < first_pi)
                first_pi = pi;
            int s = score_overload_match(f, arg_types, arg_count);
            if (s > best_score || (s == best_score && best_pi >= 0 && pi < best_pi)) {
                best_score = s;
                best_pi = pi;
            }
        }
        for (int pi = reg->func_qn_entry_count; pi < reg->func_count; pi++) {
            const CBMRegisteredFunc *f = &reg->funcs[pi];
            if (!f->qualified_name || strcmp(f->qualified_name, buf) != 0)
                continue;
            if (first_pi < 0 || pi < first_pi)
                first_pi = pi;
            int s = score_overload_match(f, arg_types, arg_count);
            if (s > best_score || (s == best_score && best_pi >= 0 && pi < best_pi)) {
                best_score = s;
                best_pi = pi;
            }
        }
        int sel = (best_pi >= 0 && best_score > 0) ? best_pi : first_pi;
        if (sel >= 0)
            return &reg->funcs[sel];
        if (reg->fallback) {
            return cbm_registry_lookup_symbol_by_types(reg->fallback, package_qn, name, arg_types,
                                                       arg_count);
        }
        return NULL;
    }

    for (int i = 0; i < reg->func_count; i++) {
        const CBMRegisteredFunc *f = &reg->funcs[i];
        if (f->qualified_name && strcmp(f->qualified_name, buf) == 0) {
            if (!first_match)
                first_match = f;
            int s = score_overload_match(f, arg_types, arg_count);
            if (s > best_score) {
                best_score = s;
                best = f;
            }
        }
    }
    const CBMRegisteredFunc *res = best ? best : first_match;
    if (!res && reg->fallback) {
        return cbm_registry_lookup_symbol_by_types(reg->fallback, package_qn, name, arg_types,
                                                   arg_count);
    }
    return res;
}

const CBMRegisteredFunc *cbm_registry_lookup_symbol_by_args(const CBMTypeRegistry *reg,
                                                            const char *package_qn,
                                                            const char *name, int arg_count) {
    if (!reg || !package_qn || !name)
        return NULL;

    size_t pkg_len = strlen(package_qn);
    size_t name_len = strlen(name);
    size_t total_len = pkg_len + 1 + name_len;
    char buf[512];
    if (total_len >= sizeof(buf))
        return NULL;
    memcpy(buf, package_qn, pkg_len);
    buf[pkg_len] = '.';
    memcpy(buf + pkg_len + 1, name, name_len);
    buf[total_len] = '\0';

    const CBMRegisteredFunc *first_match = NULL;
    const CBMRegisteredFunc *range_match = NULL;

    // Hashed path when finalized: walk only the QN overload chain (see
    // cbm_registry_lookup_symbol_by_types). O(overloads) not O(func_count).
    if (reg->func_qn_buckets && reg->func_qn_bucket_count > 0) {
        int exact_pi = -1, range_pi = -1, first_pi = -1;
        uint64_t h = fnv1a(buf);
        int slot = (int)(h & (uint64_t)(reg->func_qn_bucket_count - 1));
        for (int idx = reg->func_qn_buckets[slot]; idx >= 0;
             idx = reg->func_qn_entries[idx].next_index) {
            if (reg->func_qn_entries[idx].hash != h)
                continue;
            int pi = reg->func_qn_entries[idx].payload_index;
            const CBMRegisteredFunc *f = &reg->funcs[pi];
            if (!f->qualified_name || strcmp(f->qualified_name, buf) != 0)
                continue;
            if (first_pi < 0 || pi < first_pi)
                first_pi = pi;
            int pc = count_func_params(f);
            if (pc == arg_count) {
                if (exact_pi < 0 || pi < exact_pi)
                    exact_pi = pi;
                continue;
            }
            int min_pc = (f->min_params >= 0) ? f->min_params : pc;
            if (arg_count >= min_pc && arg_count <= pc) {
                if (range_pi < 0 || pi < range_pi)
                    range_pi = pi;
            }
        }
        for (int pi = reg->func_qn_entry_count; pi < reg->func_count; pi++) {
            const CBMRegisteredFunc *f = &reg->funcs[pi];
            if (!f->qualified_name || strcmp(f->qualified_name, buf) != 0)
                continue;
            if (first_pi < 0 || pi < first_pi)
                first_pi = pi;
            int pc = count_func_params(f);
            if (pc == arg_count) {
                if (exact_pi < 0 || pi < exact_pi)
                    exact_pi = pi;
                continue;
            }
            int min_pc = (f->min_params >= 0) ? f->min_params : pc;
            if (arg_count >= min_pc && arg_count <= pc && (range_pi < 0 || pi < range_pi)) {
                range_pi = pi;
            }
        }
        int sel = exact_pi >= 0 ? exact_pi : (range_pi >= 0 ? range_pi : first_pi);
        if (sel >= 0)
            return &reg->funcs[sel];
        if (reg->fallback) {
            return cbm_registry_lookup_symbol_by_args(reg->fallback, package_qn, name, arg_count);
        }
        return NULL;
    }

    for (int i = 0; i < reg->func_count; i++) {
        const CBMRegisteredFunc *f = &reg->funcs[i];
        if (f->qualified_name && strcmp(f->qualified_name, buf) == 0) {
            if (!first_match)
                first_match = f;
            int pc = count_func_params(f);
            if (pc == arg_count)
                return f;
            int min_pc = (f->min_params >= 0) ? f->min_params : pc;
            if (!range_match && arg_count >= min_pc && arg_count <= pc) {
                range_match = f;
            }
        }
    }
    const CBMRegisteredFunc *res = range_match ? range_match : first_match;
    if (!res && reg->fallback) {
        return cbm_registry_lookup_symbol_by_args(reg->fallback, package_qn, name, arg_count);
    }
    return res;
}

// --- TS-specific helpers ---

const CBMRegisteredFunc *cbm_registry_lookup_callable(const CBMTypeRegistry *reg, CBMArena *arena,
                                                      const char *type_qn) {
    if (!reg || !type_qn || !arena)
        return NULL;

    const CBMRegisteredType *rt = cbm_registry_lookup_type(reg, type_qn);
    if (!rt || !rt->call_signature)
        return NULL;

    // Synthesise a CBMRegisteredFunc whose QN is "<type_qn>.__call".
    // Allocated in the caller's arena so it lives at least as long as the registry context.
    size_t qn_len = strlen(type_qn);
    const char suffix[] = ".__call";
    size_t total = qn_len + sizeof(suffix); // sizeof includes the NUL
    char *qn = (char *)cbm_arena_alloc(arena, total);
    if (!qn)
        return NULL;
    memcpy(qn, type_qn, qn_len);
    memcpy(qn + qn_len, suffix, sizeof(suffix));

    CBMRegisteredFunc *f = (CBMRegisteredFunc *)cbm_arena_alloc(arena, sizeof(CBMRegisteredFunc));
    if (!f)
        return NULL;
    memset(f, 0, sizeof(*f));
    f->qualified_name = qn;
    f->short_name = "__call";
    f->receiver_type = rt->qualified_name;
    f->signature = rt->call_signature;
    f->min_params = -1;
    return f;
}

const CBMType *cbm_registry_lookup_index_signature(const CBMTypeRegistry *reg, const char *type_qn,
                                                   const CBMType *key_type) {
    if (!reg || !type_qn)
        return NULL;

    const CBMRegisteredType *rt = cbm_registry_lookup_type(reg, type_qn);
    if (!rt || !rt->index_value_type)
        return NULL;

    // If no expected key type is recorded, accept any index. Otherwise require a match
    // on BUILTIN tag — TS allows string and number index signatures and one of each.
    if (!rt->index_key_type || !key_type)
        return rt->index_value_type;

    if (rt->index_key_type->kind == CBM_TYPE_BUILTIN && key_type->kind == CBM_TYPE_BUILTIN) {
        const char *a = rt->index_key_type->data.builtin.name;
        const char *b = key_type->data.builtin.name;
        if (a && b && strcmp(a, b) == 0)
            return rt->index_value_type;
        // String index also accepts numeric keys (number → toString).
        if (a && strcmp(a, "string") == 0)
            return rt->index_value_type;
    }
    return NULL;
}
