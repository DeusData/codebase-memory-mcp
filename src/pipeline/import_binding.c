#include "pipeline/import_binding.h"

#include <string.h>

/* A conflict stays a conflict even when another row repeats the first target. */
static char conflict;

static const char *merge_binding(const char *seen, const char *target) {
    if (!seen) {
        return target;
    }
    return seen == &conflict || strcmp(seen, target) != 0 ? &conflict : seen;
}

static cbm_import_binding_t binding(const char *value) {
    if (value == &conflict) {
        return (cbm_import_binding_t){CBM_IMPORT_CONFLICT, NULL};
    }
    return (cbm_import_binding_t){value ? CBM_IMPORT_BOUND : CBM_IMPORT_UNBOUND, value};
}

void cbm_crossfile_declare(CBMHashTable *map, const char *name, const char *file) {
    if (name && *name && file) {
        cbm_ht_set(map, name, cbm_ht_get(map, name) ? (void *)&conflict : (void *)file);
    }
}

void cbm_import_bind(CBMHashTable *map, const char *local, const char *target) {
    if (!local || !*local || !target) {
        return;
    }
    const char *seen = cbm_ht_get(map, local);
    const char *merged = merge_binding(seen, target);
    if (merged != seen) {
        cbm_ht_set(map, local, (void *)merged);
    }
}

cbm_import_binding_t cbm_import_lookup(const CBMHashTable *map, const char *local) {
    return binding(cbm_ht_get(map, local));
}

cbm_import_binding_t cbm_import_lookup_rows(const char *const *keys, const char *const *vals,
                                            int count, const char *local) {
    const char *seen = NULL;
    if (keys && vals && local && *local) {
        for (int i = 0; i < count; i++) {
            if (keys[i] && vals[i] && strcmp(keys[i], local) == 0) {
                seen = merge_binding(seen, vals[i]);
                if (seen == &conflict) {
                    break;
                }
            }
        }
    }
    return binding(seen);
}
