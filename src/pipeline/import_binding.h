/* Named imports shared by declared-type scope and registry lookup.
 * The file owns all strings. Open imports belong to language-specific scope. */
#ifndef CBM_IMPORT_BINDING_H
#define CBM_IMPORT_BINDING_H

#include "cbm.h"
#include "foundation/hash_table.h"
#include "graph_buffer/graph_buffer.h"

typedef enum { CBM_IMPORT_UNBOUND, CBM_IMPORT_BOUND, CBM_IMPORT_CONFLICT } cbm_import_state_t;

typedef struct {
    cbm_import_state_t state;
    const char *target; /* present only for a unique binding */
} cbm_import_binding_t;

/* A second declaration is ambiguous even if both occur in one file. */
void cbm_crossfile_declare(CBMHashTable *map, const char *name, const char *file);
void cbm_import_bind(CBMHashTable *map, const char *local, const char *target);
cbm_import_binding_t cbm_import_lookup(const CBMHashTable *map, const char *local);
cbm_import_binding_t cbm_import_lookup_rows(const char *const *keys, const char *const *vals,
                                            int count, const char *local);

/* Both indexing paths check engine aliases against the same export
 * evidence as registry aliases. */
bool cbm_import_alias_rejected(CBMLanguage lang, const char *strategy,
                               const cbm_gbuf_node_t *target);

/* Resolve a file or module edge to the exact definition of its imported name
 * when the definition is in that same file. A named ES import uses the source
 * member, never its alias. Empty means bound without a known definition. */
const char *cbm_import_target(const cbm_gbuf_t *gbuf, const char *project,
                              const cbm_gbuf_node_t *target, const char *local, const char *member);

/* True claims the call. A NULL target then vetoes weaker name matching. */
bool cbm_registry_python_instance(const cbm_gbuf_t *graph, const CBMCall *call,
                                  const cbm_gbuf_node_t **out);

/* A named static call cannot select a sibling class's method. */
bool cbm_registry_php_owner_conflict(const cbm_gbuf_t *graph, const char *scope,
                                     const cbm_gbuf_node_t *method);

const char *cbm_registry_receiver_type(const char *scope, const char *name, uint32_t pos,
                                       bool imported);

/* True means a bound receiver. A NULL target then forbids weaker guesses. */
bool cbm_registry_receiver_target(const cbm_gbuf_t *graph, CBMLanguage lang, const char *scope,
                                  const char *name, uint32_t pos, bool call,
                                  const cbm_gbuf_node_t **out);
#endif
