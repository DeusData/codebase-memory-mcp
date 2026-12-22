#ifndef CBM_VERIFY_SSA_H
#define CBM_VERIFY_SSA_H

#include "vir.h"
#include <yyjson/yyjson.h>

/* Acyclic, single-entry scalar CFG. A variable names an input or a local slot.
 * Every immutable definition (parameters, writes, join parameters) has a
 * distinct positive number. Zero means no dominating initialized definition. */
enum { HV_SLOTS = HV_PARAMS + 16 };
typedef enum { HV_COPY, HV_BRANCH, HV_RETURN } hv_instruction;
typedef struct {
    hv_instruction kind;
    int line, target, yes, no;
    hv_term value;
    hv_pred guard;
    bool difference;
} hv_step;
typedef struct {
    int count, slots;
    char names[HV_SLOTS][HV_NAME];
    bool writable[HV_SLOTS];
    hv_step steps[HV_BLOCKS];
    int incoming[HV_BLOCKS][HV_SLOTS];
    int predecessors[HV_BLOCKS], idom[HV_BLOCKS];
} hv_ssa;

typedef struct {
    bool boolean, go_int;
} hv_scalar_types;

bool hv_lower_typed(const char *language, const char *source, const char *symbol, hv_program *p,
                    hv_ssa *scratch, hv_scalar_types *types, char *reason, size_t size);
bool hv_read_ssa(const char *language, const char *source, size_t length, const char *symbol,
                 hv_program *p, hv_ssa *ir, char *reason, size_t size);
bool hv_validate_ssa(hv_ssa *ir, hv_program *p, char *reason, size_t size);
bool hv_conflicting_bounds(const hv_contract *c);
bool hv_defined_guards(const hv_ssa *ir, const hv_program *p, const hv_contract *c);
bool hv_describe_ssa(const hv_ssa *ir, yyjson_mut_doc *d, yyjson_mut_val *o);
#endif
