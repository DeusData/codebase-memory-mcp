#ifndef CBM_VERIFY_KERNEL_INTERNAL_H
#define CBM_VERIFY_KERNEL_INTERNAL_H

#include "vir.h"
#include "formula.h"

/* Each leaf has a premise per branch, two range premises per input, one
 * precondition clause and one bad clause (or a single range violation).
 * All traversals use explicit stacks and deterministic work caps. */
enum {
    HV_FACTS = HV_BLOCKS + 2 * HV_REQUIRES + 2 * HV_PARAMS + 1,
    HV_NODES = HV_PARAMS + 1,
    HV_VISITS = 100000,
    HV_CERT_BYTES = 1024 * 1024
};

typedef struct {
    char *data;
    size_t size, capacity;
} hv_buffer;

typedef struct {
    hv_pred facts[HV_FACTS];
    int count;
} hv_context;

bool hv_valid_request(const hv_program *p, const hv_contract *c);
bool hv_emit(hv_buffer *buffer, char tag);
bool hv_emit_hex(hv_buffer *buffer, uint32_t value, int width);
bool hv_bind_pred(hv_buffer *buffer, hv_pred predicate);
bool hv_eval_pred(hv_pred predicate, const hv_answer *input);
hv_pred hv_negate(hv_pred predicate);
hv_pred hv_bad_return(const hv_contract *contract, hv_term result);
void hv_init_context(hv_context *context, int params, const hv_contract *contract);

void hv_init_clause(hv_context *ctx, int params, const hv_clause *clause);
void hv_append_bad(hv_context *ctx, const hv_clause *bad, hv_term result);
const char *hv_bind_formula(hv_buffer *binding, const hv_program *p, const hv_formula *f);

/* Optional producer guidance, with at most sixteen requested leaves. */
enum { HV_HINT_SPLITS = 4 };
typedef struct {
    int count, premises[HV_HINT_SPLITS];
} hv_split_plan;
hv_answer hv_solve_split(const hv_program *p, const hv_contract *c, const hv_split_plan *plan);

/* The standalone checker has no search symbols or callbacks. */
const char *hv_bind_statement(hv_buffer *binding, const hv_program *program,
                              const hv_contract *contract);
hv_answer hv_check_certificate(const hv_program *program, const hv_contract *contract,
                               const char *replay);
hv_answer hv_unknown(hv_buffer *buffer, const char *reason);

#endif
