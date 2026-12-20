#ifndef CBM_VERIFY_LOOP_INTERNAL_H
#define CBM_VERIFY_LOOP_INTERNAL_H

#include "kernel_internal.h"
#include "loop.h"

typedef enum {
    HV_INITIATION,
    HV_DEFINEDNESS,
    HV_PRESERVATION,
    HV_PROGRESS,
    HV_ZERO_EXIT,
    HV_INDUCTIVE_EXIT
} hv_obligation;

const char *hv_bind_induction(hv_buffer *out, const hv_program *p, const hv_contract *c,
                              const hv_induction *spec);
int hv_obligation_count(const hv_induction *spec);
hv_obligation hv_induction_goal(hv_context *ctx, int params, const hv_contract *c,
                                const hv_induction *spec, int index);
bool hv_loop_trace(const hv_loop *loop, const hv_contract *c, hv_answer *input,
                   uint64_t *iterations, bool *holds);

#endif
