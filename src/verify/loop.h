#ifndef CBM_VERIFY_LOOP_H
#define CBM_VERIFY_LOOP_H
#include "vir.h"

/* One signed counter updated once per iteration. The guard compares it
 * with a constant or an immutable parameter. The return is the counter. */
typedef struct {
    hv_pred guard;
    int32_t delta;
    int guard_line, update_line, return_line;
} hv_loop;

/* A signature carries only the original names and arity, with count zero. */
bool hv_lower_loop(const char *language, const char *source, size_t length, const char *symbol,
                   hv_program *signature, hv_loop *loop, char *reason, size_t reason_size);

enum { HV_LOOP_HINTS = 8 };
typedef struct {
    hv_loop loop;
    hv_pred hints[HV_LOOP_HINTS]; /* the fresh variable at index params is the current state */
    int count;
} hv_induction;

typedef struct {
    uint64_t iterations;
    int obligations;
} hv_loop_detail;

bool hv_parse_invariant(hv_program *signature, const char *text, hv_induction *spec);
hv_answer hv_solve_loop(const hv_program *signature, const hv_contract *contract,
                        const hv_induction *spec, const char *replay, hv_loop_detail *detail);
hv_answer hv_check_loop(const hv_program *signature, const hv_contract *contract,
                        const hv_induction *spec, const char *certificate, hv_loop_detail *detail);

#endif
