#ifndef CBM_VERIFY_FORMULA_H
#define CBM_VERIFY_FORMULA_H
#include "vir.h"

/* A disjunction of conjunctions. Empty disjunction is false, empty
 * conjunction true. The postcondition is stored in *negated* form. */
enum { HV_CLAUSES = 32 };
typedef struct {
    int count;
    hv_pred atoms[HV_REQUIRES];
} hv_clause;
typedef struct {
    int count;
    hv_clause clauses[HV_CLAUSES];
} hv_dnf;
typedef struct {
    hv_dnf pre, bad;
} hv_formula;

bool hv_parse_formula(const hv_program *p, const char *pre, const char *post, hv_formula *f,
                      char *reason, size_t size);
bool hv_complement_formula(const hv_program *p, const char *pre, const char *post, hv_formula *f,
                           char *reason, size_t size);
hv_answer hv_solve_formula(const hv_program *p, const hv_formula *f, const char *replay);
hv_answer hv_check_formula(const hv_program *p, const hv_formula *f, const char *replay);
#endif
