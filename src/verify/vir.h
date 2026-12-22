#ifndef CBM_VERIFY_VIR_H
#define CBM_VERIFY_VIR_H

#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>

enum {
    HV_PARAMS = 8,
    HV_BLOCKS = 128,
    HV_NESTING = 32,
    HV_REQUIRES = 16,
    HV_NAME = 64,
    HV_RESULT = -2,
    HV_CONST = -1
};
typedef enum { HV_EQ, HV_NE, HV_LT, HV_LE, HV_GT, HV_GE } hv_op;
typedef struct {
    int var;
    /* Literal for HV_CONST. On a returned parameter only, the signed offset
     * added in mathematical integers before checking i32 definedness. */
    int32_t value;
} hv_term; /* var = HV_CONST or parameter index or HV_RESULT */
typedef struct {
    hv_term left, right;
    hv_op op;
} hv_pred;
typedef struct {
    bool is_return;
    hv_term result;
    hv_pred test;
    int yes, no;
    int line;
} hv_block;
typedef struct {
    int params, count, entry;
    char names[HV_PARAMS][HV_NAME];
    hv_block blocks[HV_BLOCKS];
} hv_program;
typedef struct {
    int count;
    hv_pred requires_list[HV_REQUIRES];
    hv_pred ensures;
} hv_contract;
typedef enum { HV_UNKNOWN, HV_PROVEN, HV_DISPROVEN } hv_verdict;
typedef struct {
    hv_verdict verdict;
    char reason[128];
    int32_t inputs[HV_PARAMS], result;
    int line, steps;
    char *certificate; /* release with cbm_free(CBM_MEM_CLASS_OTHER, ...) */
} hv_answer;

/* Replay a non-NULL certificate without proof search. */
hv_answer hv_solve(const hv_program *program, const hv_contract *contract, const char *replay);
bool hv_lower(const char *language, const char *source, size_t length, const char *symbol,
              hv_program *program, char *reason, size_t reason_size);
bool hv_lower_stdlib(const char *language, const char *source, const char *symbol, hv_program *p,
                     hv_pred *bounds);
bool hv_lower_nullness(const char *source, const char *symbol, hv_program *program);
bool hv_nullness_predicate(hv_pred pred);
bool hv_lower_call(const char *language, const char *source, const char *symbol, const char *callee,
                   const char *bind, hv_program *program, int *actuals);
bool hv_parse_boolean(const hv_program *p, const char *pre, const char *post, hv_contract *c);
bool hv_parse_contract(const hv_program *program, const char *requires_text,
                       const char *ensures_text, hv_contract *contract, char *reason,
                       size_t reason_size);
#endif
