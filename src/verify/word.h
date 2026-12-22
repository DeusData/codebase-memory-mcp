#ifndef CBM_VERIFY_WORD_H
#define CBM_VERIFY_WORD_H

#include "vir.h"
#include "kernel_internal.h"

typedef enum {
    HV_ADD,
    HV_SUB,
    HV_MUL,
    HV_DIV,
    HV_REM,
    HV_AND,
    HV_OR,
    HV_XOR,
    HV_SHL,
    HV_SHR
} hv_word_op;

typedef enum {
    HV_WORD_CHECKED, /* strict signed arithmetic, modular unsigned arithmetic */
    HV_WORD_C,       /* operands promoted to signed 32-bit int */
    HV_WORD_RUST,    /* require absence of overflow even with checks disabled */
    HV_WORD_WRAP     /* explicit wrapping_add/sub/mul */
} hv_word_mode;

typedef struct {
    int width;
    bool is_signed;
    hv_word_op op;
    int64_t operand;
    int line;
    hv_word_mode mode;
} hv_word;

bool hv_lower_word(const char *language, const char *source, size_t length, const char *symbol,
                   hv_program *p, hv_word *word, char *reason, size_t size);
const char *hv_word_assumption(const hv_word *w);
hv_answer hv_solve_word(const hv_program *p, const hv_contract *c, const hv_word *w,
                        const char *replay);
hv_answer hv_check_word(const hv_program *p, const hv_contract *c, const hv_word *w,
                        const char *cert);

/* Shared validated statement. Both passes intersect the type with all simple
 * input bounds, then filter the remaining predicates on every candidate. */
typedef struct {
    int64_t min, max; /* type endpoints */
    int64_t lo, hi;   /* inclusive candidate range */
} hv_word_range;

const char *hv_bind_word(hv_buffer *b, const hv_program *p, const hv_contract *c, const hv_word *w,
                         hv_word_range *range);
bool hv_word_admits(const hv_contract *c, const hv_answer *row);

#endif
