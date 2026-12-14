#ifndef CBM_ST_DIALECT_H
#define CBM_ST_DIALECT_H

/*
 * Vendor-dialect normalization for IEC 61131-3 Structured Text (.st).
 *
 * Real .st exports (CODESYS, TwinCAT) carry constructs the ST grammar rejects
 * by design: pragmas ({attribute ...}, {warning ...}), an enum's integer base
 * type, REFERENCE TO, access modifiers on POUs, constructor arguments and
 * array initializers inside declarations, PERSISTENT, AND_THEN/OR_ELSE,
 * hardware address bindings (AT %I*), ARRAY[*], sized STRING[n]/WSTRING[n],
 * and TYPE ... EXTENDS. The base a TYPE ... EXTENDS loses can be recorded,
 * so the extractor still reports the type's inheritance.
 *
 * Every pass preserves the number and order of newlines, so line N of the
 * normalized source is still line N of the original file: definitions are
 * reported at their real source position without any line remap.
 */

/* One "TYPE X EXTENDS Base" whose EXTENDS clause the normalizer removed. */
typedef struct {
    int line;        /* 1-based source line of the type name X */
    char *type_name; /* X, verbatim */
    char *base;      /* Base, verbatim, may be dotted: Ns_A.ST_Base */
} CBMStTypeBase;

/* The removed EXTENDS clauses of one source, in source order. */
typedef struct {
    CBMStTypeBase *items;
    int count;
    int cap;
} CBMStTypeBases;

/* Normalize one .st source. Returns a heap NUL-terminated buffer holding
 * exactly as many newlines as `src`, or NULL on allocation failure; the
 * caller frees it with cbm_free(CBM_MEM_CLASS_EXTRACT, p). */
char *cbm_st_normalize(const char *src, int len, int *out_len);

/* cbm_st_normalize, also appending every removed TYPE ... EXTENDS to the
 * caller zero-initialized `bases` (NULL: record nothing). On a NULL return
 * `bases` is left empty; otherwise the caller releases it with
 * cbm_st_type_bases_free. */
char *cbm_st_normalize_with_bases(const char *src, int len, int *out_len, CBMStTypeBases *bases);

/* Free every record and reset `bases` to empty; safe on a zero struct. */
void cbm_st_type_bases_free(CBMStTypeBases *bases);

#endif /* CBM_ST_DIALECT_H */
