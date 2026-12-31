/*
 * coverage_detail.h: the stored form of an `unresolved_calls` coverage row.
 *
 * A row lists the call sites of one file the semantic resolvers could not
 * bind. Its documented text, the one check_index_coverage and trace_path
 * show, is a JSON array of site objects:
 *
 *   [{"caller":C,"leaf":L,"start_byte":S,"end_byte":E,"source_origin":O,
 *     "reason":R,"line":N,"candidate":K}, ..., {"truncated":true}]
 *
 * ("line" only when known, "candidate" only when one was named, the marker
 * only when the file had more sites than the row keeps). Every site of a
 * file repeats its caller, and a file outside any function has one caller
 * for all of them, so the row is stored compactly instead: one header
 * object with the file's distinct callers, reasons, callee leaves and
 * candidates, then one array per site that names them by position, the marker
 * unchanged:
 *
 *   [{"v":2,"callers":[C,...],"reasons":[R,...],"leaves":[L,...],
 *     "candidates":[K,...]},
 *    [caller_index,leaf_index,S,E,O,reason_index,N_or_0,candidate_index?], ...,
 *    {"truncated":true}]
 *
 * The same facts, in the same order. cbm_unresolved_detail_text() rebuilds
 * the documented text byte for byte, including the writer's choice to escape
 * every non-ASCII character when a string was not valid UTF-8 (header key
 * "u"). A row written in the documented form by an older build is read as it
 * is: readers accept both forms.
 *
 * A row that cannot hold every site of its file (the marker) still carries
 * the leaves and candidates of the sites it drops, at the end of those lists,
 * and the header key "all":1 says the lists are complete. Nothing in the
 * documented text names them; the candidate side table reads them. The
 * capture gives these names a budget of their own (pipeline.c); a file whose
 * dropped sites name more, or one of them has no name the lists can hold
 * (cbm_unresolved_detail_can_name), is stored without them and without "all",
 * so its dropped sites may call anything (the empty "may be any" candidate).
 */
#ifndef CBM_COVERAGE_DETAIL_H
#define CBM_COVERAGE_DETAIL_H

#include "foundation/mem_core.h"

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

typedef struct cbm_unresolved_detail cbm_unresolved_detail_t;

/* The most name bytes and fixed text a rebuilt row may hold. The capture keeps a
 * row's documented text far below it; a stored row that would exceed it is not
 * rebuilt. */
enum { CBM_UNRESOLVED_DETAIL_TEXT_MAX = 1024 * 1024 };

/* `cls` below is CBM_MEM_CLASS_RESOLVE (the capture), CBM_MEM_CLASS_STORE (the
 * store's reads) or CBM_MEM_CLASS_OTHER; any other class is charged as OTHER.
 *
 * A new, empty row whose memory is charged to `cls`. NULL on allocation
 * failure. */
cbm_unresolved_detail_t *cbm_unresolved_detail_new(cbm_mem_class_t cls);

/* Append one site. `line` <= 0 means unknown; `candidate` may be NULL (absent)
 * and is kept when empty. False on allocation failure. */
bool cbm_unresolved_detail_add_site(cbm_unresolved_detail_t *d, const char *caller,
                                    const char *leaf, uint32_t start_byte, uint32_t end_byte,
                                    uint32_t source_origin, const char *reason, int line,
                                    const char *candidate);

/* Append the {"truncated":true} marker. */
bool cbm_unresolved_detail_add_truncated(cbm_unresolved_detail_t *d);

/* A site of the file the row does not list (past its limit): its callee leaf
 * and candidate (may be NULL) still join the header's lists, which no listed
 * site may name. The documented text does not show them. False on allocation
 * failure. */
bool cbm_unresolved_detail_add_unlisted(cbm_unresolved_detail_t *d, const char *leaf,
                                        const char *candidate);

/* Whether the header's lists can stand for an unlisted site: it has a leaf or a
 * candidate, and both are valid UTF-8 (one that is not would change how the
 * listed sites' text is written). */
bool cbm_unresolved_detail_can_name(const char *leaf, const char *candidate);

/* The JSON bytes (escapes, quotes and separators included) of the names that
 * cbm_unresolved_detail_add_unlisted() added to the header's lists. A name a
 * listed site brought first costs nothing. */
size_t cbm_unresolved_detail_unlisted_bytes(const cbm_unresolved_detail_t *d);

/* Mark the header as listing every callee leaf and candidate of the file's
 * unresolved sites, listed or not (header key "all"): a truncated row then
 * still answers which functions an unresolved site may call -- the candidate
 * side table takes every candidate from it and no empty "may be any" marker
 * (store.c coverage_index_unresolved_candidates). */
bool cbm_unresolved_detail_mark_complete(cbm_unresolved_detail_t *d);

/* Sites plus markers appended so far. */
size_t cbm_unresolved_detail_count(const cbm_unresolved_detail_t *d);

/* Serialize the stored form. The result is charged to the row's class and
 * released with cbm_free(cls, ...). *escaped (optional) reports whether a
 * string was not valid UTF-8, i.e. whether the documented text escapes every
 * non-ASCII character. NULL on failure. */
char *cbm_unresolved_detail_write(cbm_unresolved_detail_t *d, size_t *len, bool *escaped);

void cbm_unresolved_detail_free(cbm_unresolved_detail_t *d);

/* Whether a stored row is in the compact form, readable or not. */
bool cbm_unresolved_detail_is_compact(const char *detail);

/* The documented text of a stored row, charged to `cls` and released with
 * cbm_free(cls, ...). NULL when `detail` is not in the compact form (an older
 * row already is the documented text), is malformed, or would exceed
 * CBM_UNRESOLVED_DETAIL_TEXT_MAX. */
char *cbm_unresolved_detail_text(const char *detail, cbm_mem_class_t cls, size_t *len);

#endif /* CBM_COVERAGE_DETAIL_H */
