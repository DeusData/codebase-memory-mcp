#ifndef CBM_EXTRACT_URL_FOLD_H
#define CBM_EXTRACT_URL_FOLD_H

/* URL constant folding for HTTP client calls (issues #706, #1147).
 *
 * A caller that centralises its endpoints writes the URL as an expression over
 * module constants -- `API_URL = API_BASE_URL + "some/path"` in Python,
 * `${BASE}/games/launch` or `API_ENDPOINTS.USER` in JS/TS. These helpers fold
 * such an expression into one string: string literals and module-level string
 * constants (including members of an object-literal constant) inline, and a
 * part that cannot be resolved becomes the canonical "{}" placeholder. Python
 * and the JS/TS family only; for Rust, cbm_url_fold_call_url alone reads an
 * allowlisted URL-helper call (`self.make_url("v2/users")?`, #3115). */

#include "cbm.h"
#include "tree_sitter/api.h"

/* True for the languages whose expressions are folded. */
bool cbm_url_fold_lang(CBMLanguage lang);

/* True when a URL carries something literal besides '/' and "{}"
 * placeholders, i.e. a real path to recover rather than only unknowns. */
bool cbm_url_has_literal_path(const char *url);

/* Record a module-level `name = value` in the per-file string constant map
 * with separate raw and URL-projected values. An object-literal value records each string-valued
 * member as "name.KEY" (nested objects as "name.A.B"). */
void cbm_url_fold_record_constant(CBMExtractCtx *ctx, const char *name, TSNode value);

/* The URL a client call receives through `arg`, or NULL when the argument is
 * not a foldable expression or holds nothing literal. A base that cannot be
 * resolved is dropped and the literal path after it kept ("{}/foo" -> "/foo",
 * "{}some/path" -> "/some/path"), exactly like #1249 / #2291: the path is
 * partial, never presented with an invented base. */
const char *cbm_url_fold_call_url(CBMExtractCtx *ctx, TSNode arg);

/* The raw fold, including unresolved placeholders. Never changes separators
 * or removes a leading unknown component; suitable for topics and generic calls. */
const char *cbm_url_fold_call_raw(CBMExtractCtx *ctx, TSNode arg);

/* The raw resolved value of a foldable, non-literal argument, or NULL when
 * any leading part stayed unresolved. For slots that must hold an exact
 * value (CBMCallArg.value). */
const char *cbm_url_fold_exact(CBMExtractCtx *ctx, TSNode arg);

/* --- constants of another module (JS/TS, #1147) ----------------------- */

/* The fold of a call's URL argument with each imported name left as a
 * reference (CBMCallUrlRef), or NULL when it names none. */
const char *cbm_url_fold_import_ref(CBMExtractCtx *ctx, TSNode arg);

/* Give the definition of each module-level constant its URLs
 * (CBM_PROP_URL_CONSTANTS). Runs once the unified walk has read them. */
void cbm_url_fold_export_constants(CBMExtractCtx *ctx);

/* The value of the imported constant `name` ("NAME" or "NAME.KEY"). */
typedef bool (*cbm_url_constant_fn)(const void *ud, const char *name, char *out, size_t out_sz);

/* Fill in the references of `url`, by the rules of cbm_url_fold_call_url. False
 * when none is known, or when what is left is no URL. */
bool cbm_url_fold_resolve_refs(const char *url, cbm_url_constant_fn constant, const void *ud,
                               char *out, size_t out_sz);

#endif /* CBM_EXTRACT_URL_FOLD_H */
