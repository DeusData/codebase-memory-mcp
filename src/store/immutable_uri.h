/* Internal URI encoding for read-only inspection of a SQLite main file.
 * Immutable mode ignores journals and must not serve current claim data. */
#ifndef CBM_STORE_IMMUTABLE_URI_H
#define CBM_STORE_IMMUTABLE_URI_H

#include <stdbool.h>
#include <stddef.h>

bool cbm_store_build_immutable_uri(const char *path, char *out, size_t out_sz);

#endif
