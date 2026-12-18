#ifndef CBM_DOCLINK_JVM_H
#define CBM_DOCLINK_JVM_H

#include "tree_sitter/api.h"

typedef struct jv_scan jv_scan_t;
typedef struct jv_frame jv_frame_t;

void cbm_jv_emit_enum_value(jv_scan_t *s, TSNode decl, TSNode name, const jv_frame_t *fr);

#endif
