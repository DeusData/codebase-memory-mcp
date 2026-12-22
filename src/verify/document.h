#ifndef CBM_VERIFY_DOCUMENT_H
#define CBM_VERIFY_DOCUMENT_H

#include "vir.h"

/* Closed schema for pure acyclic functions only. Arrays are conjunctions.
 * All retained strings are owned by the document or its caller. */
typedef struct {
    const char *encoded;
    char id[65], language[16], symbol[HV_NAME], signature[96], profile[40];
    char names[HV_PARAMS][HV_NAME];
    char pre[4097], post[4097];
    int params;
    bool total;
} hv_document;

bool hv_read_document(hv_document *out, const char *text, const char *file);
bool hv_document_matches(const hv_document *doc, const hv_program *p);

#endif
