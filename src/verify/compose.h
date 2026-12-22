#ifndef CBM_VERIFY_COMPOSE_H
#define CBM_VERIFY_COMPOSE_H

/* Check an explicit two-stage signed-i32 call model. A non-NULL replay
 * selects certificate checking only. Caller frees returned JSON via
 * cbm_free(CBM_MEM_CLASS_OTHER, ...). */
char *hv_compose(const char *model_json, const char *replay);

#endif
