/*
 * test_routes.h -- run a pipeline on a named route and check the route it ran.
 *
 * Guarantees: the route the caller names is the route the run takes, on any machine,
 * or the call fails (one worker: sequential; four: parallel, which also needs >50 files).
 * Reads: the run's pipeline.mode log line, the pipeline's only record of its route.
 *
 * The log level is raised to info for the run and restored after. The log API
 * has no getter for an installed sink: afterwards the default is restored (no
 * sink, replace mode), which is what every test leaves behind; a sink a caller
 * installed around test_route_run does not survive it.
 */
#ifndef TEST_ROUTES_H
#define TEST_ROUTES_H

#include "../src/foundation/compat.h"
#include "foundation/log.h"
#include "pipeline/pipeline.h"

#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef enum { TEST_ROUTE_SEQUENTIAL, TEST_ROUTE_PARALLEL } test_route_t;

/* The route the running pipeline reported: 's', 'p', or 0 for none yet. */
static inline _Atomic char *test_route_seen(void) {
    static _Atomic char seen;
    return &seen;
}

/* A mode line naming `parallel` in another field reads as parallel, which
 * can fail a sequential test but never pass one. */
static inline void test_route_sink(const char *line) {
    if (!strstr(line, "pipeline.mode")) {
        return;
    }
    if (strstr(line, "parallel")) {
        atomic_store(test_route_seen(), 'p');
    } else if (strstr(line, "sequential")) {
        atomic_store(test_route_seen(), 's');
    }
}

static inline const char *test_route_name(char seen) {
    if (seen == 's') {
        return "sequential";
    }
    return seen == 'p' ? "parallel" : "none";
}

/* cbm_pipeline_run(p) on `route`: its result, or -1 when the run reported
 * another route (the message printed). */
static inline int test_route_run(cbm_pipeline_t *p, test_route_t route) {
    char *workers = getenv("CBM_WORKERS") ? strdup(getenv("CBM_WORKERS")) : NULL;
    char *single =
        getenv("CBM_INDEX_SINGLE_THREAD") ? strdup(getenv("CBM_INDEX_SINGLE_THREAD")) : NULL;
    /* An explicit count within [1, CBM_WORKERS_MAX] is taken as given, not cut
     * to the machine's cores (cbm_default_worker_count), so four workers, the
     * count test_site_bind.c uses, take the parallel route on one core too.
     * CBM_INDEX_SINGLE_THREAD=1 would force one worker: lifted for the run. */
    cbm_setenv("CBM_WORKERS", route == TEST_ROUTE_SEQUENTIAL ? "1" : "4", 1);
    cbm_unsetenv("CBM_INDEX_SINGLE_THREAD");
    CBMLogLevel level = cbm_log_get_level();
    cbm_log_set_level(CBM_LOG_INFO);
    atomic_store(test_route_seen(), 0);
    cbm_log_set_sink_ex(test_route_sink, CBM_LOG_SINK_TEE);
    int rc = cbm_pipeline_run(p);
    cbm_log_set_sink(NULL);
    cbm_log_set_level(level);
    if (workers) {
        cbm_setenv("CBM_WORKERS", workers, 1);
    } else {
        cbm_unsetenv("CBM_WORKERS");
    }
    if (single) {
        cbm_setenv("CBM_INDEX_SINGLE_THREAD", single, 1);
    }
    free(workers);
    free(single);
    char want = route == TEST_ROUTE_SEQUENTIAL ? 's' : 'p';
    char got = atomic_load(test_route_seen());
    if (rc == 0 && got != want) {
        printf("\n  route: the test names the %s route, the run reported %s\n",
               test_route_name(want), test_route_name(got));
        return -1;
    }
    return rc;
}

#endif /* TEST_ROUTES_H */
