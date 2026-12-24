/*
 * runtime.h — Mandatory per-account CBM daemon runtime.
 *
 * This layer combines the authenticated local IPC transport, exact-build
 * HELLO policy, and connection-owned coordinator leases.  It deliberately
 * does not spawn the daemon process; executable bootstrap is a caller concern.
 */
#ifndef CBM_DAEMON_RUNTIME_H
#define CBM_DAEMON_RUNTIME_H

#include "daemon/daemon.h"
#include "daemon/ipc.h"
#include "daemon/service.h"

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#define CBM_DAEMON_SEMVER_SIZE 12U

/* Detailed post-admission operation ABI. It is deliberately absent from the
 * stable endpoint HELLO: an exact executable fingerprint already selects this
 * layout, while conflicting generations must remain able to diagnose each
 * other even when this value and every detailed payload have changed. */
#define CBM_DAEMON_RUNTIME_WIRE_ABI 1U

/* Permanent account-wide rendezvous envelope, generation zero. These numeric
 * capacities and byte sizes are frozen independently of service/runtime data
 * structures. A future generation must preserve both request and response
 * layouts exactly at the stable endpoint.
 *
 * Request:  u32 ABI @0, version[64] @4, build[65] @68.
 * Response: u32 connect @0, u32 hello @4, u64 client @8, u64 PID @16,
 *           u32 conflict @24, active version[64] @28, active build[65] @92,
 *           requested version[64] @157, requested build[65] @221,
 *           message[512] @286. All integers use network byte order. */
#define CBM_DAEMON_RENDEZVOUS_ABI 1U
#define CBM_DAEMON_RENDEZVOUS_VERSION_TEXT_CAP 64U
#define CBM_DAEMON_RENDEZVOUS_BUILD_FINGERPRINT_CAP 65U
#define CBM_DAEMON_RENDEZVOUS_MESSAGE_CAP 512U
#define CBM_DAEMON_RENDEZVOUS_REQUEST_SIZE 133U
#define CBM_DAEMON_RENDEZVOUS_RESPONSE_SIZE 798U
/* Cross-version activation shutdown is a separate first-frame protocol which
 * remains parseable when normal HELLO would report a version/build conflict.
 * Request: u32 action @0 followed by the unchanged 133-byte rendezvous
 * identity @4. Response: u32 rendezvous ABI @0, u32 accepted @4, u64 active
 * client snapshot @8, u64 drained-connection snapshot @16 (the activation
 * requester excludes itself). */
#define CBM_DAEMON_ACTIVATION_SHUTDOWN_REQUEST_SIZE 137U
#define CBM_DAEMON_ACTIVATION_SHUTDOWN_RESPONSE_SIZE 24U

/* STATUS/STOP wire sizes. Requests carry only the requester's claimed build
 * fingerprint (kernel-peer-verified, cross-build by design). Responses are
 * fixed-size with a capped committed-client pid table. */
#define CBM_DAEMON_CONTROL_REQUEST_SIZE 65U
#define CBM_DAEMON_CONTROL_CLIENT_CAP 8U
#define CBM_DAEMON_STATUS_RESPONSE_SIZE 121U
#define CBM_DAEMON_STATUS_CACHE_PATH_SIZE 4096U
/* Separate operation: the frozen STATUS response remains exactly 121 bytes. */
#define CBM_DAEMON_STATUS_DETAILS_RESPONSE_SIZE \
    (CBM_DAEMON_STATUS_RESPONSE_SIZE + CBM_DAEMON_STATUS_CACHE_PATH_SIZE)
#define CBM_DAEMON_STOP_RESPONSE_SIZE 40U
#define CBM_DAEMON_RUNTIME_PROJECT_KEY_MAX 4096U
#define CBM_DAEMON_RUNTIME_APPLICATION_PAYLOAD_MAX (CBM_DAEMON_MAX_FRAME_SIZE - 16U)

/* Frame flags are operation codes. Every operation has one exact payload
 * length (or an explicitly length-prefixed payload); trailing bytes are a
 * protocol violation and close the connection without registering a client.
 * Multi-byte integers are encoded in network byte order. */
typedef enum {
    CBM_DAEMON_RUNTIME_OP_HELLO = 1,
    CBM_DAEMON_RUNTIME_OP_HEARTBEAT = 2,
    CBM_DAEMON_RUNTIME_OP_JOB_SUBSCRIBE = 3,
    CBM_DAEMON_RUNTIME_OP_JOB_UNSUBSCRIBE = 4,
    CBM_DAEMON_RUNTIME_OP_DISCONNECT = 5,
    CBM_DAEMON_RUNTIME_OP_APPLICATION_REQUEST = 6,
    CBM_DAEMON_RUNTIME_OP_APPLICATION_CANCEL = 7,
    CBM_DAEMON_RUNTIME_OP_ACTIVATION_SHUTDOWN = 8,
    /* Fire-and-forget departure notice sent by close_begin when it interrupts
     * an in-flight exchange. POSIX peers additionally signal departure via
     * shutdown()/EOF; Windows named pipes have no client half-close, so this
     * frame is what releases admission before the handle closes. No response
     * is sent: the client's receive path is already interrupted. */
    CBM_DAEMON_RUNTIME_OP_CLOSE_INTENT = 9,
    /* `daemon status` observability probe. Like ACTIVATION_SHUTDOWN this is a
     * one-shot authenticated first frame — no cohort, no HELLO, no admission —
     * so it works across build skew, which is exactly when status matters. */
    CBM_DAEMON_RUNTIME_OP_STATUS = 10,
    /* `daemon stop`. Same authentication shape as STATUS. Refuses while
     * committed clients exist (their pids come back in the response) and
     * otherwise begins the normal stopping sequence — including for a
     * PERMANENT generation, which this op and process kill alone may end. */
    CBM_DAEMON_RUNTIME_OP_STOP = 11,
    /* #2683: a HELLO whose build fingerprint was adopted from the cohort, not
     * computed by hashing the client's own image. Same payload and response
     * as HELLO; the daemon must prove the peer image itself, so an image it
     * cannot examine is answered CONNECT_PROOF_REQUIRED instead of being
     * admitted on the claim. A daemon that predates this op closes the
     * connection without an answer. */
    CBM_DAEMON_RUNTIME_OP_HELLO_UNPROVEN = 12,
    /* Empty response frame sent when an idle session is evicted. Requests
     * received after selection are not dispatched on that session. */
    CBM_DAEMON_RUNTIME_OP_EVICTED = 13,
    /* Authenticated read-only STATUS plus a NUL-terminated canonical cache
     * path in a fixed 4096-byte suffix. Empty means unavailable. */
    CBM_DAEMON_RUNTIME_OP_STATUS_DETAILS = 14,
} cbm_daemon_runtime_operation_t;

typedef enum {
    CBM_DAEMON_RUNTIME_ACTIVATION_INSTALL = 1,
    CBM_DAEMON_RUNTIME_ACTIVATION_UPDATE = 2,
    CBM_DAEMON_RUNTIME_ACTIVATION_UNINSTALL = 3,
} cbm_daemon_runtime_activation_action_t;

typedef struct {
    bool accepted;
    uint64_t active_clients;
    uint64_t active_connections;
} cbm_daemon_runtime_activation_result_t;

typedef struct cbm_daemon_runtime_service cbm_daemon_runtime_service_t;
typedef struct cbm_daemon_runtime_client cbm_daemon_runtime_client_t;

typedef enum {
    CBM_DAEMON_RUNTIME_SERVICE_STARTING = 1,
    CBM_DAEMON_RUNTIME_SERVICE_RUNNING = 2,
    CBM_DAEMON_RUNTIME_SERVICE_STOPPING = 3,
    CBM_DAEMON_RUNTIME_SERVICE_EXITED = 4,
} cbm_daemon_runtime_service_state_t;

/* Application requests are binary-safe and bounded. TRANSPORT_ERROR is local
 * to the client API and is never emitted as a valid wire response. BUSY is
 * generated by the runtime when a connection already has an in-flight request;
 * CANCELLED is the correlated, request-scoped cancellation result. */
typedef enum {
    CBM_DAEMON_RUNTIME_APPLICATION_TRANSPORT_ERROR = 0,
    CBM_DAEMON_RUNTIME_APPLICATION_OK = 1,
    CBM_DAEMON_RUNTIME_APPLICATION_BUSY = 2,
    CBM_DAEMON_RUNTIME_APPLICATION_UNAVAILABLE = 3,
    CBM_DAEMON_RUNTIME_APPLICATION_REJECTED = 4,
    CBM_DAEMON_RUNTIME_APPLICATION_HANDLER_ERROR = 5,
    CBM_DAEMON_RUNTIME_APPLICATION_CANCELLED = 6,
    /* The session was evicted before the daemon dispatched this request. */
    CBM_DAEMON_RUNTIME_APPLICATION_EVICTED = 7,
} cbm_daemon_runtime_application_status_t;

typedef uint64_t cbm_daemon_runtime_application_token_t;
#define CBM_DAEMON_RUNTIME_APPLICATION_TOKEN_INVALID UINT64_C(0)

typedef enum {
    CBM_DAEMON_RUNTIME_CANCEL_ERROR = -1,
    CBM_DAEMON_RUNTIME_CANCEL_STALE = 0,
    CBM_DAEMON_RUNTIME_CANCEL_ACCEPTED = 1,
} cbm_daemon_runtime_cancel_result_t;

typedef void cbm_daemon_runtime_application_session_t;

typedef cbm_daemon_runtime_application_session_t *(*cbm_daemon_runtime_application_session_open_fn)(
    void *context, cbm_daemon_client_id_t client_id, uint64_t authenticated_process_id);

/* For OK, response_out may receive a malloc-owned binary buffer which the
 * runtime frees after sending; NULL is valid only for a zero-length response.
 * Non-OK results must leave an empty response. The request buffer is an owned
 * runtime copy and remains valid only for the duration of this callback. */
typedef cbm_daemon_runtime_application_status_t (*cbm_daemon_runtime_application_request_fn)(
    void *context, cbm_daemon_runtime_application_session_t *session,
    cbm_daemon_runtime_application_token_t request_token, const uint8_t *request,
    uint32_t request_length, uint8_t **response_out, uint32_t *response_length_out);

/* Request cancellation is non-terminal and may arrive before request() enters.
 * The exact token must therefore remain sticky until that request observes it.
 * The callback must be nonblocking and safe while request() is running. */
typedef void (*cbm_daemon_runtime_application_request_cancel_fn)(
    void *context, cbm_daemon_runtime_application_session_t *session,
    cbm_daemon_runtime_application_token_t request_token);

/* cancel is terminal for the session and is invoked after coordinator
 * ownership is released. It may run before a newly-created request thread
 * enters request(), so the cancellation state must remain sticky. It must be
 * nonblocking, safe to invoke while request is running, and arrange for that
 * request to return promptly. open and close are synchronous and must also
 * return promptly; close is invoked exactly once after any request thread has
 * joined. Runtime teardown is necessarily cooperative at this callback
 * boundary; it never detaches or frees a still-running callback. */
typedef void (*cbm_daemon_runtime_application_session_cancel_fn)(
    void *context, cbm_daemon_runtime_application_session_t *session);
typedef void (*cbm_daemon_runtime_application_session_close_fn)(
    void *context, cbm_daemon_runtime_application_session_t *session);

typedef struct {
    void *context;
    cbm_daemon_runtime_application_session_open_fn session_open;
    cbm_daemon_runtime_application_request_fn request;
    cbm_daemon_runtime_application_request_cancel_fn request_cancel;
    cbm_daemon_runtime_application_session_cancel_fn session_cancel;
    cbm_daemon_runtime_application_session_close_fn session_close;
} cbm_daemon_runtime_application_callbacks_t;

typedef struct {
    const cbm_daemon_ipc_endpoint_t *endpoint;
    cbm_daemon_build_identity_t identity;
    /* Optional canonical path, copied at startup; never persisted in logs. */
    const char *cache_directory;
    const char *conflict_log_path;
    size_t conflict_log_cap_bytes;
    /* Maximum connections in the ordinary client pool, including connections
     * that have not completed HELLO. reserve_control_connection adds one slot
     * for daemon control requests. request_timeout_ms bounds unauthenticated
     * slots and must be finite. */
    uint32_t max_clients;
    uint64_t lease_timeout_ms;
    uint32_t request_timeout_ms;
    /* Bounds cooperative stop and retained participant-guard cleanup. Must be
     * finite, not CBM_DAEMON_IPC_WAIT_FOREVER. */
    uint32_t shutdown_timeout_ms;
    /* Disabled when all handlers are NULL. Otherwise all five handlers are
     * required. Function pointers and context are copied; the context's owner
     * must keep it alive until service_free returns true. */
    cbm_daemon_runtime_application_callbacks_t application;
    /* Born via `daemon start`: the service does not begin stopping when its
     * last committed client disconnects; only the stop/drain ops or an
     * explicit process kill end it. */
    bool permanent;
    /* Allow one extra connection to handle control requests at capacity. */
    bool reserve_control_connection;
    /* Use that extra connection to admit a client after evicting an idle one. */
    bool evict_idle_on_capacity;
} cbm_daemon_runtime_service_config_t;

typedef enum {
    CBM_DAEMON_RUNTIME_CONNECT_ERROR = 0,
    CBM_DAEMON_RUNTIME_CONNECT_ACCEPTED = 1,
    CBM_DAEMON_RUNTIME_CONNECT_CONFLICT = 2,
    CBM_DAEMON_RUNTIME_CONNECT_REJECTED = 3,
    /* Answer to OP_HELLO_UNPROVEN when the daemon could not examine the peer
     * image: retry with a plain HELLO carrying a self-computed fingerprint. */
    CBM_DAEMON_RUNTIME_CONNECT_PROOF_REQUIRED = 4,
} cbm_daemon_runtime_connect_status_t;

typedef struct {
    cbm_daemon_runtime_connect_status_t status;
    cbm_daemon_hello_status_t hello_status;
    cbm_daemon_client_id_t client_id;
    /* Kernel-authenticated PID of this client as observed by the daemon. */
    uint64_t authenticated_process_id;
    /* Nonzero only when the transport connect succeeded but no valid response
     * arrived in time: the kernel-reported PID of the process that holds the
     * endpoint. A held-but-mute endpoint is a live process whose runtime is
     * wedged (2026-08-29 zombie incident) — callers must report this PID
     * rather than fold the failure into plain absence. */
    uint64_t muted_endpoint_holder_pid;
    cbm_daemon_conflict_t conflict;
    char message[CBM_DAEMON_CONFLICT_MESSAGE_SIZE];
} cbm_daemon_runtime_connect_result_t;

/* The fixed HELLO request contains only rendezvous ABI, semantic version, and
 * exact executable SHA-256. It has no detailed ABI, client-ID, PID, user, or
 * endpoint fields. Strings are NUL-terminated and zero padded. Encoding and
 * validation depend only on these stable fields; detailed identity fields may
 * be zero or unknown without changing the bytes. */
bool cbm_daemon_runtime_hello_request_encode(uint8_t out[CBM_DAEMON_RENDEZVOUS_REQUEST_SIZE],
                                             const cbm_daemon_build_identity_t *identity);

/* Resolve process_id through the OS kernel's process metadata and hash the
 * executable image rather than reopening an unbound pathname. Linux hashes an
 * open /proc/<pid>/exe handle anchored to one process instance; macOS accepts
 * an opened path only while its vnode is present in that process's executable
 * mappings before and after hashing. Windows holds one process instance and a
 * stable, non-share-write image-file handle across the hash, with path and
 * creation-time snapshots around it (the Windows loader's image-section
 * replacement restriction supplies the final path-to-mapping binding).
 * Unsupported, inaccessible, replaced, or otherwise raced images fail closed.
 * The daemon hashes and retains its stable native image object at startup;
 * HELLO first compares a bracketed peer's mapped-image file identity with that
 * retained object. A provable identity match avoids re-hashing. Different or
 * unverifiable identities fall back to this full process-image fingerprint so
 * byte-identical copies remain compatible while changed copies are rejected.
 * Stateful HELLO admission requires the proven or computed fingerprint to
 * match both the claimed and active build fingerprints. */
bool cbm_daemon_runtime_process_build_fingerprint(uint64_t process_id,
                                                  char out[CBM_DAEMON_BUILD_FINGERPRINT_SIZE]);

/* Ask any current daemon generation to drain before install/update/uninstall.
 * This is not a normal HELLO and never creates an application session. The
 * kernel-authenticated peer image must match identity->build_fingerprint, but
 * that build is deliberately allowed to differ from the active daemon. A true
 * return means a fixed response was received; inspect result_out->accepted.
 * timeout_ms must be finite. */
bool cbm_daemon_runtime_request_activation_shutdown(
    const cbm_daemon_ipc_endpoint_t *endpoint, const cbm_daemon_build_identity_t *identity,
    cbm_daemon_runtime_activation_action_t action, uint32_t timeout_ms,
    cbm_daemon_runtime_activation_result_t *result_out);

typedef struct {
    bool permanent;
    bool stopping;
    uint16_t committed_clients;
    uint32_t daemon_pid;
    uint8_t client_count; /* entries in client_pids, capped at the wire limit */
    uint32_t client_pids[CBM_DAEMON_CONTROL_CLIENT_CAP];
    char build_fingerprint[CBM_DAEMON_BUILD_FINGERPRINT_SIZE];
    char semantic_version[CBM_DAEMON_SEMVER_SIZE];
    /* Meaningful even when the status request itself FAILED: nonzero when the
     * endpoint accepted the transport connect but answered nothing — the
     * kernel-reported PID of the mute holder. `daemon status` uses this to
     * name a zombie generation instead of reporting bare "not running". */
    uint64_t muted_endpoint_holder_pid;
} cbm_daemon_runtime_status_t;

typedef struct {
    cbm_daemon_runtime_status_t status;
    char cache_directory[CBM_DAEMON_STATUS_CACHE_PATH_SIZE];
} cbm_daemon_runtime_status_details_t;

typedef struct {
    bool accepted; /* stopping was initiated */
    bool busy;     /* refused: committed clients hold the daemon */
    uint16_t committed_clients;
    uint8_t client_count;
    uint32_t client_pids[CBM_DAEMON_CONTROL_CLIENT_CAP];
} cbm_daemon_runtime_stop_result_t;

/* One-shot authenticated status probe (no cohort, no HELLO, no admission).
 * Works across build skew. A true return means a valid response arrived. */
bool cbm_daemon_runtime_request_status(const cbm_daemon_ipc_endpoint_t *endpoint,
                                       const cbm_daemon_build_identity_t *identity,
                                       uint32_t timeout_ms,
                                       cbm_daemon_runtime_status_t *status_out);

/* Prefer STATUS_DETAILS, then fall back to legacy STATUS within one timeout.
 * A successful legacy reply leaves cache_directory empty. */
bool cbm_daemon_runtime_request_status_details(const cbm_daemon_ipc_endpoint_t *endpoint,
                                               const cbm_daemon_build_identity_t *identity,
                                               uint32_t timeout_ms,
                                               cbm_daemon_runtime_status_details_t *details_out);

/* One-shot authenticated stop request. Refuses while committed clients exist
 * (result_out lists their pids); otherwise begins the stopping sequence, for
 * permanent generations too. */
bool cbm_daemon_runtime_request_stop(const cbm_daemon_ipc_endpoint_t *endpoint,
                                     const cbm_daemon_build_identity_t *identity,
                                     uint32_t timeout_ms,
                                     cbm_daemon_runtime_stop_result_t *result_out);

/* #2277: the actionable half of a version/build conflict refusal. The
 * conflict text itself (cbm_daemon_conflict_format) is wire-validated
 * byte-for-byte across generations and must not change, so the remedy is a
 * separate, client-side sentence built from the cross-build STATUS probe:
 * which daemon holds the endpoint (pid, version, lifetime), which CBM
 * sessions keep it alive, and how to clear it. active may be NULL when the
 * status probe did not answer. Returns false (out empty) on truncation. */
#define CBM_DAEMON_CONFLICT_REMEDY_SIZE 640U
bool cbm_daemon_conflict_remedy_format(const cbm_daemon_runtime_status_t *active, char *out,
                                       size_t out_size);

/* Performs the complete guarded first-participant handoff, starts listening
 * synchronously, then owns both that participant claim and its
 * accept/connection threads. All config scalar/text data is copied. endpoint
 * is borrowed only for this synchronous call and may be freed after a
 * successful return. Only one service may listen at an endpoint. */
cbm_daemon_runtime_service_t *cbm_daemon_runtime_service_start(
    const cbm_daemon_runtime_service_config_t *config);

/* Host-start variant for preparing inert application resources before the
 * listener. The caller must acquire the endpoint lifetime reservation first;
 * this lets the host defer watcher/UI/diagnostic threads until the call has
 * succeeded. A successful start transfers the reservation into the service
 * and clears *reservation_io. On failure it remains owned by the caller unless
 * the service had already adopted it and released it during rollback. */
cbm_daemon_runtime_service_t *cbm_daemon_runtime_service_start_reserved(
    const cbm_daemon_runtime_service_config_t *config,
    cbm_daemon_ipc_lifetime_reservation_t **reservation_io);

cbm_daemon_runtime_service_state_t cbm_daemon_runtime_service_state(
    cbm_daemon_runtime_service_t *service);
size_t cbm_daemon_runtime_service_active_clients(cbm_daemon_runtime_service_t *service);
/* Monotonic count of every admission since service start; never decremented.
 * Use for "has any client ever connected" decisions — the live count above
 * can read zero between two short-lived sessions. */
uint64_t cbm_daemon_runtime_service_clients_admitted_total(cbm_daemon_runtime_service_t *service);
/* Includes connections still waiting for their first frame and the optional
 * control connection (in addition to max_clients). */
size_t cbm_daemon_runtime_service_active_connections(cbm_daemon_runtime_service_t *service);

/* Re-evaluate an ephemeral generation that is lingering after its last committed
 * client disconnected (the bounded cold-storm debounce). Retires it once the
 * linger window elapses with no new client committing; the bound also rules out
 * an unbounded idle hang. The host lifetime loop calls this every tick; it is a
 * no-op unless a last-committed-client linger is armed. */
void cbm_daemon_runtime_service_reconcile_lifetime(cbm_daemon_runtime_service_t *service);
/* #2178/#3188 heartbeat over the listener's runtime artifacts, including the
 * published rendezvous socket, plus the participant guard the service owns
 * when it started itself; see cbm_daemon_ipc_listener_touch for the 1/0/-1
 * result. Call only from the thread that stops and frees the service, which
 * is the only thread that closes the listener. */
int cbm_daemon_runtime_service_touch_listener(cbm_daemon_runtime_service_t *service);
size_t cbm_daemon_runtime_service_job_subscribers(cbm_daemon_runtime_service_t *service,
                                                  const char *project_key);
uint64_t cbm_daemon_runtime_service_client_process_id(cbm_daemon_runtime_service_t *service,
                                                      cbm_daemon_client_id_t client_id);

/* Wait functions use a monotonic deadline and never sleep past timeout_ms. */
bool cbm_daemon_runtime_service_wait_for_clients(cbm_daemon_runtime_service_t *service,
                                                 size_t expected, uint32_t timeout_ms);
bool cbm_daemon_runtime_service_wait_for_connections(cbm_daemon_runtime_service_t *service,
                                                     size_t expected, uint32_t timeout_ms);
bool cbm_daemon_runtime_service_wait_exited(cbm_daemon_runtime_service_t *service,
                                            uint32_t timeout_ms);

/* Worker supervisors report the end of two-phase cancellation through this
 * API. The service cannot exit while a cancelled job remains unreaped. */
bool cbm_daemon_runtime_service_job_reaped(cbm_daemon_runtime_service_t *service,
                                           const char *project_key);

/* Emergency/test teardown only. Normal lifetime is connection-owned: the
 * final disconnect makes STOPPING terminal, drains/reaps within the configured
 * bound, and exits automatically. stop is itself bounded by timeout_ms. */
bool cbm_daemon_runtime_service_stop(cbm_daemon_runtime_service_t *service, uint32_t timeout_ms);
/* Before wait_exited or a successful stop this returns false without teardown.
 * Otherwise it returns true only after every thread is joined, the owned
 * participant guard is released, and the service allocation is destroyed. A
 * false return retains the service and all retry authority; the caller must
 * retry or fail-stop the owning process. */
bool cbm_daemon_runtime_service_free(cbm_daemon_runtime_service_t *service);

/* A successful return is connection-bound. The daemon delivers an explicit
 * mismatch result (and persists it) before closing a rejected connection.
 * Client exchange timeouts must be finite, not CBM_DAEMON_IPC_WAIT_FOREVER. */
cbm_daemon_runtime_client_t *cbm_daemon_runtime_client_connect(
    const cbm_daemon_ipc_endpoint_t *endpoint, const cbm_daemon_build_identity_t *identity,
    uint32_t timeout_ms, cbm_daemon_runtime_connect_result_t *result_out);

/* As cbm_daemon_runtime_client_connect, but identity->build_fingerprint was
 * adopted from the active cohort instead of computed from this process's own
 * image (#2683). Sends OP_HELLO_UNPROVEN: the daemon admits only a peer image
 * it proves to be its own build (same file, a verified copy, or a full hash),
 * and answers CBM_DAEMON_RUNTIME_CONNECT_PROOF_REQUIRED when it cannot
 * examine the image at all. */
cbm_daemon_runtime_client_t *cbm_daemon_runtime_client_connect_unproven(
    const cbm_daemon_ipc_endpoint_t *endpoint, const cbm_daemon_build_identity_t *identity,
    uint32_t timeout_ms, cbm_daemon_runtime_connect_result_t *result_out);

cbm_daemon_client_id_t cbm_daemon_runtime_client_id(const cbm_daemon_runtime_client_t *client);
uint64_t cbm_daemon_runtime_client_process_id(const cbm_daemon_runtime_client_t *client);

/* Poll an idle client connection for its eviction notice without sending a
 * request. A valid notice marks the client unusable. The caller remains
 * responsible for closing the client. */
bool cbm_daemon_runtime_client_poll_evicted(cbm_daemon_runtime_client_t *client);

cbm_daemon_subscription_result_t cbm_daemon_runtime_client_job_subscribe(
    cbm_daemon_runtime_client_t *client, const char *project_key,
    cbm_daemon_subscription_id_t *subscription_id_out, uint32_t timeout_ms);
bool cbm_daemon_runtime_client_job_unsubscribe(cbm_daemon_runtime_client_t *client,
                                               cbm_daemon_subscription_id_t subscription_id,
                                               uint32_t timeout_ms);
bool cbm_daemon_runtime_client_heartbeat(cbm_daemon_runtime_client_t *client, uint32_t timeout_ms);

/* Reserve a monotonically increasing token for the next application request.
 * Only one unstarted reservation may exist per client. It must be consumed by
 * request_tagged() (or the client must be closed) before another reservation.
 * Tokens are never reused within a client connection. */
bool cbm_daemon_runtime_client_application_token_reserve(
    cbm_daemon_runtime_client_t *client, cbm_daemon_runtime_application_token_t *token_out);

/* Send a one-way cancellation control for an exact reserved/active request.
 * ACCEPTED means the control was queued or written; callback completion is the
 * final cancellation linearization point. Stale/wrong tokens are harmless. */
cbm_daemon_runtime_cancel_result_t cbm_daemon_runtime_client_application_cancel(
    cbm_daemon_runtime_client_t *client, cbm_daemon_runtime_application_token_t request_token);

/* Executes one binary application request. Calls on one client are serialized.
 * response_out is malloc-owned on OK and must be freed by the caller; an empty
 * OK response is represented by NULL/0. Invalid/oversized requests are rejected
 * locally without poisoning an otherwise usable client. */
cbm_daemon_runtime_application_status_t cbm_daemon_runtime_client_application_request(
    cbm_daemon_runtime_client_t *client, const void *request, uint32_t request_length,
    uint8_t **response_out, uint32_t *response_length_out, uint32_t timeout_ms);

/* Execute using the sole outstanding token returned by token_reserve(). This
 * is the cancellable frontend path; the legacy helper above reserves
 * internally. request_sent_out reports whether the application frame crossed
 * the local transport, including failures while awaiting its response. */
cbm_daemon_runtime_application_status_t cbm_daemon_runtime_client_application_request_tagged(
    cbm_daemon_runtime_client_t *client, cbm_daemon_runtime_application_token_t request_token,
    const void *request, uint32_t request_length, uint8_t **response_out,
    uint32_t *response_length_out, bool *request_sent_out, uint32_t timeout_ms);

/* Begin a two-phase close without freeing the client. This atomically rejects
 * future exchanges and interrupts an exchange already in flight. Exactly one
 * caller may begin close. After all threads that could have entered a client
 * API are joined, close_finish closes/frees the retained handle. */
bool cbm_daemon_runtime_client_close_begin(cbm_daemon_runtime_client_t *client);

/* Finish a close begun by close_begin. Sends DISCONNECT when the transport was
 * not interrupted, always closes/frees the local handle, and returns whether
 * the daemon acknowledged DISCONNECT. The client is invalid after this call. */
bool cbm_daemon_runtime_client_close_finish(cbm_daemon_runtime_client_t *client,
                                            uint32_t timeout_ms);

/* One-call convenience wrapper around close_begin + close_finish. Ownership on
 * the server is tied to EOF as well as the explicit operation. This remains
 * safe with one exchange that was already in flight, but callers with a worker
 * that may be immediately about to enter an exchange must use the two-phase API
 * and join that worker before close_finish. */
bool cbm_daemon_runtime_client_close(cbm_daemon_runtime_client_t *client, uint32_t timeout_ms);

#ifdef CBM_ENABLE_TEST_SEAMS
/* #1383 test seam: force peer-image verification to fail so tests can exercise
 * the rejection-response path from the in-process harness. */
void cbm_daemon_runtime_force_peer_image_unverified_for_testing(bool force);
/* #1539 test seam: force the peer image to be FINGERPRINTABLE but different,
 * i.e. the tamper case that must still be rejected after unverifiable images
 * became admissible. */
void cbm_daemon_runtime_force_peer_image_mismatch_for_testing(bool force);
/* #1955 test seam: make the peer look like a different file with identical
 * bytes (second install path, package-manager copy) so the fingerprint
 * fallback runs; the counter reports how many full-image fingerprints the
 * HELLO path has computed in this process. */
void cbm_daemon_runtime_force_peer_image_distinct_copy_for_testing(bool force);
uint64_t cbm_daemon_runtime_peer_image_hashes_for_testing(void);
/* Fail the post-hash identity re-check of every fingerprinting image
 * acquisition after its digest was computed (the in-process peer's re-check
 * otherwise always holds). */
void cbm_daemon_runtime_fail_image_recheck_after_hash_for_testing(bool fail);
/* #2683 test seam: shape the answer to HELLO_UNPROVEN only, so the daemon's
 * own control and readiness HELLOs stay real. UNVERIFIABLE drives the hook's
 * PROOF_REQUIRED fallback, MISMATCH a rejected image, and SLOW a proof that
 * outlasts the hook's connect budget. A daemon process takes it from
 * CBM_TEST_DAEMON_UNPROVEN_PEER_IMAGE (see main.c). */
typedef enum {
    CBM_DAEMON_RUNTIME_UNPROVEN_SEAM_OFF = 0,
    CBM_DAEMON_RUNTIME_UNPROVEN_SEAM_UNVERIFIABLE = 1,
    CBM_DAEMON_RUNTIME_UNPROVEN_SEAM_MISMATCH = 2,
    CBM_DAEMON_RUNTIME_UNPROVEN_SEAM_SLOW = 3,
} cbm_daemon_runtime_unproven_seam_t;
void cbm_daemon_runtime_force_unproven_peer_image_for_testing(
    cbm_daemon_runtime_unproven_seam_t mode);
/* Abandoned-request containment seams (2026-08-29 zombie incident). The
 * timeout override shrinks the join ceiling to test scale; zero restores the
 * production constant. The hook replaces the terminal containment stop with a
 * recordable callback so an in-process harness survives the trigger; NULL
 * restores process termination. */
typedef void (*cbm_daemon_runtime_containment_hook_t)(const char *component);
void cbm_daemon_runtime_set_abandoned_request_join_timeout_for_testing(uint32_t timeout_ms);
void cbm_daemon_runtime_set_containment_hook_for_testing(
    cbm_daemon_runtime_containment_hook_t hook);
/* Cold-storm ephemeral-linger seam (2026-09). Overrides the bounded linger
 * window the last-committed-client retirement grants while cohort participants
 * are mid-bootstrap, so a test drives both the linger and its expiry backstop
 * in test time. UINT32_MAX restores the production constant; any other value
 * (0 = expire immediately) overrides. Process-global; reset it after use. */
void cbm_daemon_runtime_service_set_ephemeral_linger_timeout_for_testing(uint32_t timeout_ms);
/* Set the worker's final-response drain deadline to zero. Process-global;
 * reset it after use. Parked eviction notices outlive this deadline. */
void cbm_daemon_runtime_skip_worker_drain_for_testing(bool skip);
/* Connection-cap seams (flaky-ledger item 12). While held, the two bounded
 * waits on a peer in the connection-cap path end only on that peer: a
 * connection that has not sent its first frame keeps its worker slot until it
 * closes (or the service stops) instead of until the request deadline, and an
 * inline rejection's drain (Windows; a no-op on POSIX) lasts until the peer
 * closes instead of 250 ms. A "slow hello" becomes a state the test releases,
 * not a window it races. Process-global; reset it after use. */
void cbm_daemon_runtime_hold_peer_waits_for_testing(bool hold);
/* The hook runs on the client thread, the accept thread for inline rejection,
 * or the overflow worker before interrupting a victim. None of these points
 * hold the service mutex. NULL removes the hook. */
typedef enum {
    CBM_DAEMON_RUNTIME_HELLO_POINT_CLIENT_CONNECTED = 0, /* transport up, HELLO not sent */
    CBM_DAEMON_RUNTIME_HELLO_POINT_CLIENT_SENT,          /* HELLO send attempted */
    CBM_DAEMON_RUNTIME_HELLO_POINT_DAEMON_REJECTING,     /* inline rejection not yet written */
    CBM_DAEMON_RUNTIME_HELLO_POINT_DAEMON_REJECTED,      /* inline rejection written + closed */
    CBM_DAEMON_RUNTIME_HELLO_POINT_DAEMON_EVICTING,      /* victim selected, read not interrupted */
} cbm_daemon_runtime_hello_point_t;
typedef void (*cbm_daemon_runtime_hello_hook_t)(cbm_daemon_runtime_hello_point_t point);
void cbm_daemon_runtime_set_hello_hook_for_testing(cbm_daemon_runtime_hello_hook_t hook);

/* Executable-image fingerprint-cache seams. reset empties the cache, zeroes
 * the hash counter and disarms the stub; a test that arms the stub must reset
 * before its first assertion, because an armed stub replaces every later
 * fingerprint in the process. resolve drives a synthetic file identity through
 * the exact resolve-then-commit path the acquire sites use: `before` is the
 * identity the digest is keyed on, `after` the identity observed after the
 * hash, and the digest is committed only when the two agree. It refuses unless
 * the stub is armed, since no native image backs a synthetic identity. */
typedef struct {
    uint64_t device;
    uint64_t inode;
    uint64_t size;
    int64_t mtime_seconds;
    int64_t mtime_nanoseconds;
    int64_t ctime_seconds;
    int64_t ctime_nanoseconds;
} cbm_daemon_runtime_fingerprint_identity_for_testing_t;
void cbm_daemon_runtime_fingerprint_cache_reset_for_testing(void);
void cbm_daemon_runtime_fingerprint_cache_set_hash_stub_for_testing(const char *digest);
int cbm_daemon_runtime_fingerprint_hash_call_count_for_testing(void);
bool cbm_daemon_runtime_fingerprint_cache_resolve_for_testing(
    const cbm_daemon_runtime_fingerprint_identity_for_testing_t *before,
    const cbm_daemon_runtime_fingerprint_identity_for_testing_t *after,
    char out[CBM_DAEMON_BUILD_FINGERPRINT_SIZE]);
#endif

#endif /* CBM_DAEMON_RUNTIME_H */
