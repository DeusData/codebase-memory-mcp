/* Safety of explicit finite control-flow models. Every branch is possible.
 * The same deterministic protocol runs independently on each named object.
 * Events on another object leave the current state unchanged. This allows
 * one product of (block, state) per object instead of an exponential joint
 * space. It would be unsound to add state-dependent guards to this model. */
#include "verify/protocol.h"

#include "foundation/json_writer.h"
#include "foundation/mem_core.h"
#include "foundation/sha256.h"
#include "verify/api.h"
#include <stdint.h>
#include <string.h>
#include <yyjson/yyjson.h>

enum {
    OBJECTS = 16,
    STATES = 32,
    EVENTS = 64,
    TRANSITIONS = 512,
    BLOCKS = 256,
    BRANCHES = 16,
    PRODUCT = BLOCKS * STATES,
    HEADER = 4 + CBM_SHA256_HEX_LEN + 1
};

typedef struct {
    unsigned object, event, count;
    unsigned next[BRANCHES];
} protocol_block;

typedef struct {
    unsigned objects, states, events, blocks, initial;
    const char *object[OBJECTS], *state[STATES], *event[EVENTS];
    unsigned allowed;                     /* bit set for each accepted exit state */
    unsigned destination[STATES][EVENTS]; /* state + 1, or zero for an illegal event */
    protocol_block code[BLOCKS];
} machine;

typedef struct {
    unsigned queue[PRODUCT], parent[PRODUCT], path[PRODUCT], length;
    uint32_t marks[OBJECTS][BLOCKS];
    bool seen[BLOCKS];
    unsigned order[BLOCKS];
} search;

typedef struct {
    unsigned object, state, block, length;
    bool bad_exit;
    unsigned path[PRODUCT];
} violation;

typedef struct {
    machine m;
    char digest[CBM_SHA256_HEX_LEN + 1];
    const char *status, *reason, *certificate;
    bool replay;
    violation fault;
} result;

static bool reject(result *r, const char *status, const char *reason) {
    r->status = status;
    r->reason = reason;
    return false;
}

static const char *identifier(yyjson_val *v) {
    const char *s = yyjson_get_str(v);
    size_t n = yyjson_get_len(v);
    if (!s || !n || n > 63)
        return NULL;
    for (size_t i = 0; i < n; i++) {
        char c = s[i];
        if (c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
            (i && c >= '0' && c <= '9'))
            continue;
        return NULL;
    }
    return s;
}

static unsigned lookup(const char *const *names, unsigned n, yyjson_val *v) {
    const char *s = identifier(v);
    if (s)
        for (unsigned i = 0; i < n; i++)
            if (!strcmp(s, names[i]))
                return i;
    return n;
}

static unsigned read_names(yyjson_val *arr, const char **names, unsigned cap) {
    size_t n = yyjson_arr_size(arr);
    if (n > cap)
        return 0;
    for (unsigned i = 0; i < n; i++) {
        yyjson_val *v = yyjson_arr_get(arr, i);
        names[i] = identifier(v);
        if (!names[i] || lookup(names, i, v) < i)
            return 0;
    }
    return (unsigned)n;
}

static bool load_states(machine *m, yyjson_val *root) {
    m->objects = read_names(yyjson_obj_get(root, "objects"), m->object, OBJECTS);
    m->states = read_names(yyjson_obj_get(root, "states"), m->state, STATES);
    m->initial = lookup(m->state, m->states, yyjson_obj_get(root, "initial"));
    yyjson_val *accept = yyjson_obj_get(root, "accept");
    size_t count = yyjson_arr_size(accept);
    if (!m->objects || m->initial >= m->states || !count || count > m->states)
        return false;
    for (size_t i = 0; i < count; i++) {
        unsigned id = lookup(m->state, m->states, yyjson_arr_get(accept, i));
        if (id >= m->states || (m->allowed & (1u << id)))
            return false;
        m->allowed |= 1u << id;
    }
    return true;
}

static bool load_transitions(machine *m, yyjson_val *arr) {
    size_t count = yyjson_arr_size(arr);
    if (!count || count > TRANSITIONS)
        return false;
    for (size_t i = 0; i < count; i++) {
        yyjson_val *row = yyjson_arr_get(arr, i);
        if (yyjson_arr_size(row) != 3)
            return false;
        unsigned src = lookup(m->state, m->states, yyjson_arr_get(row, 0));
        unsigned dst = lookup(m->state, m->states, yyjson_arr_get(row, 2));
        yyjson_val *name = yyjson_arr_get(row, 1);
        unsigned event = lookup(m->event, m->events, name);
        if (src >= m->states || dst >= m->states || event >= EVENTS || !identifier(name))
            return false;
        if (event == m->events)
            m->event[m->events++] = identifier(name);
        if (m->destination[src][event])
            return false;
        m->destination[src][event] = dst + 1;
    }
    return true;
}

static bool load_block(machine *m, protocol_block *b, yyjson_val *obj) {
    yyjson_val *next = yyjson_obj_get(obj, "next");
    yyjson_val *name = yyjson_obj_get(obj, "object");
    yyjson_val *event = yyjson_obj_get(obj, "event");
    if (!yyjson_is_arr(next) || yyjson_arr_size(next) > BRANCHES)
        return false;
    b->object = OBJECTS;
    if (name || event) {
        b->object = lookup(m->object, m->objects, name);
        b->event = lookup(m->event, m->events, event);
        if (b->object >= m->objects || b->event >= m->events)
            return false;
    }
    /* Exact arity plus all required fields rejects duplicates and extensions,
     * including guards, exceptional transfers and aliases with unknown meaning. */
    if (yyjson_obj_size(obj) != (name ? 3u : 1u))
        return false;
    b->count = (unsigned)yyjson_arr_size(next);
    for (unsigned j = 0; j < b->count; j++) {
        yyjson_val *v = yyjson_arr_get(next, j);
        if (!yyjson_is_uint(v) || yyjson_get_uint(v) >= m->blocks)
            return false;
        b->next[j] = (unsigned)yyjson_get_uint(v);
        for (unsigned k = 0; k < j; k++)
            if (b->next[j] == b->next[k])
                return false;
    }
    return true;
}

static bool parse_model(result *r, yyjson_val *root) {
    machine *m = &r->m;
    if (yyjson_obj_size(root) != 6 || !load_states(m, root))
        return reject(r, "input_error",
                      "Expected distinct states, objects, initial and accepted states");
    if (!load_transitions(m, yyjson_obj_get(root, "transitions")))
        return reject(r, "input_error", "Expected unique deterministic state/event transitions");
    yyjson_val *blocks = yyjson_obj_get(root, "blocks");
    if (!yyjson_arr_size(blocks) || yyjson_arr_size(blocks) > BLOCKS)
        return reject(r, "input_error", "Expected 1 to 256 protocol blocks");
    m->blocks = (unsigned)yyjson_arr_size(blocks);
    unsigned used = 0;
    bool exits = false;
    for (unsigned i = 0; i < m->blocks; i++) {
        protocol_block *b = &m->code[i];
        if (!load_block(m, b, yyjson_arr_get(blocks, i)))
            return reject(r, "input_error", "Invalid block, object, event or successor");
        if (b->object < m->objects)
            used |= 1u << b->object;
        if (!b->count)
            exits = true;
    }
    if (!exits || used != (1u << m->objects) - 1)
        return reject(r, "unsupported", "An exit and an event for each object are required");
    return true;
}

/* Evidence format HP1.<model digest>.<block discovery order>[p|w]<payload>.
 * All indices occupy two lowercase hex digits, state masks eight. The order
 * certifies reachability from block zero for every block, including exits. */
#ifndef CBM_VERIFY_REPLAY_ONLY
static void encode(char *dst, unsigned value, unsigned digits) {
    while (digits) {
        dst[--digits] = "0123456789abcdef"[value & 15];
        value >>= 4;
    }
}

static bool order_blocks(const machine *m, search *s) {
    s->seen[0] = true;
    s->order[0] = 0;
    unsigned tail = 1;
    for (unsigned i = 0; i < tail; i++) {
        const protocol_block *b = &m->code[s->order[i]];
        for (unsigned j = 0; j < b->count; j++) {
            unsigned next = b->next[j];
            if (s->seen[next])
                continue;
            s->seen[next] = true;
            s->order[tail++] = next;
        }
    }
    return tail == m->blocks;
}

static void record_path(search *s, unsigned id) {
    unsigned n = 0;
    for (unsigned p = id; p != PRODUCT; p = s->parent[p])
        n++;
    if (s->length && s->length <= n)
        return;
    s->length = n;
    for (unsigned p = id; p != PRODUCT; p = s->parent[p])
        s->path[--n] = p / STATES;
}

/* BFS over the finite product visits each pair at most once. Retain the
 * shortest violation across objects so an earlier fault on a different
 * object can never precede the reported fault in a concrete replay. */
static void explore(const machine *m, search *s, unsigned object) {
    uint32_t *marks = s->marks[object];
    marks[0] = 1u << m->initial;
    s->queue[0] = m->initial;
    s->parent[m->initial] = PRODUCT;
    unsigned tail = 1;
    for (unsigned head = 0; head < tail; head++) {
        unsigned id = s->queue[head], state = id % STATES;
        const protocol_block *b = &m->code[id / STATES];
        if (b->object == object) {
            unsigned dst = m->destination[state][b->event];
            if (!dst) {
                record_path(s, id);
                return;
            }
            state = dst - 1;
        }
        if (!b->count && !(m->allowed & (1u << state))) {
            record_path(s, id);
            return;
        }
        for (unsigned i = 0; i < b->count; i++) {
            unsigned next = b->next[i];
            if (marks[next] & (1u << state))
                continue;
            marks[next] |= 1u << state;
            unsigned child = next * STATES + state;
            s->parent[child] = id;
            s->queue[tail++] = child;
        }
    }
}

static char *derive(result *r) {
    search *s = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*s));
    if (!s)
        return NULL;
    const machine *m = &r->m;
    if (!order_blocks(m, s)) {
        cbm_free(CBM_MEM_CLASS_OTHER, s);
        reject(r, "unsupported", "All blocks must be reachable from entry block 0");
        return NULL;
    }
    for (unsigned i = 0; i < m->objects; i++)
        explore(m, s, i);
    unsigned size = s->length ? s->length * 2 : m->objects * m->blocks * 8;
    char *proof = cbm_alloc(CBM_MEM_CLASS_OTHER, HEADER + m->blocks * 2 + size + 2);
    if (proof) {
        memcpy(proof, "HP1.", 4);
        memcpy(proof + 4, r->digest, CBM_SHA256_HEX_LEN);
        proof[HEADER - 1] = '.';
        char *p = proof + HEADER;
        for (unsigned i = 0; i < m->blocks; i++, p += 2)
            encode(p, s->order[i], 2);
        if (s->length) {
            *p++ = 'w';
            for (unsigned i = 0; i < s->length; i++, p += 2)
                encode(p, s->path[i], 2);
        } else {
            *p++ = 'p';
            for (unsigned i = 0; i < m->objects; i++)
                for (unsigned j = 0; j < m->blocks; j++, p += 8)
                    encode(p, s->marks[i][j], 8);
        }
        *p = '\0';
    }
    cbm_free(CBM_MEM_CLASS_OTHER, s);
    return proof;
}

/* Replay only. This side consumes the original model and proof bytes. It
 * never uses the searcher's predecessor map, worklist, or reachable sets. */
#endif

static bool decode(const char *p, unsigned digits, unsigned *out) {
    unsigned x = 0;
    for (unsigned i = 0; i < digits; i++) {
        char c = p[i];
        x <<= 4;
        if (c >= '0' && c <= '9')
            x |= (unsigned)(c - '0');
        else if (c >= 'a' && c <= 'f')
            x |= (unsigned)(c - 'a') + 10;
        else
            return false;
    }
    *out = x;
    return true;
}

static bool check_order(const machine *m, const char *p) {
    enum { UNSEEN, READY, DONE };
    unsigned char mark[BLOCKS] = {0};
    mark[0] = READY;
    for (unsigned i = 0; i < m->blocks; i++, p += 2) {
        unsigned id;
        if (!decode(p, 2, &id) || id >= m->blocks || mark[id] != READY)
            return false;
        mark[id] = DONE;
        const protocol_block *b = &m->code[id];
        for (unsigned j = 0; j < b->count; j++) {
            unsigned next = b->next[j];
            if (mark[next] == UNSEEN)
                mark[next] = READY;
        }
    }
    return true;
}

static bool check_transfer(const machine *m, unsigned obj, unsigned block, const unsigned *marks) {
    const protocol_block *b = &m->code[block];
    unsigned post = 0;
    for (unsigned state = 0; state < m->states; state++) {
        if (!(marks[block] & (1u << state)))
            continue;
        if (b->object != obj)
            post |= 1u << state;
        else {
            unsigned dest = m->destination[state][b->event];
            if (dest == 0)
                return false;
            post |= 1u << (dest - 1);
        }
    }
    if (!b->count)
        return !(post & ~m->allowed);
    for (unsigned j = 0; j < b->count; j++)
        if (post & ~marks[b->next[j]])
            return false;
    return true;
}

/* Inductive enclosure suffices. Initiation + preservation on every edge +
 * exit checks cover loops without unrolling or a termination assumption. */
static bool check_invariants(const machine *m, const char *p) {
    if (!m->objects || m->objects > OBJECTS || !m->blocks || m->blocks > BLOCKS ||
        strlen(p) != (size_t)m->objects * m->blocks * 8U)
        return false;
    for (unsigned i = 0; i < m->objects; i++) {
        unsigned marks[BLOCKS] = {0};
        for (unsigned j = 0; j < m->blocks; j++, p += 8) {
            if (!decode(p, 8, &marks[j]) || !marks[j] ||
                (m->states < STATES && (marks[j] >> m->states)))
                return false;
        }
        if (!(marks[0] & (1u << m->initial)))
            return false;
        for (unsigned j = 0; j < m->blocks; j++)
            if (!check_transfer(m, i, j, marks))
                return false;
    }
    return true;
}

static bool successor(const protocol_block *b, unsigned id) {
    for (unsigned i = 0; i < b->count; i++)
        if (b->next[i] == id)
            return true;
    return false;
}

static bool check_path(const machine *m, const char *p, violation *fault) {
    size_t bytes = strlen(p);
    if (!bytes || bytes % 2 || bytes > 2 * PRODUCT)
        return false;
    unsigned n = (unsigned)(bytes / 2), state[OBJECTS];
    for (unsigned i = 0; i < m->objects; i++)
        state[i] = m->initial;
    for (unsigned i = 0; i < n; i++, p += 2) {
        unsigned id;
        if (!decode(p, 2, &id) || id >= m->blocks)
            return false;
        if (!i ? id != 0 : !successor(&m->code[fault->path[i - 1]], id))
            return false;
        fault->path[i] = id;
        const protocol_block *b = &m->code[id];
        unsigned failed = OBJECTS;
        if (b->object < m->objects) {
            unsigned dst = m->destination[state[b->object]][b->event];
            if (dst)
                state[b->object] = dst - 1;
            else
                failed = b->object;
        }
        if (failed == OBJECTS && !b->count) {
            for (unsigned j = 0; j < m->objects; j++) {
                if (m->allowed & (1u << state[j]))
                    continue;
                failed = j;
                fault->bad_exit = true;
                break;
            }
        }
        if (failed == OBJECTS)
            continue;
        if (i + 1 != n)
            return false;
        fault->length = n;
        fault->block = id;
        fault->object = failed;
        fault->state = state[failed];
        return true;
    }
    return false;
}

static bool replay(result *r, const char *proof) {
    if (!proof)
        return reject(r, "unavailable", "Cannot allocate protocol proof");
    size_t n = strlen(proof);
    if (n <= HEADER + 2 * r->m.blocks || n > HV_PUBLIC_CERT_BYTES || strncmp(proof, "HP1.", 4) ||
        proof[HEADER - 1] != '.')
        return reject(r, "invalid_evidence", "Malformed protocol proof");
    if (memcmp(proof + 4, r->digest, CBM_SHA256_HEX_LEN))
        return reject(r, "stale", "Certificate belongs to a different protocol model");
    const char *body = proof + HEADER + 2 * r->m.blocks;
    if (!check_order(&r->m, proof + HEADER) ||
        !((*body == 'p' && check_invariants(&r->m, body + 1)) ||
          (*body == 'w' && check_path(&r->m, body + 1, &r->fault))))
        return reject(r, r->replay ? "invalid_evidence" : "checker_error",
                      "Invalid protocol derivation");
    r->certificate = proof;
    r->reason = r->fault.length
                    ? (r->fault.bad_exit ? "Unaccepted state at exit" : "Illegal transition")
                    : "Inductive state sets cover every edge and exit";
    return true;
}

static bool add_witness(yyjson_mut_doc *doc, yyjson_mut_val *o, const result *r) {
    const violation *v = &r->fault;
    if (!v->length)
        return true;
    yyjson_mut_val *w = yyjson_mut_obj_add_obj(doc, o, "witness");
    if (!w || !yyjson_mut_obj_add_str(doc, w, "object", r->m.object[v->object]) ||
        !yyjson_mut_obj_add_str(doc, w, "state", r->m.state[v->state]) ||
        !yyjson_mut_obj_add_uint(doc, w, "block", v->block) ||
        !yyjson_mut_obj_add_str(doc, w, "kind", v->bad_exit ? "exit" : "transition"))
        return false;
    if (!v->bad_exit &&
        !yyjson_mut_obj_add_str(doc, w, "event", r->m.event[r->m.code[v->block].event]))
        return false;
    yyjson_mut_val *path = yyjson_mut_obj_add_arr(doc, w, "path");
    if (!path)
        return false;
    for (unsigned i = 0; i < v->length; i++)
        if (!yyjson_mut_arr_add_uint(doc, path, v->path[i]))
            return false;
    return true;
}

static char *report(const result *r) {
    yyjson_mut_doc *doc = yyjson_mut_doc_new(NULL);
    if (!doc)
        return NULL;
    yyjson_mut_val *o = yyjson_mut_obj(doc);
    bool fault = r->fault.length > 0;
    const char *verdict = !r->certificate ? "UNKNOWN" : fault ? "DISPROVEN" : "PROVEN";
    const char *evidence = !r->certificate ? "none" : fault ? "witness" : "proof";
    char *out = NULL;
    if (o && yyjson_mut_obj_add_str(doc, o, "subject", "model") &&
        yyjson_mut_obj_add_str(doc, o, "profile", "protocol.v1") &&
        yyjson_mut_obj_add_str(doc, o, "verdict", verdict) &&
        yyjson_mut_obj_add_str(doc, o, "status", r->status ? r->status : "current") &&
        yyjson_mut_obj_add_str(doc, o, "reason", r->reason) &&
        yyjson_mut_obj_add_str(doc, o, "evidence", evidence) &&
        yyjson_mut_obj_add_str(doc, o, "scope",
                               "Declared flow and independent objects only. All branches possible. "
                               "No termination claim.") &&
        (!r->certificate || (yyjson_mut_obj_add_str(doc, o, "binding", r->digest) &&
                             yyjson_mut_obj_add_uint(doc, o, "blocks", r->m.blocks) &&
                             yyjson_mut_obj_add_uint(doc, o, "objects", r->m.objects) &&
                             yyjson_mut_obj_add_bool(doc, o, "replay", r->replay) &&
                             yyjson_mut_obj_add_str(doc, o, "certificate", r->certificate) &&
                             add_witness(doc, o, r)))) {
        yyjson_mut_doc_set_root(doc, o);
        out = yyjson_mut_write_opts(doc, 0, cbm_json_writer_allocator(), NULL, NULL);
    }
    yyjson_mut_doc_free(doc);
    return out;
}

char *hv_protocol_check(const char *model, const char *certificate) {
    result *r = cbm_calloc(CBM_MEM_CLASS_OTHER, sizeof(*r));
    if (!r)
        return NULL;
    size_t n = model ? strlen(model) : 0;
    yyjson_doc *doc = n && n <= HV_SOURCE_BYTES ? yyjson_read(model, n, 0) : NULL;
    char *generated = NULL;
    r->replay = certificate != NULL;
    if (!doc)
        reject(r, n > HV_SOURCE_BYTES ? "budget_exhausted" : "input_error",
               "Expected a JSON model of at most 64 KiB");
    else if (parse_model(r, yyjson_doc_get_root(doc))) {
        cbm_sha256_hex(model, n, r->digest);
        if (!certificate) {
#ifdef CBM_VERIFY_REPLAY_ONLY
            reject(r, "input_error", "replay build requires a certificate");
#else
            generated = derive(r);
#endif
        }
        if (!r->status)
            replay(r, certificate ? certificate : generated);
    }
    char *out = report(r);
    yyjson_doc_free(doc);
    cbm_free(CBM_MEM_CLASS_OTHER, generated);
    cbm_free(CBM_MEM_CLASS_OTHER, r);
    return out;
}
