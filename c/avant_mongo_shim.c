#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif
#include <netdb.h>
#include <strings.h>
#include <bson/bson.h>
#include <mongoc/mongoc.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

static pthread_once_t g_init_once = PTHREAD_ONCE_INIT;
static _Thread_local char g_last_err[512];
static _Thread_local char g_last_reply[16384];
static _Thread_local int32_t g_last_err_code = 0;
static _Thread_local int32_t g_last_err_domain = 0;
static _Thread_local int32_t g_last_err_flags = 0;

typedef struct AvantMongoClient AvantMongoClient;
static void client_retain(AvantMongoClient *ac);
static void client_release(AvantMongoClient *ac);

/* Session ID table so any CRUD method can attach a session via "$sessionId" in opts_json.
 * IDs are generation-tagged ((gen << 8) | slot), refcounted across in-flight ops,
 * and bound to their owning AvantMongoClient. */
#define MAX_SESSIONS 256
typedef struct {
    mongoc_client_session_t *session;
    AvantMongoClient *owner;
    uint64_t gen;
    int refcount;
    int closed;
} SessionSlot;

static pthread_mutex_t g_sess_mu = PTHREAD_MUTEX_INITIALIZER;
static SessionSlot g_sessions[MAX_SESSIONS];
static uint64_t g_next_sess_gen = 1;

static int64_t register_session(mongoc_client_session_t *s, AvantMongoClient *owner) {
    pthread_mutex_lock(&g_sess_mu);
    for (int i = 1; i < MAX_SESSIONS; i++) {
        if (!g_sessions[i].session) {
            uint64_t gen = g_next_sess_gen++;
            if (gen == 0 || gen > ((uint64_t)1 << 54)) {
                gen = 1;
                g_next_sess_gen = 2;
            }
            g_sessions[i].session = s;
            g_sessions[i].owner = owner;
            g_sessions[i].gen = gen;
            g_sessions[i].refcount = 1;
            g_sessions[i].closed = 0;
            pthread_mutex_unlock(&g_sess_mu);
            return (int64_t)((gen << 8) | (uint64_t)i);
        }
    }
    pthread_mutex_unlock(&g_sess_mu);
    return 0;
}

static mongoc_client_session_t *acquire_session(int64_t id, AvantMongoClient *expected_owner, int *out_slot) {
    if (out_slot) *out_slot = 0;
    if (id <= 0) return NULL;
    int idx = (int)((uint64_t)id & 0xFFu);
    uint64_t gen = (uint64_t)id >> 8;
    if (idx <= 0 || idx >= MAX_SESSIONS || gen == 0) return NULL;
    pthread_mutex_lock(&g_sess_mu);
    SessionSlot *slot = &g_sessions[idx];
    if (slot->closed || !slot->session || slot->gen != gen ||
        (expected_owner && slot->owner != expected_owner)) {
        pthread_mutex_unlock(&g_sess_mu);
        return NULL;
    }
    slot->refcount += 1;
    mongoc_client_session_t *s = slot->session;
    pthread_mutex_unlock(&g_sess_mu);
    if (out_slot) *out_slot = idx;
    return s;
}

static void release_session_slot(int idx) {
    if (idx <= 0 || idx >= MAX_SESSIONS) return;
    pthread_mutex_lock(&g_sess_mu);
    SessionSlot *slot = &g_sessions[idx];
    if (slot->refcount > 0) slot->refcount -= 1;
    mongoc_client_session_t *s = NULL;
    AvantMongoClient *owner = NULL;
    if (slot->refcount == 0 && slot->session) {
        s = slot->session;
        owner = slot->owner;
        slot->session = NULL;
        slot->owner = NULL;
        slot->gen = 0;
        slot->closed = 0;
    }
    pthread_mutex_unlock(&g_sess_mu);
    if (s) mongoc_client_session_destroy(s);
    if (owner) client_release(owner);
}

static void unregister_session_id(int64_t id) {
    if (id <= 0) return;
    int idx = (int)((uint64_t)id & 0xFFu);
    uint64_t gen = (uint64_t)id >> 8;
    if (idx <= 0 || idx >= MAX_SESSIONS || gen == 0) return;
    pthread_mutex_lock(&g_sess_mu);
    SessionSlot *slot = &g_sessions[idx];
    if (slot->session && slot->gen == gen && !slot->closed) {
        slot->closed = 1;
        pthread_mutex_unlock(&g_sess_mu);
        release_session_slot(idx);
        return;
    }
    pthread_mutex_unlock(&g_sess_mu);
}

static void silent_log_handler(mongoc_log_level_t log_level, const char *log_domain, const char *message, void *user_data) {
    (void)log_level;
    (void)log_domain;
    (void)message;
    (void)user_data;
}

static void do_init(void) {
    mongoc_init();
    mongoc_log_set_handler(silent_log_handler, NULL);
}

static void ensure_init(void) {
    pthread_once(&g_init_once, do_init);
}

static void set_last_reply_bson(const bson_t *reply) {
    g_last_reply[0] = '\0';
    if (!reply || reply->len < 5) return;
    size_t len = 0;
    char *j = bson_as_canonical_extended_json(reply, &len);
    if (!j) return;
    if (len >= sizeof(g_last_reply)) len = sizeof(g_last_reply) - 1;
    memcpy(g_last_reply, j, len);
    g_last_reply[len] = '\0';
    bson_free(j);
}

static void set_err(const char *src) {
    if (!src || !src[0]) src = "unknown mongo error";
    size_t n = strlen(src);
    if (n >= sizeof(g_last_err)) n = sizeof(g_last_err) - 1;
    memcpy(g_last_err, src, n);
    g_last_err[n] = '\0';
    g_last_err_code = 0;
    g_last_err_domain = 0;
    g_last_err_flags = 0;
    g_last_reply[0] = '\0';
}

static void set_bson_err(const bson_error_t *err, const bson_t *reply) {
    set_err(err ? err->message : "unknown mongo error");
    if (err) {
        g_last_err_code = (int32_t)err->code;
        g_last_err_domain = (int32_t)err->domain;
    }
    if (reply && reply->len >= 5) {
        set_last_reply_bson(reply);
        if (mongoc_error_has_label(reply, "TransientTransactionError")) {
            g_last_err_flags |= 1;
        }
        if (mongoc_error_has_label(reply, "UnknownTransactionCommitResult")) {
            g_last_err_flags |= 2;
        }
        if (g_last_err_code == 0) {
            bson_iter_t it;
            if (bson_iter_init_find(&it, reply, "code") && BSON_ITER_HOLDS_INT(&it)) {
                g_last_err_code = (int32_t)bson_iter_as_int64(&it);
            } else if (bson_iter_init_find(&it, reply, "writeErrors") && BSON_ITER_HOLDS_ARRAY(&it)) {
                bson_iter_t arr, elem;
                if (bson_iter_recurse(&it, &arr) && bson_iter_next(&arr) &&
                    BSON_ITER_HOLDS_DOCUMENT(&arr) && bson_iter_recurse(&arr, &elem) &&
                    bson_iter_find(&elem, "code") && BSON_ITER_HOLDS_INT(&elem)) {
                    g_last_err_code = (int32_t)bson_iter_as_int64(&elem);
                }
            }
        }
    }
}

int32_t avant_mongo_last_err_code(void) {
    return g_last_err_code;
}

int32_t avant_mongo_last_err_domain(void) {
    return g_last_err_domain;
}

int32_t avant_mongo_last_err_flags(void) {
    return g_last_err_flags;
}

const char *avant_mongo_last_err(void) {
    return g_last_err;
}

const char *avant_mongo_last_reply(void) {
    return g_last_reply;
}

void avant_mongo_str_free(void *s) {
    if (s) bson_free(s);
}

static bson_t *parse_json_req(const char *json, int64_t len) {
    if (!json || len < 0) {
        set_err("invalid json");
        return NULL;
    }
    if (len == 2 && json[0] == '{' && json[1] == '}') {
        return bson_new();
    }
    bson_error_t err;
    bson_t *doc = bson_new_from_json((const uint8_t *)json, (ssize_t)len, &err);
    if (!doc) {
        set_err(err.message);
        return NULL;
    }
    return doc;
}

static bson_t *parse_json_opt_for(const char *json, int64_t len, AvantMongoClient *owner, int *out_sess_slot, int *had_err) {
    *had_err = 0;
    if (out_sess_slot) *out_sess_slot = 0;
    if (len < 0 || (!json && len > 0)) {
        set_err("invalid json");
        *had_err = 1;
        return NULL;
    }
    if (!json || len == 0) return NULL;
    bson_t *doc = parse_json_req(json, len);
    if (!doc) {
        *had_err = 1;
        return NULL;
    }
    /* If caller passed "$sessionId": <int>, attach that mongoc_client_session_t cleanly. */
    bson_iter_t it;
    if (bson_iter_init_find(&it, doc, "$sessionId")) {
        if (!out_sess_slot || !BSON_ITER_HOLDS_INT(&it)) {
            bson_destroy(doc);
            set_err("invalid or unsupported $sessionId");
            *had_err = 1;
            return NULL;
        }
        int64_t sid = bson_iter_as_int64(&it);
        int slot = 0;
        mongoc_client_session_t *sess = acquire_session(sid, owner, &slot);
        if (!sess) {
            bson_destroy(doc);
            set_err("invalid, closed, or foreign session");
            *had_err = 1;
            return NULL;
        }
        bson_t *clean = bson_new();
        bson_iter_t ci;
        if (bson_iter_init(&ci, doc)) {
            while (bson_iter_next(&ci)) {
                if (strcmp(bson_iter_key(&ci), "$sessionId") != 0) {
                    bson_append_iter(clean, bson_iter_key(&ci), -1, &ci);
                }
            }
        }
        bson_destroy(doc);
        bson_error_t err;
        if (!mongoc_client_session_append(sess, clean, &err)) {
            release_session_slot(slot);
            bson_destroy(clean);
            set_err(err.message);
            *had_err = 1;
            return NULL;
        }
        *out_sess_slot = slot;
        return clean;
    }
    return doc;
}

static bson_t *parse_json_opt(const char *json, int64_t len, int *had_err) {
    return parse_json_opt_for(json, len, NULL, NULL, had_err);
}

/* ==================== BSON Corpus Helpers ==================== */

static const int8_t g_hex_lut[256] = {
    -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
    -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
    -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
     0, 1, 2, 3, 4, 5, 6, 7, 8, 9,-1,-1,-1,-1,-1,-1,
    -1,10,11,12,13,14,15,-1,-1,-1,-1,-1,-1,-1,-1,-1,
    -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
    -1,10,11,12,13,14,15,-1,-1,-1,-1,-1,-1,-1,-1,-1,
    -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
    -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
    -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
    -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
    -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
    -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
    -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
    -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
    -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
};

static inline int hex_nibble(char c) {
    return g_hex_lut[(uint8_t)c];
}

static uint8_t *decode_hex_buf(const char *hex, int64_t len, uint8_t *stack_buf, size_t stack_cap, size_t *out_len) {
    if (!hex || len < 0 || (len & 1) != 0) {
        set_err("invalid hex string");
        return NULL;
    }
    size_t n = (size_t)(len >> 1);
    uint8_t *buf = (stack_buf && n <= stack_cap) ? stack_buf : (uint8_t *)malloc(n > 0 ? n : 1);
    if (!buf) {
        set_err("out of memory");
        return NULL;
    }
    for (size_t i = 0; i < n; i++) {
        int8_t hi = g_hex_lut[(uint8_t)hex[i * 2]];
        int8_t lo = g_hex_lut[(uint8_t)hex[i * 2 + 1]];
        if ((hi | lo) < 0) {
            if (buf != stack_buf) free(buf);
            set_err("invalid hex character");
            return NULL;
        }
        buf[i] = (uint8_t)((hi << 4) | lo);
    }
    *out_len = n;
    return buf;
}

static uint8_t *decode_hex(const char *hex, int64_t len, size_t *out_len) {
    return decode_hex_buf(hex, len, NULL, 0, out_len);
}

static char *encode_hex_upper(const uint8_t *data, size_t len) {
    static const char digits[] = "0123456789ABCDEF";
    char *out = (char *)bson_malloc(len * 2 + 1);
    for (size_t i = 0; i < len; i++) {
        out[i * 2] = digits[(data[i] >> 4) & 0xF];
        out[i * 2 + 1] = digits[data[i] & 0xF];
    }
    out[len * 2] = '\0';
    return out;
}

static char *bson_hex_to_extjson(const char *hex, int64_t len, int relaxed) {
    uint8_t stack_buf[4096];
    size_t blen = 0;
    uint8_t *bytes = decode_hex_buf(hex, len, stack_buf, sizeof(stack_buf), &blen);
    if (!bytes) return NULL;
    bson_t b;
    if (!bson_init_static(&b, bytes, blen)) {
        if (bytes != stack_buf) free(bytes);
        set_err("invalid bson document length or trailing bytes");
        return NULL;
    }
    size_t err_off = 0;
    if (!bson_validate(&b, BSON_VALIDATE_UTF8 | BSON_VALIDATE_UTF8_ALLOW_NULL, &err_off)) {
        if (bytes != stack_buf) free(bytes);
        set_err("invalid bson document");
        return NULL;
    }
    char *out = relaxed
        ? bson_as_relaxed_extended_json(&b, NULL)
        : bson_as_canonical_extended_json(&b, NULL);
    if (bytes != stack_buf) free(bytes);
    if (!out) {
        set_err("failed to format extended json");
        return NULL;
    }
    return out;
}

char *avant_bson_hex_to_canonical(const char *hex, int64_t len) {
    return bson_hex_to_extjson(hex, len, 0);
}

char *avant_bson_hex_to_relaxed(const char *hex, int64_t len) {
    return bson_hex_to_extjson(hex, len, 1);
}

static int has_legacy_numeric_date(const char *json, int64_t len) {
    if (!json || len <= 0) return 0;
    const char *p = json;
    const char *end = json + len;
    while (p < end) {
        if (*p != '"') {
            p++;
            continue;
        }
        const char *content = p + 1;
        p++;
        while (p < end && *p != '"') {
            if (*p == '\\') {
                p += 2;
                if (p > end) p = end;
            } else {
                p++;
            }
        }
        size_t slen = (size_t)(p - content);
        if (p < end && *p == '"') p++;
        if (slen == 5 && memcmp(content, "$date", 5) == 0) {
            const char *r = p;
            while (r < end && (*r == ' ' || *r == '\t' || *r == '\r' || *r == '\n')) r++;
            if (r < end && *r == ':') {
                r++;
                while (r < end && (*r == ' ' || *r == '\t' || *r == '\r' || *r == '\n')) r++;
                if (r < end && ((*r >= '0' && *r <= '9') || *r == '-')) return 1;
            }
        }
    }
    return 0;
}

static void set_redacted_uri_err(const char *msg) {
    /* Per MongoDB Connection String credential-disclosure spec, never echo raw
     * URI fragments, host specifiers, or credentials back in parse errors. */
    if (!msg || !msg[0]) {
        set_err("invalid MongoDB URI");
        return;
    }
    if (strstr(msg, "Invalid host") || strstr(msg, "Invalid port") ||
        strstr(msg, "Invalid database") || strstr(msg, "Invalid username") ||
        strstr(msg, "Invalid password") || strstr(msg, "Password") ||
        strstr(msg, "Invalid SRV") || strstr(msg, "Invalid URI") ||
        strstr(msg, "for '") || strstr(msg, "://") || strchr(msg, '@') ||
        strchr(msg, '"') || strchr(msg, '\'')) {
        set_err("invalid MongoDB URI");
        return;
    }
    set_err(msg);
}

/* Decode an RFC 8259 JSON string literal at p (pointing at opening '"') into a
 * heap buffer preserving embedded NUL bytes (\u0000). Rejects unescaped control
 * characters (< 0x20), non-RFC-8259 escape sequences, truncated escapes, and
 * lone/mismatched UTF-16 surrogates. Decodes valid UTF-16 surrogate pairs into
 * 4-byte UTF-8. Returns NULL on error. */
static char *decode_json_str_with_nul(const char *p, const char *end, size_t *out_len) {
    if (p >= end || *p != '"') return NULL;
    p++;
    size_t avail = (size_t)(end - p);
    if (avail == SIZE_MAX) return NULL;
    size_t cap = avail + 1;
    char *buf = (char *)malloc(cap);
    if (!buf) return NULL;
    size_t len = 0;
    while (p < end && *p != '"') {
        unsigned char uc = (unsigned char)*p;
        if (uc < 0x20u) {
            free(buf);
            return NULL;
        }
        if (*p == '\\') {
            p++;
            if (p >= end) { free(buf); return NULL; }
            char esc = *p++;
            if (esc == 'u') {
                if ((size_t)(end - p) < 4) { free(buf); return NULL; }
                unsigned int cp = 0;
                for (int i = 0; i < 4; i++) {
                    int h = hex_nibble(p[i]);
                    if (h < 0) { free(buf); return NULL; }
                    cp = (cp << 4) | (unsigned int)h;
                }
                p += 4;
                if (cp >= 0xD800u && cp <= 0xDBFFu) {
                    /* High surrogate must be immediately followed by \uXXXX low surrogate */
                    if ((size_t)(end - p) < 6 || p[0] != '\\' || p[1] != 'u') {
                        free(buf);
                        return NULL;
                    }
                    unsigned int lo = 0;
                    for (int i = 0; i < 4; i++) {
                        int h = hex_nibble(p[2 + i]);
                        if (h < 0) { free(buf); return NULL; }
                        lo = (lo << 4) | (unsigned int)h;
                    }
                    if (lo < 0xDC00u || lo > 0xDFFFu) {
                        free(buf);
                        return NULL;
                    }
                    p += 6;
                    cp = 0x10000u + ((cp - 0xD800u) << 10) + (lo - 0xDC00u);
                } else if (cp >= 0xDC00u && cp <= 0xDFFFu) {
                    /* Lone low surrogate */
                    free(buf);
                    return NULL;
                }
                if (cp < 0x80u) {
                    if (cap - 1 - len < 1) { free(buf); return NULL; }
                    buf[len++] = (char)cp;
                } else if (cp < 0x800u) {
                    if (cap - 1 - len < 2) { free(buf); return NULL; }
                    buf[len++] = (char)(0xC0u | (cp >> 6));
                    buf[len++] = (char)(0x80u | (cp & 0x3Fu));
                } else if (cp < 0x10000u) {
                    if (cap - 1 - len < 3) { free(buf); return NULL; }
                    buf[len++] = (char)(0xE0u | (cp >> 12));
                    buf[len++] = (char)(0x80u | ((cp >> 6) & 0x3Fu));
                    buf[len++] = (char)(0x80u | (cp & 0x3Fu));
                } else {
                    if (cap - 1 - len < 4) { free(buf); return NULL; }
                    buf[len++] = (char)(0xF0u | (cp >> 18));
                    buf[len++] = (char)(0x80u | ((cp >> 12) & 0x3Fu));
                    buf[len++] = (char)(0x80u | ((cp >> 6) & 0x3Fu));
                    buf[len++] = (char)(0x80u | (cp & 0x3Fu));
                }
            } else {
                char out_c;
                switch (esc) {
                    case '"':  out_c = '"';  break;
                    case '\\': out_c = '\\'; break;
                    case '/':  out_c = '/';  break;
                    case 'b':  out_c = '\b'; break;
                    case 'f':  out_c = '\f'; break;
                    case 'n':  out_c = '\n'; break;
                    case 'r':  out_c = '\r'; break;
                    case 't':  out_c = '\t'; break;
                    default:
                        free(buf);
                        return NULL;
                }
                if (cap - 1 - len < 1) { free(buf); return NULL; }
                buf[len++] = out_c;
            }
        } else {
            if (cap - 1 - len < 1) { free(buf); return NULL; }
            buf[len++] = *p++;
        }
    }
    if (p >= end || *p != '"') { free(buf); return NULL; }
    buf[len] = '\0';
    *out_len = len;
    return buf;
}

static const char *skip_ws_json(const char *p, const char *end) {
    while (p < end && (*p == ' ' || *p == '\t' || *p == '\r' || *p == '\n')) p++;
    return p;
}

static const char *skip_json_string_end(const char *p, const char *end) {
    if (p >= end || *p != '"') return NULL;
    p++;
    while (p < end) {
        if (*p == '\\') {
            if (p + 1 >= end) return NULL;
            p += 2;
            continue;
        }
        if (*p == '"') return p + 1;
        p++;
    }
    return NULL;
}

/* If extJSON is a single-field {"$code": "..."} (optionally with "$scope": {}) containing
 * \u0000 inside the $code value, build the exact BSON binary directly because libbson's
 * bson_append_code uses strlen(). Sets *err_out = 1 on definitive JSON string syntax errors. */
static char *try_encode_code_with_nul(const char *json, int64_t len, int *err_out) {
    if (err_out) *err_out = 0;
    if (!json || len <= 0) return NULL;
    const char *end = json + len;
    const char *p = skip_ws_json(json, end);
    if (p >= end || *p != '{') return NULL;
    p = skip_ws_json(p + 1, end);
    if (p >= end || *p != '"') return NULL;
    const char *kstart = p;
    const char *kafter = skip_json_string_end(kstart, end);
    if (!kafter) return NULL;
    p = skip_ws_json(kafter, end);
    if (p >= end || *p != ':') return NULL;
    p = skip_ws_json(p + 1, end);
    if (p >= end || *p != '{') return NULL;
    p = skip_ws_json(p + 1, end);
    if (p + 7 > end || memcmp(p, "\"$code\"", 7) != 0) return NULL;
    p = skip_ws_json(p + 7, end);
    if (p >= end || *p != ':') return NULL;
    p = skip_ws_json(p + 1, end);
    if (p >= end || *p != '"') return NULL;
    const char *vstart = p;
    const char *vafter = skip_json_string_end(vstart, end);
    if (!vafter) return NULL;
    p = skip_ws_json(vafter, end);
    int has_scope = 0;
    if (p < end && *p == ',') {
        p = skip_ws_json(p + 1, end);
        if (p + 8 > end || memcmp(p, "\"$scope\"", 8) != 0) return NULL;
        p = skip_ws_json(p + 8, end);
        if (p >= end || *p != ':') return NULL;
        p = skip_ws_json(p + 1, end);
        if (p >= end || *p != '{') return NULL;
        p = skip_ws_json(p + 1, end);
        if (p >= end || *p != '}') return NULL;
        p = skip_ws_json(p + 1, end);
        has_scope = 1;
    }
    if (p >= end || *p != '}') return NULL;
    p = skip_ws_json(p + 1, end);
    if (p >= end || *p != '}') return NULL;
    p = skip_ws_json(p + 1, end);
    if (p != end) return NULL;

    size_t klen = 0;
    char *key = decode_json_str_with_nul(kstart, end, &klen);
    if (!key) {
        set_err("invalid JSON string escape in $code document key");
        if (err_out) *err_out = 1;
        return NULL;
    }
    if (memchr(key, '\0', klen)) {
        free(key);
        return NULL;
    }
    if (!bson_utf8_validate(key, klen, false)) {
        free(key);
        set_err("invalid UTF-8 in JSON key");
        if (err_out) *err_out = 1;
        return NULL;
    }
    size_t clen = 0;
    char *code = decode_json_str_with_nul(vstart, end, &clen);
    if (!code) {
        free(key);
        set_err("invalid JSON string escape in $code value");
        if (err_out) *err_out = 1;
        return NULL;
    }
    if (!memchr(code, '\0', clen)) {
        free(key);
        free(code);
        return NULL;
    }
    if (!bson_utf8_validate(code, clen, true)) {
        free(key);
        free(code);
        set_err("invalid UTF-8 in $code string");
        if (err_out) *err_out = 1;
        return NULL;
    }
    /* Build raw BSON document with dynamic allocation (no fixed stack buffer overflow) */
    size_t extra = has_scope ? (4u + 1u + 1u + 4u + 4u + 1u + 5u + 1u) : (4u + 1u + 1u + 4u + 1u + 1u);
    if (klen > (size_t)UINT32_MAX - extra || clen > (size_t)UINT32_MAX - extra - klen) {
        free(key);
        free(code);
        return NULL;
    }
    size_t need = extra + klen + clen;
    uint8_t *out = (uint8_t *)malloc(need);
    if (!out) {
        free(key);
        free(code);
        return NULL;
    }
    size_t pos = 4;
    if (!has_scope) {
        out[pos++] = 0x0D;
        memcpy(out + pos, key, klen); pos += klen; out[pos++] = 0;
        uint32_t slen = (uint32_t)(clen + 1);
        memcpy(out + pos, &slen, 4); pos += 4;
        memcpy(out + pos, code, clen); pos += clen; out[pos++] = 0;
    } else {
        out[pos++] = 0x0F;
        memcpy(out + pos, key, klen); pos += klen; out[pos++] = 0;
        uint32_t cws_len = (uint32_t)(4 + 4 + clen + 1 + 5);
        memcpy(out + pos, &cws_len, 4); pos += 4;
        uint32_t slen = (uint32_t)(clen + 1);
        memcpy(out + pos, &slen, 4); pos += 4;
        memcpy(out + pos, code, clen); pos += clen; out[pos++] = 0;
        /* Empty scope document {} = 05 00 00 00 00 */
        uint32_t empty_doc = 5;
        memcpy(out + pos, &empty_doc, 4); pos += 4;
        out[pos++] = 0;
    }
    out[pos++] = 0;
    uint32_t total = (uint32_t)pos;
    memcpy(out, &total, 4);
    free(key);
    free(code);
    char *hex = encode_hex_upper(out, pos);
    free(out);
    return hex;
}

char *avant_bson_extjson_to_hex(const char *json, int64_t len) {
    if (has_legacy_numeric_date(json, len)) {
        set_err("invalid $date value: must be string or $numberLong object");
        return NULL;
    }
    int nul_code_err = 0;
    char *nul_code = try_encode_code_with_nul(json, len, &nul_code_err);
    if (nul_code) return nul_code;
    if (nul_code_err) return NULL;
    bson_t *doc = parse_json_req(json, len);
    if (!doc) return NULL;
    char *hex = encode_hex_upper(bson_get_data(doc), doc->len);
    bson_destroy(doc);
    return hex;
}

/* ==================== URI Parser (Connection String & URI Options) ==================== */

static int validate_proxy_options(const char *uri_str) {
    /* Enforce MongoDB SOCKS5 proxy URI option rules (uri-options/proxy-options.json). */
    if (!uri_str) {
        set_err("invalid MongoDB URI");
        return 0;
    }
    const char *q = strchr(uri_str, '?');
    if (!q) return 1;
    q++;
    int n_host = 0, n_port = 0, n_user = 0, n_pass = 0;
    int is_srv = (strncmp(uri_str, "mongodb+srv://", 14) == 0);
    const char *p = q;
    while (*p) {
        const char *amp = strchr(p, '&');
        size_t seg_len = amp ? (size_t)(amp - p) : strlen(p);
        const char *eq = memchr(p, '=', seg_len);
        if (eq) {
            size_t klen = (size_t)(eq - p);
            const char *val = eq + 1;
            size_t vlen = seg_len - klen - 1;
            if (!is_srv && klen == 21 && strncasecmp(p, "srvAllowedHostsSuffix", 21) == 0) {
                set_err("srvAllowedHostsSuffix is only valid with mongodb+srv");
                return 0;
            }
            if (klen == 9 && strncasecmp(p, "proxyHost", 9) == 0) {
                n_host++;
                if (vlen == 0) { set_err("invalid proxyHost"); return 0; }
            } else if (klen == 9 && strncasecmp(p, "proxyPort", 9) == 0) {
                n_port++;
                if (vlen == 0) { set_err("invalid proxyPort"); return 0; }
                long pv = 0;
                for (size_t i = 0; i < vlen; i++) {
                    if (val[i] < '0' || val[i] > '9') { set_err("invalid proxyPort"); return 0; }
                    pv = pv * 10 + (val[i] - '0');
                    if (pv > 65535) { set_err("invalid proxyPort"); return 0; }
                }
                if (pv <= 0 || pv > 65535) { set_err("invalid proxyPort"); return 0; }
            } else if (klen == 13 && strncasecmp(p, "proxyUsername", 13) == 0) {
                n_user++;
                if (vlen == 0 || vlen > 255) { set_err("invalid proxyUsername"); return 0; }
            } else if (klen == 13 && strncasecmp(p, "proxyPassword", 13) == 0) {
                n_pass++;
                if (vlen == 0 || vlen > 255) { set_err("invalid proxyPassword"); return 0; }
            }
        }
        if (!amp) break;
        p = amp + 1;
    }
    if (n_host > 1 || n_port > 1 || n_user > 1 || n_pass > 1) {
        set_err("duplicate proxy option");
        return 0;
    }
    if ((n_port > 0 || n_user > 0 || n_pass > 0) && n_host == 0) {
        set_err("proxy option requires proxyHost");
        return 0;
    }
    if ((n_user > 0) != (n_pass > 0)) {
        set_err("proxyUsername and proxyPassword must both be set");
        return 0;
    }
    return 1;
}

char *avant_mongo_parse_uri(const char *uri_str) {
    ensure_init();
    if (!validate_proxy_options(uri_str)) return NULL;
    bson_error_t err;
    mongoc_uri_t *uri = mongoc_uri_new_with_error(uri_str, &err);
    if (!uri) {
        set_redacted_uri_err(err.message);
        return NULL;
    }
    bson_t out;
    bson_init(&out);

    /* hosts array */
    bson_t hosts_arr;
    BSON_APPEND_ARRAY_BEGIN(&out, "hosts", &hosts_arr);
    const mongoc_host_list_t *h = mongoc_uri_get_hosts(uri);
    int idx = 0;
    while (h) {
        char kbuf[16];
        const char *key = NULL;
        bson_uint32_to_string((uint32_t)idx++, &key, kbuf, sizeof(kbuf));
        bson_t hdoc;
        BSON_APPEND_DOCUMENT_BEGIN(&hosts_arr, key, &hdoc);
        BSON_APPEND_UTF8(&hdoc, "host", h->host);
        BSON_APPEND_INT32(&hdoc, "port", (int32_t)h->port);
        BSON_APPEND_INT32(&hdoc, "family", (int32_t)h->family);
        bson_append_document_end(&hosts_arr, &hdoc);
        h = h->next;
    }
    bson_append_array_end(&out, &hosts_arr);

    const char *user = mongoc_uri_get_username(uri);
    if (user) BSON_APPEND_UTF8(&out, "username", user);
    else BSON_APPEND_NULL(&out, "username");

    const char *pass = mongoc_uri_get_password(uri);
    if (pass) BSON_APPEND_UTF8(&out, "password", pass);
    else BSON_APPEND_NULL(&out, "password");

    const char *db = mongoc_uri_get_database(uri);
    if (db) BSON_APPEND_UTF8(&out, "database", db);
    else BSON_APPEND_NULL(&out, "database");

    const char *auth_src = mongoc_uri_get_auth_source(uri);
    if (auth_src) BSON_APPEND_UTF8(&out, "authSource", auth_src);
    else BSON_APPEND_NULL(&out, "authSource");

    const char *auth_mech = mongoc_uri_get_auth_mechanism(uri);
    if (auth_mech) BSON_APPEND_UTF8(&out, "authMechanism", auth_mech);
    else BSON_APPEND_NULL(&out, "authMechanism");

    const bson_t *opts = mongoc_uri_get_options(uri);
    if (opts) BSON_APPEND_DOCUMENT(&out, "options", opts);

    const bson_t *creds = mongoc_uri_get_credentials(uri);
    if (creds) BSON_APPEND_DOCUMENT(&out, "credentials", creds);

    const bson_t *compressors = mongoc_uri_get_compressors(uri);
    if (compressors) BSON_APPEND_DOCUMENT(&out, "compressors", compressors);

    const mongoc_read_prefs_t *rp = mongoc_uri_get_read_prefs_t(uri);
    if (rp) {
        const char *mode = "primary";
        switch (mongoc_read_prefs_get_mode(rp)) {
            case MONGOC_READ_PRIMARY: mode = "primary"; break;
            case MONGOC_READ_SECONDARY: mode = "secondary"; break;
            case MONGOC_READ_PRIMARY_PREFERRED: mode = "primaryPreferred"; break;
            case MONGOC_READ_SECONDARY_PREFERRED: mode = "secondaryPreferred"; break;
            case MONGOC_READ_NEAREST: mode = "nearest"; break;
            default: break;
        }
        BSON_APPEND_UTF8(&out, "readPreference", mode);
        const bson_t *tags = mongoc_read_prefs_get_tags(rp);
        if (tags) BSON_APPEND_ARRAY(&out, "readPreferenceTags", tags);
        BSON_APPEND_INT64(&out, "maxStalenessSeconds", mongoc_read_prefs_get_max_staleness_seconds(rp));
    }

    const mongoc_write_concern_t *wc = mongoc_uri_get_write_concern(uri);
    if (wc) {
        bson_t wdoc;
        BSON_APPEND_DOCUMENT_BEGIN(&out, "writeConcern", &wdoc);
        int32_t w = mongoc_write_concern_get_w(wc);
        const char *wtag = mongoc_write_concern_get_wtag(wc);
        if (wtag) BSON_APPEND_UTF8(&wdoc, "w", wtag);
        else if (w == MONGOC_WRITE_CONCERN_W_MAJORITY) BSON_APPEND_UTF8(&wdoc, "w", "majority");
        else if (w >= 0) BSON_APPEND_INT32(&wdoc, "w", w);
        if (mongoc_write_concern_journal_is_set(wc)) {
            BSON_APPEND_BOOL(&wdoc, "journal", mongoc_write_concern_get_journal(wc));
        }
        int64_t wt = mongoc_write_concern_get_wtimeout_int64(wc);
        if (wt > 0) BSON_APPEND_INT64(&wdoc, "wtimeoutMS", wt);
        bson_append_document_end(&out, &wdoc);
    }

    const mongoc_read_concern_t *rc = mongoc_uri_get_read_concern(uri);
    if (rc && mongoc_read_concern_get_level(rc)) {
        BSON_APPEND_UTF8(&out, "readConcernLevel", mongoc_read_concern_get_level(rc));
    }

    char *res = bson_as_relaxed_extended_json(&out, NULL);
    bson_destroy(&out);
    mongoc_uri_destroy(uri);
    return res;
}

/* ==================== APM Command Event Capture ==================== */

typedef struct AvantMongoPool AvantMongoPool;
static void pool_push_and_release(AvantMongoPool *ap, mongoc_client_t *c);

struct AvantMongoClient {
    mongoc_client_t *client;
    AvantMongoPool *owner_pool;
    pthread_mutex_t mu;
    int refcount;
    char *events_buf;
    size_t events_len;
    size_t events_cap;
    int event_count;
};

typedef struct {
    mongoc_collection_t *coll;
    AvantMongoClient *owner;
} AvantMongoCollection;

typedef struct {
    mongoc_change_stream_t *cs;
    AvantMongoClient *owner;
    int sess_slot;
} AvantMongoChangeStream;

typedef struct {
    mongoc_gridfs_bucket_t *bucket;
    AvantMongoClient *owner;
} AvantMongoGridFS;

typedef struct {
    mongoc_client_encryption_t *ce;
    AvantMongoClient *owner;
} AvantMongoCE;

static void client_retain(AvantMongoClient *ac) {
    if (!ac) return;
    pthread_mutex_lock(&ac->mu);
    ac->refcount += 1;
    pthread_mutex_unlock(&ac->mu);
}

static void client_release(AvantMongoClient *ac) {
    if (!ac) return;
    pthread_mutex_lock(&ac->mu);
    ac->refcount -= 1;
    int destroy = (ac->refcount == 0);
    pthread_mutex_unlock(&ac->mu);
    if (destroy) {
        if (ac->owner_pool) {
            pool_push_and_release(ac->owner_pool, ac->client);
        } else {
            mongoc_client_destroy(ac->client);
        }
        free(ac->events_buf);
        pthread_mutex_destroy(&ac->mu);
        free(ac);
    }
}

static int is_sensitive_apm_command(const char *cname, const bson_t *cmd) {
    if (!cname) return 0;
    if (strcasecmp(cname, "authenticate") == 0 ||
        strcasecmp(cname, "saslStart") == 0 ||
        strcasecmp(cname, "saslContinue") == 0 ||
        strcasecmp(cname, "getnonce") == 0 ||
        strcasecmp(cname, "createUser") == 0 ||
        strcasecmp(cname, "updateUser") == 0 ||
        strcasecmp(cname, "copydbgetnonce") == 0 ||
        strcasecmp(cname, "copydbsaslstart") == 0 ||
        strcasecmp(cname, "copydb") == 0) {
        return 1;
    }
    if (cmd && (strcasecmp(cname, "hello") == 0 || strcasecmp(cname, "isMaster") == 0)) {
        bson_iter_t it;
        if (bson_iter_init_find(&it, cmd, "speculativeAuthenticate")) {
            return 1;
        }
    }
    return 0;
}

#define AVANT_MONGO_APM_MAX_BYTES (16u * 1024u * 1024u)

static void on_cmd_started(const mongoc_apm_command_started_t *ev) {
    AvantMongoClient *ac = (AvantMongoClient *)mongoc_apm_command_started_get_context(ev);
    if (!ac) return;
    const char *cname = mongoc_apm_command_started_get_command_name(ev);
    const char *dbname = mongoc_apm_command_started_get_database_name(ev);
    if (!cname) cname = "";
    if (!dbname) dbname = "";
    bson_t doc;
    bson_init(&doc);
    BSON_APPEND_UTF8(&doc, "commandName", cname);
    BSON_APPEND_UTF8(&doc, "databaseName", dbname);
    const bson_t *cmd = mongoc_apm_command_started_get_command(ev);
    if (cmd) {
        if (is_sensitive_apm_command(cname, cmd)) {
            bson_t empty_cmd;
            bson_init(&empty_cmd);
            BSON_APPEND_DOCUMENT(&doc, "command", &empty_cmd);
            bson_destroy(&empty_cmd);
        } else {
            BSON_APPEND_DOCUMENT(&doc, "command", cmd);
        }
    }
    size_t jlen = 0;
    char *j = bson_as_canonical_extended_json(&doc, &jlen);
    bson_destroy(&doc);
    if (!j) return;

    pthread_mutex_lock(&ac->mu);
    if (jlen > SIZE_MAX - ac->events_len - 4 || ac->events_len + jlen + 4 > AVANT_MONGO_APM_MAX_BYTES) {
        pthread_mutex_unlock(&ac->mu);
        bson_free(j);
        return;
    }
    size_t need = ac->events_len + jlen + 4;
    if (need > ac->events_cap) {
        size_t ncap = ac->events_cap ? ac->events_cap * 2 : 1024;
        while (ncap < need) {
            ncap = (ncap > SIZE_MAX / 2) ? need : (ncap * 2);
        }
        char *nbuf = (char *)realloc(ac->events_buf, ncap);
        if (!nbuf) {
            pthread_mutex_unlock(&ac->mu);
            bson_free(j);
            return;
        }
        ac->events_buf = nbuf;
        ac->events_cap = ncap;
    }
    if (ac->event_count > 0) ac->events_buf[ac->events_len++] = ',';
    memcpy(ac->events_buf + ac->events_len, j, jlen);
    ac->events_len += jlen;
    ac->events_buf[ac->events_len] = '\0';
    ac->event_count++;
    pthread_mutex_unlock(&ac->mu);
    bson_free(j);
}

void *avant_mongo_connect(const char *uri_str, int32_t with_apm) {
    ensure_init();
    if (!validate_proxy_options(uri_str)) {
        return NULL;
    }
    bson_error_t err;
    mongoc_uri_t *uri = mongoc_uri_new_with_error(uri_str, &err);
    if (!uri) {
        set_redacted_uri_err(err.message);
        return NULL;
    }
    mongoc_client_t *client = mongoc_client_new_from_uri(uri);
    mongoc_uri_destroy(uri);
    if (!client) {
        set_err("failed to create mongodb client");
        return NULL;
    }
    AvantMongoClient *ac = (AvantMongoClient *)calloc(1, sizeof(AvantMongoClient));
    if (!ac) {
        mongoc_client_destroy(client);
        set_err("out of memory");
        return NULL;
    }
    ac->client = client;
    ac->refcount = 1;
    pthread_mutex_init(&ac->mu, NULL);
    if (with_apm) {
        mongoc_apm_callbacks_t *cbs = mongoc_apm_callbacks_new();
        mongoc_apm_set_command_started_cb(cbs, on_cmd_started);
        mongoc_client_set_apm_callbacks(client, cbs, ac);
        mongoc_apm_callbacks_destroy(cbs);
    }
    g_last_err[0] = '\0';
    return ac;
}

char *avant_mongo_take_events(void *handle) {
    if (!handle) {
        char *empty = (char *)bson_malloc(3);
        empty[0] = '[';
        empty[1] = ']';
        empty[2] = '\0';
        return empty;
    }
    AvantMongoClient *ac = (AvantMongoClient *)handle;
    pthread_mutex_lock(&ac->mu);
    size_t len = ac->events_len;
    char *out = (char *)bson_malloc(len + 3);
    out[0] = '[';
    if (len > 0) memcpy(out + 1, ac->events_buf, len);
    out[len + 1] = ']';
    out[len + 2] = '\0';
    ac->events_len = 0;
    ac->event_count = 0;
    pthread_mutex_unlock(&ac->mu);
    return out;
}

void avant_mongo_client_destroy(void *handle) {
    if (!handle) return;
    client_release((AvantMongoClient *)handle);
}

/* ==================== Thread-Safe Client Pool ==================== */

struct AvantMongoPool {
    mongoc_client_pool_t *pool;
    pthread_mutex_t cfg_mu;
    _Atomic int popped;
    _Atomic int refcount;
    _Atomic int closed;
};

typedef struct {
    int64_t id;
    AvantMongoPool *pool;
} PoolSlot;

static pthread_rwlock_t g_pools_rw = PTHREAD_RWLOCK_INITIALIZER;
static PoolSlot *g_pools = NULL;
static size_t g_pools_cap = 0;
static int64_t g_next_pool_id = 1;

static void pool_release(AvantMongoPool *ap) {
    if (!ap) return;
    if (atomic_fetch_sub_explicit(&ap->refcount, 1, memory_order_acq_rel) == 1) {
        mongoc_client_pool_t *p = ap->pool;
        ap->pool = NULL;
        if (p) mongoc_client_pool_destroy(p);
        pthread_mutex_destroy(&ap->cfg_mu);
        free(ap);
    }
}

static void pool_push_and_release(AvantMongoPool *ap, mongoc_client_t *c) {
    if (!ap) return;
    if (c && ap->pool) {
        mongoc_client_pool_push(ap->pool, c);
    }
    pool_release(ap);
}

static int64_t pool_table_insert(AvantMongoPool *ap) {
    pthread_rwlock_wrlock(&g_pools_rw);
    size_t slot = g_pools_cap;
    for (size_t i = 0; i < g_pools_cap; i++) {
        if (g_pools[i].id == 0) {
            slot = i;
            break;
        }
    }
    if (slot == g_pools_cap) {
        size_t new_cap = g_pools_cap ? g_pools_cap * 2 : 16;
        PoolSlot *grown = (PoolSlot *)realloc(g_pools, new_cap * sizeof(PoolSlot));
        if (!grown) {
            pthread_rwlock_unlock(&g_pools_rw);
            return 0;
        }
        memset(grown + g_pools_cap, 0, (new_cap - g_pools_cap) * sizeof(PoolSlot));
        g_pools = grown;
        slot = g_pools_cap;
        g_pools_cap = new_cap;
    }
    int64_t id = 0;
    for (;;) {
        id = g_next_pool_id;
        g_next_pool_id = (g_next_pool_id == INT64_MAX) ? 1 : (g_next_pool_id + 1);
        int in_use = 0;
        for (size_t i = 0; i < g_pools_cap; i++) {
            if (g_pools[i].id == id) {
                in_use = 1;
                break;
            }
        }
        if (!in_use) break;
    }
    g_pools[slot].id = id;
    g_pools[slot].pool = ap;
    pthread_rwlock_unlock(&g_pools_rw);
    return id;
}

static AvantMongoPool *pool_acquire_by_id(int64_t id) {
    if (id <= 0) return NULL;
    pthread_rwlock_rdlock(&g_pools_rw);
    AvantMongoPool *ap = NULL;
    for (size_t i = 0; i < g_pools_cap; i++) {
        if (g_pools[i].id == id) {
            ap = g_pools[i].pool;
            break;
        }
    }
    if (!ap || atomic_load_explicit(&ap->closed, memory_order_acquire) || !ap->pool) {
        pthread_rwlock_unlock(&g_pools_rw);
        return NULL;
    }
    atomic_fetch_add_explicit(&ap->refcount, 1, memory_order_relaxed);
    pthread_rwlock_unlock(&g_pools_rw);
    return ap;
}

static AvantMongoPool *pool_table_remove(int64_t id) {
    if (id <= 0) return NULL;
    pthread_rwlock_wrlock(&g_pools_rw);
    AvantMongoPool *ap = NULL;
    for (size_t i = 0; i < g_pools_cap; i++) {
        if (g_pools[i].id == id) {
            ap = g_pools[i].pool;
            g_pools[i].id = 0;
            g_pools[i].pool = NULL;
            break;
        }
    }
    pthread_rwlock_unlock(&g_pools_rw);
    return ap;
}

int64_t avant_mongo_pool_new(const char *uri_str) {
    ensure_init();
    if (!validate_proxy_options(uri_str)) {
        return 0;
    }
    bson_error_t err = {0};
    mongoc_uri_t *uri = mongoc_uri_new_with_error(uri_str, &err);
    if (!uri) {
        set_redacted_uri_err(err.message);
        return 0;
    }
    err.message[0] = '\0';
    mongoc_client_pool_t *pool = mongoc_client_pool_new_with_error(uri, &err);
    mongoc_uri_destroy(uri);
    if (!pool) {
        set_redacted_uri_err(err.message[0] ? err.message : "failed to create mongodb client pool");
        return 0;
    }
    AvantMongoPool *ap = (AvantMongoPool *)calloc(1, sizeof(AvantMongoPool));
    if (!ap) {
        mongoc_client_pool_destroy(pool);
        set_err("out of memory");
        return 0;
    }
    ap->pool = pool;
    pthread_mutex_init(&ap->cfg_mu, NULL);
    atomic_init(&ap->popped, 0);
    atomic_init(&ap->refcount, 1);
    atomic_init(&ap->closed, 0);
    int64_t id = pool_table_insert(ap);
    if (id <= 0) {
        mongoc_client_pool_destroy(pool);
        pthread_mutex_destroy(&ap->cfg_mu);
        free(ap);
        set_err("out of memory");
        return 0;
    }
    g_last_err[0] = '\0';
    return id;
}

int32_t avant_mongo_pool_is_closed(int64_t pool_id) {
    if (pool_id <= 0) return 1;
    pthread_rwlock_rdlock(&g_pools_rw);
    int closed = 1;
    for (size_t i = 0; i < g_pools_cap; i++) {
        if (g_pools[i].id == pool_id) {
            AvantMongoPool *ap = g_pools[i].pool;
            if (ap && !atomic_load_explicit(&ap->closed, memory_order_acquire) && ap->pool) {
                closed = 0;
            }
            break;
        }
    }
    pthread_rwlock_unlock(&g_pools_rw);
    return closed;
}

void avant_mongo_pool_close(int64_t pool_id) {
    AvantMongoPool *ap = pool_table_remove(pool_id);
    if (!ap) return;
    atomic_store_explicit(&ap->closed, 1, memory_order_release);
    pool_release(ap);
}

int32_t avant_mongo_pool_set_server_api(int64_t pool_id, const char *version_str, int32_t strict, int32_t deprecation_errors) {
    AvantMongoPool *ap = pool_acquire_by_id(pool_id);
    if (!ap) {
        set_err("pool closed");
        return -1;
    }
    mongoc_server_api_version_t ver;
    if (!version_str || !mongoc_server_api_version_from_string(version_str, &ver)) {
        pool_release(ap);
        set_err("invalid server API version");
        return -1;
    }
    mongoc_server_api_t *api = mongoc_server_api_new(ver);
    if (strict >= 0) mongoc_server_api_strict(api, strict != 0);
    if (deprecation_errors >= 0) mongoc_server_api_deprecation_errors(api, deprecation_errors != 0);
    bson_error_t err = {0};
    pthread_mutex_lock(&ap->cfg_mu);
    bool ok = false;
    if (atomic_load_explicit(&ap->popped, memory_order_acquire)) {
        set_err("cannot set server API after first pop");
    } else {
        ok = mongoc_client_pool_set_server_api(ap->pool, api, &err);
        if (!ok) set_bson_err(&err, NULL);
    }
    pthread_mutex_unlock(&ap->cfg_mu);
    mongoc_server_api_destroy(api);
    pool_release(ap);
    return ok ? 0 : -1;
}

void *avant_mongo_pool_pop(int64_t pool_id) {
    AvantMongoPool *ap = pool_acquire_by_id(pool_id);
    if (!ap) {
        set_err("pool closed");
        return NULL;
    }
    if (!atomic_load_explicit(&ap->popped, memory_order_acquire)) {
        pthread_mutex_lock(&ap->cfg_mu);
        atomic_store_explicit(&ap->popped, 1, memory_order_release);
        pthread_mutex_unlock(&ap->cfg_mu);
    }
    mongoc_client_t *client = mongoc_client_pool_pop(ap->pool);
    if (!client) {
        pool_release(ap);
        set_err("failed to pop client from pool");
        return NULL;
    }
    AvantMongoClient *ac = (AvantMongoClient *)calloc(1, sizeof(AvantMongoClient));
    if (!ac) {
        mongoc_client_pool_push(ap->pool, client);
        pool_release(ap);
        set_err("out of memory");
        return NULL;
    }
    ac->client = client;
    ac->owner_pool = ap; /* transfers our pool_acquire_by_id ref to ac */
    ac->refcount = 1;
    pthread_mutex_init(&ac->mu, NULL);
    g_last_err[0] = '\0';
    return ac;
}

static mongoc_write_concern_t *parse_write_concern_bson(const bson_iter_t *wc_it) {
    bson_iter_t wi;
    if (!BSON_ITER_HOLDS_DOCUMENT(wc_it) || !bson_iter_recurse(wc_it, &wi)) {
        set_err("invalid writeConcern");
        return NULL;
    }
    mongoc_write_concern_t *wc = mongoc_write_concern_new();
    while (bson_iter_next(&wi)) {
        const char *k = bson_iter_key(&wi);
        if (strcmp(k, "w") == 0) {
            if (BSON_ITER_HOLDS_INT(&wi)) {
                int64_t wv = bson_iter_as_int64(&wi);
                if (wv < 0 || wv > INT32_MAX) {
                    mongoc_write_concern_destroy(wc);
                    set_err("invalid writeConcern.w");
                    return NULL;
                }
                mongoc_write_concern_set_w(wc, (int32_t)wv);
            } else if (BSON_ITER_HOLDS_UTF8(&wi)) {
                const char *ws = bson_iter_utf8(&wi, NULL);
                if (strcmp(ws, "majority") == 0) mongoc_write_concern_set_w(wc, MONGOC_WRITE_CONCERN_W_MAJORITY);
                else mongoc_write_concern_set_wtag(wc, ws);
            } else {
                mongoc_write_concern_destroy(wc);
                set_err("invalid writeConcern.w");
                return NULL;
            }
        } else if (strcmp(k, "j") == 0 || strcmp(k, "journal") == 0) {
            if (!BSON_ITER_HOLDS_BOOL(&wi)) {
                mongoc_write_concern_destroy(wc);
                set_err("invalid writeConcern.j");
                return NULL;
            }
            mongoc_write_concern_set_journal(wc, bson_iter_bool(&wi));
        } else if (strcmp(k, "wtimeoutMS") == 0 || strcmp(k, "wtimeout") == 0) {
            if (!BSON_ITER_HOLDS_INT(&wi)) {
                mongoc_write_concern_destroy(wc);
                set_err("invalid writeConcern.wtimeoutMS");
                return NULL;
            }
            int64_t wt = bson_iter_as_int64(&wi);
            if (wt < 0) {
                mongoc_write_concern_destroy(wc);
                set_err("invalid writeConcern.wtimeoutMS");
                return NULL;
            }
            mongoc_write_concern_set_wtimeout_int64(wc, wt);
        }
    }
    return wc;
}

void *avant_mongo_get_collection(void *handle, const char *db, const char *coll, const char *opts_json, int64_t olen) {
    if (!handle) { set_err("client closed"); return NULL; }
    if (!db || !coll) { set_err("invalid database or collection name"); return NULL; }
    AvantMongoClient *ac = (AvantMongoClient *)handle;
    mongoc_collection_t *c = mongoc_client_get_collection(ac->client, db, coll);
    {
        int oerr = 0;
        bson_t *opts = parse_json_opt(opts_json, olen, &oerr);
        if (oerr) {
            mongoc_collection_destroy(c);
            return NULL;
        }
        if (opts) {
            bson_iter_t it;
            if (bson_iter_init_find(&it, opts, "writeConcern")) {
                mongoc_write_concern_t *wc = parse_write_concern_bson(&it);
                if (!wc) {
                    bson_destroy(opts);
                    mongoc_collection_destroy(c);
                    return NULL;
                }
                mongoc_collection_set_write_concern(c, wc);
                mongoc_write_concern_destroy(wc);
            }
            if (bson_iter_init_find(&it, opts, "readConcern") && BSON_ITER_HOLDS_DOCUMENT(&it)) {
                bson_iter_t ri;
                if (bson_iter_recurse(&it, &ri) && bson_iter_find(&ri, "level") && BSON_ITER_HOLDS_UTF8(&ri)) {
                    mongoc_read_concern_t *rc = mongoc_read_concern_new();
                    mongoc_read_concern_set_level(rc, bson_iter_utf8(&ri, NULL));
                    mongoc_collection_set_read_concern(c, rc);
                    mongoc_read_concern_destroy(rc);
                }
            }
            if (bson_iter_init_find(&it, opts, "readPreference") && BSON_ITER_HOLDS_DOCUMENT(&it)) {
                bson_iter_t rpi;
                if (bson_iter_recurse(&it, &rpi) && bson_iter_find(&rpi, "mode") && BSON_ITER_HOLDS_UTF8(&rpi)) {
                    const char *m = bson_iter_utf8(&rpi, NULL);
                    mongoc_read_mode_t mode = MONGOC_READ_PRIMARY;
                    if (strcmp(m, "secondary") == 0) mode = MONGOC_READ_SECONDARY;
                    else if (strcmp(m, "primaryPreferred") == 0) mode = MONGOC_READ_PRIMARY_PREFERRED;
                    else if (strcmp(m, "secondaryPreferred") == 0) mode = MONGOC_READ_SECONDARY_PREFERRED;
                    else if (strcmp(m, "nearest") == 0) mode = MONGOC_READ_NEAREST;
                    mongoc_read_prefs_t *rp = mongoc_read_prefs_new(mode);
                    mongoc_collection_set_read_prefs(c, rp);
                    mongoc_read_prefs_destroy(rp);
                }
            }
            bson_destroy(opts);
        }
    }
    AvantMongoCollection *col = (AvantMongoCollection *)malloc(sizeof(AvantMongoCollection));
    if (!col) {
        mongoc_collection_destroy(c);
        set_err("out of memory");
        return NULL;
    }
    client_retain(ac);
    col->coll = c;
    col->owner = ac;
    return col;
}

void avant_mongo_collection_destroy(void *coll) {
    if (!coll) return;
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    mongoc_collection_destroy(col->coll);
    client_release(col->owner);
    free(col);
}

/* ==================== Cursor Drain Helper ==================== */

static char *drain_cursor_json_array(mongoc_cursor_t *cursor) {
    size_t cap = 256;
    size_t len = 0;
    char *buf = (char *)bson_malloc(cap);
    buf[len++] = '[';
    const bson_t *doc = NULL;
    int first = 1;
    while (mongoc_cursor_next(cursor, &doc)) {
        size_t jlen = 0;
        char *j = bson_as_canonical_extended_json(doc, &jlen);
        if (!j) {
            bson_free(buf);
            set_err("failed to encode document as JSON");
            return NULL;
        }
        if (jlen > SIZE_MAX - len - 3) {
            bson_free(j);
            bson_free(buf);
            set_err("result set exceeds memory limit");
            return NULL;
        }
        size_t need = len + jlen + 3;
        if (need > cap) {
            while (cap < need) cap = (cap > SIZE_MAX / 2) ? need : (cap * 2);
            buf = (char *)bson_realloc(buf, cap);
        }
        if (!first) buf[len++] = ',';
        first = 0;
        memcpy(buf + len, j, jlen);
        len += jlen;
        bson_free(j);
    }
    bson_error_t err;
    const bson_t *err_doc = NULL;
    if (mongoc_cursor_error_document(cursor, &err, &err_doc)) {
        set_last_reply_bson(err_doc);
        bson_free(buf);
        set_bson_err(&err, err_doc);
        return NULL;
    }
    buf[len++] = ']';
    buf[len] = '\0';
    return buf;
}

/* ==================== Database & Command Operations ==================== */

char *avant_mongo_command(void *handle, const char *db, const char *cmd_json, int64_t cmd_len) {
    if (!handle) { set_err("client closed"); return NULL; }
    if (!db) { set_err("invalid database name"); return NULL; }
    AvantMongoClient *ac = (AvantMongoClient *)handle;
    bson_t *cmd = parse_json_req(cmd_json, cmd_len);
    if (!cmd) return NULL;
    bson_t *opts = NULL;
    int sess_slot = 0;
    bson_iter_t it;
    if (bson_iter_init_find(&it, cmd, "$sessionId")) {
        if (!BSON_ITER_HOLDS_INT(&it)) {
            bson_destroy(cmd);
            set_err("invalid $sessionId");
            return NULL;
        }
        int64_t sid = bson_iter_as_int64(&it);
        mongoc_client_session_t *s = acquire_session(sid, ac, &sess_slot);
        if (!s) {
            bson_destroy(cmd);
            set_err("invalid, closed, or foreign session");
            return NULL;
        }
        bson_t *clean = bson_new();
        bson_iter_t ci;
        if (bson_iter_init(&ci, cmd)) {
            while (bson_iter_next(&ci)) {
                if (strcmp(bson_iter_key(&ci), "$sessionId") != 0) {
                    bson_append_iter(clean, bson_iter_key(&ci), -1, &ci);
                }
            }
        }
        bson_destroy(cmd);
        cmd = clean;
        opts = bson_new();
        bson_error_t serr;
        if (!mongoc_client_session_append(s, opts, &serr)) {
            release_session_slot(sess_slot);
            bson_destroy(opts);
            bson_destroy(cmd);
            set_err(serr.message);
            return NULL;
        }
    }
    bson_t reply;
    bson_error_t err;
    bool ok = opts
        ? mongoc_client_command_with_opts(ac->client, db, cmd, NULL, opts, &reply, &err)
        : mongoc_client_command_simple(ac->client, db, cmd, NULL, &reply, &err);
    bson_destroy(cmd);
    if (opts) bson_destroy(opts);
    release_session_slot(sess_slot);
    if (!ok) {
        set_last_reply_bson(&reply);
        set_bson_err(&err, &reply);
        bson_destroy(&reply);
        return NULL;
    }
    char *out = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

char *avant_mongo_db_aggregate(void *handle, const char *db_name, const char *pipe_json, int64_t plen, const char *opts_json, int64_t olen) {
    if (!handle) { set_err("client closed"); return NULL; }
    if (!db_name) { set_err("invalid database name"); return NULL; }
    AvantMongoClient *ac = (AvantMongoClient *)handle;
    bson_t *pipe = parse_json_req(pipe_json, plen);
    if (!pipe) return NULL;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, ac, &sess_slot, &oerr);
    if (oerr) {
        bson_destroy(pipe);
        return NULL;
    }
    mongoc_database_t *db = mongoc_client_get_database(ac->client, db_name);
    mongoc_cursor_t *cursor = mongoc_database_aggregate(db, pipe, opts, NULL);
    bson_destroy(pipe);
    if (opts) bson_destroy(opts);
    char *out = drain_cursor_json_array(cursor);
    mongoc_cursor_destroy(cursor);
    mongoc_database_destroy(db);
    release_session_slot(sess_slot);
    return out;
}

/* ==================== Collection CRUD Operations ==================== */

char *avant_mongo_insert_one(void *coll, const char *doc_json, int64_t doc_len, const char *opts_json, int64_t olen) {
    if (!coll) { set_err("collection closed"); return NULL; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t *doc = parse_json_req(doc_json, doc_len);
    if (!doc) return NULL;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, col->owner, &sess_slot, &oerr);
    if (oerr) {
        bson_destroy(doc);
        return NULL;
    }
    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_collection_insert_one(col->coll, doc, opts, &reply, &err);
    bson_destroy(doc);
    if (opts) bson_destroy(opts);
    release_session_slot(sess_slot);
    if (!ok) {
        set_last_reply_bson(&reply);
        set_bson_err(&err, &reply);
        bson_destroy(&reply);
        return NULL;
    }
    char *out = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

char *avant_mongo_insert_many(void *coll, const char *wrapped_json, int64_t wlen, const char *opts_json, int64_t olen) {
    if (!coll) { set_err("collection closed"); return NULL; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    /* wrapped_json is {"documents": [ ... ]} */
    bson_t *wrap = parse_json_req(wrapped_json, wlen);
    if (!wrap) return NULL;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, col->owner, &sess_slot, &oerr);
    if (oerr) {
        bson_destroy(wrap);
        return NULL;
    }
    bson_iter_t it, arr;
    if (!bson_iter_init_find(&it, wrap, "documents") || !BSON_ITER_HOLDS_ARRAY(&it) || !bson_iter_recurse(&it, &arr)) {
        release_session_slot(sess_slot);
        bson_destroy(wrap);
        if (opts) bson_destroy(opts);
        set_err("insert_many expects {\"documents\": [...]}");
        return NULL;
    }
    size_t n = 0;
    while (bson_iter_next(&arr)) {
        if (!BSON_ITER_HOLDS_DOCUMENT(&arr)) {
            release_session_slot(sess_slot);
            bson_destroy(wrap);
            if (opts) bson_destroy(opts);
            set_err("insert_many documents must be objects");
            return NULL;
        }
        n++;
    }
    /* Allocate vals once with exact size n before calling bson_init_static:
     * bson_init_static stores self-referential interior pointers inside each
     * bson_t, so reallocating vals after initialization causes a use-after-free. */
    size_t alloc_n = n > 0 ? n : 1;
    bson_t *vals = (bson_t *)calloc(alloc_n, sizeof(bson_t));
    const bson_t **docs = (const bson_t **)calloc(alloc_n, sizeof(bson_t *));
    if (!vals || !docs) {
        free(docs);
        free(vals);
        release_session_slot(sess_slot);
        bson_destroy(wrap);
        if (opts) bson_destroy(opts);
        set_err("out of memory");
        return NULL;
    }
    if (n > 0) {
        if (!bson_iter_recurse(&it, &arr)) {
            free(docs);
            free(vals);
            release_session_slot(sess_slot);
            bson_destroy(wrap);
            if (opts) bson_destroy(opts);
            set_err("insert_many expects {\"documents\": [...]}");
            return NULL;
        }
        size_t i = 0;
        while (bson_iter_next(&arr) && i < n) {
            const uint8_t *data = NULL;
            uint32_t dlen = 0;
            bson_iter_document(&arr, &dlen, &data);
            if (!bson_init_static(&vals[i], data, dlen)) {
                free(docs);
                free(vals);
                release_session_slot(sess_slot);
                bson_destroy(wrap);
                if (opts) bson_destroy(opts);
                set_err("insert_many invalid BSON document");
                return NULL;
            }
            docs[i] = &vals[i];
            i++;
        }
        n = i;
    }
    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_collection_insert_many(col->coll, docs, n, opts, &reply, &err);
    free(docs);
    free(vals);
    bson_destroy(wrap);
    if (opts) bson_destroy(opts);
    release_session_slot(sess_slot);
    if (!ok) {
        set_last_reply_bson(&reply);
        set_bson_err(&err, &reply);
        bson_destroy(&reply);
        return NULL;
    }
    char *out = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

char *avant_mongo_update(void *coll, const char *filter_json, int64_t flen, const char *upd_json, int64_t ulen, const char *opts_json, int64_t olen, int32_t many) {
    if (!coll) { set_err("collection closed"); return NULL; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t *filter = parse_json_req(filter_json, flen);
    if (!filter) return NULL;
    bson_t *upd = parse_json_req(upd_json, ulen);
    if (!upd) {
        bson_destroy(filter);
        return NULL;
    }
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, col->owner, &sess_slot, &oerr);
    if (oerr) {
        bson_destroy(filter);
        bson_destroy(upd);
        return NULL;
    }
    bson_t reply;
    bson_error_t err;
    bool ok = many
        ? mongoc_collection_update_many(col->coll, filter, upd, opts, &reply, &err)
        : mongoc_collection_update_one(col->coll, filter, upd, opts, &reply, &err);
    bson_destroy(filter);
    bson_destroy(upd);
    if (opts) bson_destroy(opts);
    release_session_slot(sess_slot);
    if (!ok) {
        set_last_reply_bson(&reply);
        set_bson_err(&err, &reply);
        bson_destroy(&reply);
        return NULL;
    }
    char *out = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

char *avant_mongo_replace_one(void *coll, const char *filter_json, int64_t flen, const char *rep_json, int64_t rlen, const char *opts_json, int64_t olen) {
    if (!coll) { set_err("collection closed"); return NULL; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t *filter = parse_json_req(filter_json, flen);
    if (!filter) return NULL;
    bson_t *rep = parse_json_req(rep_json, rlen);
    if (!rep) {
        bson_destroy(filter);
        return NULL;
    }
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, col->owner, &sess_slot, &oerr);
    if (oerr) {
        bson_destroy(filter);
        bson_destroy(rep);
        return NULL;
    }
    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_collection_replace_one(col->coll, filter, rep, opts, &reply, &err);
    bson_destroy(filter);
    bson_destroy(rep);
    if (opts) bson_destroy(opts);
    release_session_slot(sess_slot);
    if (!ok) {
        set_last_reply_bson(&reply);
        set_bson_err(&err, &reply);
        bson_destroy(&reply);
        return NULL;
    }
    char *out = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

char *avant_mongo_delete(void *coll, const char *filter_json, int64_t flen, const char *opts_json, int64_t olen, int32_t many) {
    if (!coll) { set_err("collection closed"); return NULL; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t *filter = parse_json_req(filter_json, flen);
    if (!filter) return NULL;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, col->owner, &sess_slot, &oerr);
    if (oerr) {
        bson_destroy(filter);
        return NULL;
    }
    bson_t reply;
    bson_error_t err;
    bool ok = many
        ? mongoc_collection_delete_many(col->coll, filter, opts, &reply, &err)
        : mongoc_collection_delete_one(col->coll, filter, opts, &reply, &err);
    bson_destroy(filter);
    if (opts) bson_destroy(opts);
    release_session_slot(sess_slot);
    if (!ok) {
        set_last_reply_bson(&reply);
        set_bson_err(&err, &reply);
        bson_destroy(&reply);
        return NULL;
    }
    char *out = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

char *avant_mongo_find_and_modify(void *coll, const char *filter_json, int64_t flen, const char *upd_json, int64_t ulen, const char *opts_json, int64_t olen, int32_t is_remove) {
    if (!coll) { set_err("collection closed"); return NULL; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t *filter = parse_json_req(filter_json, flen);
    if (!filter) return NULL;
    bson_t *upd = NULL;
    if (!is_remove) {
        upd = parse_json_req(upd_json, ulen);
        if (!upd) {
            bson_destroy(filter);
            return NULL;
        }
    }
    int oerr = 0, sess_slot = 0;
    bson_t *opts_doc = parse_json_opt_for(opts_json, olen, col->owner, &sess_slot, &oerr);
    if (oerr) {
        bson_destroy(filter);
        if (upd) bson_destroy(upd);
        return NULL;
    }
    mongoc_find_and_modify_opts_t *fopts = mongoc_find_and_modify_opts_new();
    int flags = is_remove ? MONGOC_FIND_AND_MODIFY_REMOVE : 0;
    bson_t extra;
    bson_init(&extra);
    if (upd) mongoc_find_and_modify_opts_set_update(fopts, upd);
    if (opts_doc) {
        bson_iter_t it;
        if (bson_iter_init(&it, opts_doc)) {
            while (bson_iter_next(&it)) {
                const char *k = bson_iter_key(&it);
                if (strcmp(k, "sort") == 0 && BSON_ITER_HOLDS_DOCUMENT(&it)) {
                    const uint8_t *d; uint32_t dl;
                    bson_iter_document(&it, &dl, &d);
                    bson_t s; bson_init_static(&s, d, dl);
                    mongoc_find_and_modify_opts_set_sort(fopts, &s);
                } else if (strcmp(k, "projection") == 0 && BSON_ITER_HOLDS_DOCUMENT(&it)) {
                    const uint8_t *d; uint32_t dl;
                    bson_iter_document(&it, &dl, &d);
                    bson_t p; bson_init_static(&p, d, dl);
                    mongoc_find_and_modify_opts_set_fields(fopts, &p);
                } else if (strcmp(k, "upsert") == 0 && BSON_ITER_HOLDS_BOOL(&it)) {
                    if (bson_iter_bool(&it)) flags |= MONGOC_FIND_AND_MODIFY_UPSERT;
                } else if (strcmp(k, "new") == 0 && BSON_ITER_HOLDS_BOOL(&it)) {
                    if (bson_iter_bool(&it)) flags |= MONGOC_FIND_AND_MODIFY_RETURN_NEW;
                } else if (strcmp(k, "returnDocument") == 0 && BSON_ITER_HOLDS_UTF8(&it)) {
                    const char *rd = bson_iter_utf8(&it, NULL);
                    if (rd && (strcmp(rd, "After") == 0 || strcmp(rd, "after") == 0)) flags |= MONGOC_FIND_AND_MODIFY_RETURN_NEW;
                } else if (strcmp(k, "bypassDocumentValidation") == 0 && BSON_ITER_HOLDS_BOOL(&it)) {
                    mongoc_find_and_modify_opts_set_bypass_document_validation(fopts, bson_iter_bool(&it));
                } else if (strcmp(k, "maxTimeMS") == 0 && BSON_ITER_HOLDS_INT(&it)) {
                    int64_t mt = bson_iter_as_int64(&it);
                    if (mt < 0 || mt > (int64_t)UINT32_MAX) {
                        bson_destroy(&extra);
                        mongoc_find_and_modify_opts_destroy(fopts);
                        bson_destroy(filter);
                        if (upd) bson_destroy(upd);
                        if (opts_doc) bson_destroy(opts_doc);
                        release_session_slot(sess_slot);
                        set_err("invalid maxTimeMS");
                        return NULL;
                    }
                    mongoc_find_and_modify_opts_set_max_time_ms(fopts, (uint32_t)mt);
                } else {
                    bson_append_iter(&extra, k, -1, &it);
                }
            }
        }
    }
    if (flags) mongoc_find_and_modify_opts_set_flags(fopts, (mongoc_find_and_modify_flags_t)flags);
    if (!bson_empty(&extra)) mongoc_find_and_modify_opts_append(fopts, &extra);

    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_collection_find_and_modify_with_opts(col->coll, filter, fopts, &reply, &err);
    bson_destroy(&extra);
    mongoc_find_and_modify_opts_destroy(fopts);
    bson_destroy(filter);
    if (upd) bson_destroy(upd);
    if (opts_doc) bson_destroy(opts_doc);
    release_session_slot(sess_slot);
    if (!ok) {
        set_last_reply_bson(&reply);
        set_bson_err(&err, &reply);
        bson_destroy(&reply);
        return NULL;
    }
    char *out = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

int64_t avant_mongo_count(void *coll, const char *filter_json, int64_t flen, const char *opts_json, int64_t olen) {
    if (!coll) { set_err("collection closed"); return -1; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t *filter = parse_json_req(filter_json, flen);
    if (!filter) return -1;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, col->owner, &sess_slot, &oerr);
    if (oerr) {
        bson_destroy(filter);
        return -1;
    }
    bson_t reply;
    bson_error_t err;
    int64_t n = mongoc_collection_count_documents(col->coll, filter, opts, NULL, &reply, &err);
    bson_destroy(filter);
    if (opts) bson_destroy(opts);
    release_session_slot(sess_slot);
    if (n < 0) {
        set_bson_err(&err, &reply);
        bson_destroy(&reply);
        return -1;
    }
    bson_destroy(&reply);
    return n;
}

int64_t avant_mongo_estimated_count(void *coll, const char *opts_json, int64_t olen) {
    if (!coll) { set_err("collection closed"); return -1; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, col->owner, &sess_slot, &oerr);
    if (oerr) return -1;
    bson_t reply;
    bson_error_t err;
    int64_t n = mongoc_collection_estimated_document_count(col->coll, opts, NULL, &reply, &err);
    if (opts) bson_destroy(opts);
    release_session_slot(sess_slot);
    if (n < 0) {
        set_bson_err(&err, &reply);
        bson_destroy(&reply);
        return -1;
    }
    bson_destroy(&reply);
    return n;
}

char *avant_mongo_distinct(void *coll, const char *field, const char *filter_json, int64_t flen, const char *opts_json, int64_t olen) {
    if (!coll) { set_err("collection closed"); return NULL; }
    if (!field) { set_err("invalid field"); return NULL; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t *filter = parse_json_req(filter_json, flen);
    if (!filter) return NULL;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, col->owner, &sess_slot, &oerr);
    if (oerr) {
        bson_destroy(filter);
        return NULL;
    }
    const char *cname = mongoc_collection_get_name(col->coll);
    bson_t cmd;
    bson_init(&cmd);
    BSON_APPEND_UTF8(&cmd, "distinct", cname);
    BSON_APPEND_UTF8(&cmd, "key", field);
    BSON_APPEND_DOCUMENT(&cmd, "query", filter);
    bson_destroy(filter);

    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_collection_read_command_with_opts(col->coll, &cmd, NULL, opts, &reply, &err);
    bson_destroy(&cmd);
    if (opts) bson_destroy(opts);
    release_session_slot(sess_slot);
    if (!ok) {
        set_last_reply_bson(&reply);
        set_bson_err(&err, &reply);
        bson_destroy(&reply);
        return NULL;
    }
    char *out = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

char *avant_mongo_count_legacy(void *coll, const char *filter_json, int64_t flen, const char *opts_json, int64_t olen) {
    if (!coll) { set_err("collection closed"); return NULL; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t *filter = parse_json_req(filter_json, flen);
    if (!filter) return NULL;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, col->owner, &sess_slot, &oerr);
    if (oerr) {
        bson_destroy(filter);
        return NULL;
    }
    const char *cname = mongoc_collection_get_name(col->coll);
    bson_t cmd;
    bson_init(&cmd);
    BSON_APPEND_UTF8(&cmd, "count", cname);
    BSON_APPEND_DOCUMENT(&cmd, "query", filter);
    bson_destroy(filter);

    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_collection_read_command_with_opts(col->coll, &cmd, NULL, opts, &reply, &err);
    bson_destroy(&cmd);
    if (opts) bson_destroy(opts);
    release_session_slot(sess_slot);
    if (!ok) {
        set_last_reply_bson(&reply);
        set_bson_err(&err, &reply);
        bson_destroy(&reply);
        return NULL;
    }
    char *out = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

char *avant_mongo_find(void *coll, const char *filter_json, int64_t flen, const char *opts_json, int64_t olen) {
    if (!coll) { set_err("collection closed"); return NULL; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t *filter = parse_json_req(filter_json, flen);
    if (!filter) return NULL;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, col->owner, &sess_slot, &oerr);
    if (oerr) {
        bson_destroy(filter);
        return NULL;
    }
    mongoc_cursor_t *cursor = mongoc_collection_find_with_opts(col->coll, filter, opts, NULL);
    bson_destroy(filter);
    if (opts) bson_destroy(opts);
    char *out = drain_cursor_json_array(cursor);
    mongoc_cursor_destroy(cursor);
    release_session_slot(sess_slot);
    return out;
}

char *avant_mongo_aggregate(void *coll, const char *pipeline_json, int64_t plen, const char *opts_json, int64_t olen) {
    if (!coll) { set_err("collection closed"); return NULL; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t *pipe = parse_json_req(pipeline_json, plen);
    if (!pipe) return NULL;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, col->owner, &sess_slot, &oerr);
    if (oerr) {
        bson_destroy(pipe);
        return NULL;
    }
    mongoc_cursor_t *cursor = mongoc_collection_aggregate(col->coll, MONGOC_QUERY_NONE, pipe, opts, NULL);
    bson_destroy(pipe);
    if (opts) bson_destroy(opts);
    char *out = drain_cursor_json_array(cursor);
    mongoc_cursor_destroy(cursor);
    release_session_slot(sess_slot);
    return out;
}

/* Shared bulk-write executor for both JSON and raw BSON entrypoints.
 * Takes ownership of opts (may be NULL) and sess_slot; caller owns wrap.
 * On success, returns 1 and initializes out_reply (caller must bson_destroy).
 * On failure, sets thread-local error and returns 0. */
static int execute_bulk_write_bson(AvantMongoCollection *col, const bson_t *wrap, bson_t *opts, int sess_slot, bson_t *out_reply) {
    int has_bdv = 0;
    bool bdv_val = false;
    bson_t *clean_opts = NULL;
    if (opts) {
        clean_opts = bson_new();
        bson_iter_t oi;
        if (bson_iter_init(&oi, opts)) {
            while (bson_iter_next(&oi)) {
                const char *k = bson_iter_key(&oi);
                if (strcmp(k, "bypassDocumentValidation") == 0 && BSON_ITER_HOLDS_BOOL(&oi)) {
                    has_bdv = 1;
                    bdv_val = bson_iter_bool(&oi);
                } else {
                    bson_append_iter(clean_opts, k, -1, &oi);
                }
            }
        }
        bson_destroy(opts);
    }
    mongoc_bulk_operation_t *bulk = mongoc_collection_create_bulk_operation_with_opts(col->coll, clean_opts);
    if (clean_opts) bson_destroy(clean_opts);
    if (has_bdv) mongoc_bulk_operation_set_bypass_document_validation(bulk, bdv_val);

    bson_iter_t it, arr;
    if (!bson_iter_init_find(&it, wrap, "requests") || !BSON_ITER_HOLDS_ARRAY(&it) || !bson_iter_recurse(&it, &arr)) {
        mongoc_bulk_operation_destroy(bulk);
        release_session_slot(sess_slot);
        set_err("bulk_write expects {\"requests\": [...]}");
        return 0;
    }
    bson_error_t err;
    while (bson_iter_next(&arr)) {
        if (!BSON_ITER_HOLDS_DOCUMENT(&arr)) {
            mongoc_bulk_operation_destroy(bulk);
            release_session_slot(sess_slot);
            set_err("bulk_write request must be an object");
            return 0;
        }
        bson_iter_t req_it;
        if (!bson_iter_recurse(&arr, &req_it) || !bson_iter_next(&req_it) || !BSON_ITER_HOLDS_DOCUMENT(&req_it)) {
            mongoc_bulk_operation_destroy(bulk);
            release_session_slot(sess_slot);
            set_err("bulk_write request must contain an operation object");
            return 0;
        }
        const char *op = bson_iter_key(&req_it);
        const uint8_t *odata; uint32_t odata_len;
        bson_iter_document(&req_it, &odata_len, &odata);
        bson_t opdoc;
        if (!bson_init_static(&opdoc, odata, odata_len)) {
            mongoc_bulk_operation_destroy(bulk);
            release_session_slot(sess_slot);
            set_err("bulk_write invalid operation document");
            return 0;
        }

        bool added = true;
        if (strcmp(op, "insertOne") == 0) {
            bson_iter_t di;
            if (!bson_iter_init_find(&di, &opdoc, "document") || !BSON_ITER_HOLDS_DOCUMENT(&di)) {
                mongoc_bulk_operation_destroy(bulk);
                release_session_slot(sess_slot);
                set_err("bulk_write insertOne requires document object");
                return 0;
            }
            const uint8_t *d; uint32_t dl;
            bson_iter_document(&di, &dl, &d);
            bson_t doc;
            if (!bson_init_static(&doc, d, dl)) {
                mongoc_bulk_operation_destroy(bulk);
                release_session_slot(sess_slot);
                set_err("bulk_write invalid insertOne document");
                return 0;
            }
            added = mongoc_bulk_operation_insert_with_opts(bulk, &doc, NULL, &err);
        } else if (strcmp(op, "updateOne") == 0 || strcmp(op, "updateMany") == 0 || strcmp(op, "replaceOne") == 0) {
            bool is_replace = (strcmp(op, "replaceOne") == 0);
            bool has_filter = false, has_upd = false, has_rep = false;
            bson_t filter = BSON_INITIALIZER, upd = BSON_INITIALIZER, bopts = BSON_INITIALIZER;
            bson_iter_t fi;
            if (bson_iter_init(&fi, &opdoc)) {
                while (bson_iter_next(&fi)) {
                    const char *k = bson_iter_key(&fi);
                    if (strcmp(k, "filter") == 0) {
                        if (!BSON_ITER_HOLDS_DOCUMENT(&fi)) {
                            bson_destroy(&bopts); bson_destroy(&filter); bson_destroy(&upd);
                            mongoc_bulk_operation_destroy(bulk);
                            release_session_slot(sess_slot);
                            set_err("bulk_write filter must be a document");
                            return 0;
                        }
                        const uint8_t *d; uint32_t dl; bson_iter_document(&fi, &dl, &d);
                        bson_destroy(&filter);
                        if (!bson_init_static(&filter, d, dl)) {
                            bson_destroy(&bopts); bson_destroy(&upd);
                            mongoc_bulk_operation_destroy(bulk);
                            release_session_slot(sess_slot);
                            set_err("bulk_write invalid filter document");
                            return 0;
                        }
                        has_filter = true;
                    } else if (strcmp(k, "update") == 0) {
                        if (is_replace) {
                            bson_destroy(&bopts); bson_destroy(&filter); bson_destroy(&upd);
                            mongoc_bulk_operation_destroy(bulk);
                            release_session_slot(sess_slot);
                            set_err("bulk_write replaceOne does not accept update");
                            return 0;
                        }
                        if (!(BSON_ITER_HOLDS_DOCUMENT(&fi) || BSON_ITER_HOLDS_ARRAY(&fi))) {
                            bson_destroy(&bopts); bson_destroy(&filter); bson_destroy(&upd);
                            mongoc_bulk_operation_destroy(bulk);
                            release_session_slot(sess_slot);
                            set_err("bulk_write update must be a document or array");
                            return 0;
                        }
                        const uint8_t *d; uint32_t dl;
                        if (BSON_ITER_HOLDS_ARRAY(&fi)) bson_iter_array(&fi, &dl, &d);
                        else bson_iter_document(&fi, &dl, &d);
                        bson_destroy(&upd);
                        if (!bson_init_static(&upd, d, dl)) {
                            bson_destroy(&bopts); bson_destroy(&filter);
                            mongoc_bulk_operation_destroy(bulk);
                            release_session_slot(sess_slot);
                            set_err("bulk_write invalid update document");
                            return 0;
                        }
                        has_upd = true;
                    } else if (strcmp(k, "replacement") == 0) {
                        if (!is_replace) {
                            bson_destroy(&bopts); bson_destroy(&filter); bson_destroy(&upd);
                            mongoc_bulk_operation_destroy(bulk);
                            release_session_slot(sess_slot);
                            set_err("bulk_write update operation does not accept replacement");
                            return 0;
                        }
                        if (!BSON_ITER_HOLDS_DOCUMENT(&fi)) {
                            bson_destroy(&bopts); bson_destroy(&filter); bson_destroy(&upd);
                            mongoc_bulk_operation_destroy(bulk);
                            release_session_slot(sess_slot);
                            set_err("bulk_write replacement must be a document");
                            return 0;
                        }
                        const uint8_t *d; uint32_t dl; bson_iter_document(&fi, &dl, &d);
                        bson_destroy(&upd);
                        if (!bson_init_static(&upd, d, dl)) {
                            bson_destroy(&bopts); bson_destroy(&filter);
                            mongoc_bulk_operation_destroy(bulk);
                            release_session_slot(sess_slot);
                            set_err("bulk_write invalid replacement document");
                            return 0;
                        }
                        has_rep = true;
                    } else {
                        bson_append_iter(&bopts, k, -1, &fi);
                    }
                }
            }
            if (!has_filter) {
                bson_destroy(&bopts); bson_destroy(&filter); bson_destroy(&upd);
                mongoc_bulk_operation_destroy(bulk);
                release_session_slot(sess_slot);
                set_err("bulk_write operation requires filter document");
                return 0;
            }
            if (!is_replace && !has_upd) {
                bson_destroy(&bopts); bson_destroy(&filter); bson_destroy(&upd);
                mongoc_bulk_operation_destroy(bulk);
                release_session_slot(sess_slot);
                set_err("bulk_write update operation requires update document or array");
                return 0;
            }
            if (is_replace && !has_rep) {
                bson_destroy(&bopts); bson_destroy(&filter); bson_destroy(&upd);
                mongoc_bulk_operation_destroy(bulk);
                release_session_slot(sess_slot);
                set_err("bulk_write replaceOne requires replacement document");
                return 0;
            }
            if (strcmp(op, "updateOne") == 0) added = mongoc_bulk_operation_update_one_with_opts(bulk, &filter, &upd, &bopts, &err);
            else if (strcmp(op, "updateMany") == 0) added = mongoc_bulk_operation_update_many_with_opts(bulk, &filter, &upd, &bopts, &err);
            else added = mongoc_bulk_operation_replace_one_with_opts(bulk, &filter, &upd, &bopts, &err);
            bson_destroy(&bopts);
            bson_destroy(&filter);
            bson_destroy(&upd);
        } else if (strcmp(op, "deleteOne") == 0 || strcmp(op, "deleteMany") == 0) {
            bool has_filter = false;
            bson_t filter = BSON_INITIALIZER, bopts = BSON_INITIALIZER;
            bson_iter_t fi;
            if (bson_iter_init(&fi, &opdoc)) {
                while (bson_iter_next(&fi)) {
                    const char *k = bson_iter_key(&fi);
                    if (strcmp(k, "filter") == 0) {
                        if (!BSON_ITER_HOLDS_DOCUMENT(&fi)) {
                            bson_destroy(&bopts); bson_destroy(&filter);
                            mongoc_bulk_operation_destroy(bulk);
                            release_session_slot(sess_slot);
                            set_err("bulk_write filter must be a document");
                            return 0;
                        }
                        const uint8_t *d; uint32_t dl; bson_iter_document(&fi, &dl, &d);
                        bson_destroy(&filter);
                        if (!bson_init_static(&filter, d, dl)) {
                            bson_destroy(&bopts);
                            mongoc_bulk_operation_destroy(bulk);
                            release_session_slot(sess_slot);
                            set_err("bulk_write invalid filter document");
                            return 0;
                        }
                        has_filter = true;
                    } else {
                        bson_append_iter(&bopts, k, -1, &fi);
                    }
                }
            }
            if (!has_filter) {
                bson_destroy(&bopts); bson_destroy(&filter);
                mongoc_bulk_operation_destroy(bulk);
                release_session_slot(sess_slot);
                set_err("bulk_write delete operation requires filter document");
                return 0;
            }
            if (strcmp(op, "deleteOne") == 0) added = mongoc_bulk_operation_remove_one_with_opts(bulk, &filter, &bopts, &err);
            else added = mongoc_bulk_operation_remove_many_with_opts(bulk, &filter, &bopts, &err);
            bson_destroy(&bopts);
            bson_destroy(&filter);
        } else {
            mongoc_bulk_operation_destroy(bulk);
            release_session_slot(sess_slot);
            set_err("unknown bulk_write operation");
            return 0;
        }
        if (!added) {
            mongoc_bulk_operation_destroy(bulk);
            release_session_slot(sess_slot);
            set_bson_err(&err, NULL);
            return 0;
        }
    }

    uint32_t rc = mongoc_bulk_operation_execute(bulk, out_reply, &err);
    mongoc_bulk_operation_destroy(bulk);
    release_session_slot(sess_slot);
    if (rc == 0) {
        set_bson_err(&err, out_reply);
        bson_destroy(out_reply);
        return 0;
    }
    return 1;
}

char *avant_mongo_bulk_write(void *coll, const char *wrapped_json, int64_t wlen, const char *opts_json, int64_t olen) {
    if (!coll) { set_err("collection closed"); return NULL; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    /* wrapped_json: {"requests": [ { "insertOne": {"document": ...} }, ... ]} */
    bson_t *wrap = parse_json_req(wrapped_json, wlen);
    if (!wrap) return NULL;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, col->owner, &sess_slot, &oerr);
    if (oerr) {
        bson_destroy(wrap);
        return NULL;
    }
    bson_t reply;
    int ok = execute_bulk_write_bson(col, wrap, opts, sess_slot, &reply);
    bson_destroy(wrap);
    if (!ok) return NULL;
    char *out = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    if (!out) set_err("failed to encode BSON as JSON");
    return out;
}

int32_t avant_mongo_drop(void *coll, const char *opts_json, int64_t olen) {
    if (!coll) { set_err("collection closed"); return -1; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, col->owner, &sess_slot, &oerr);
    if (oerr) return -1;
    bson_error_t err;
    bool ok = mongoc_collection_drop_with_opts(col->coll, opts, &err);
    if (opts) bson_destroy(opts);
    release_session_slot(sess_slot);
    if (!ok) {
        set_bson_err(&err, NULL);
        return -1;
    }
    return 0;
}

/* ==================== Sessions & Transactions ==================== */

typedef struct {
    mongoc_client_session_t *session;
    AvantMongoClient *owner;
    int64_t id;
} AvantMongoSession;

void *avant_mongo_start_session(void *handle, const char *opts_json, int64_t olen) {
    if (!handle) { set_err("client closed"); return NULL; }
    AvantMongoClient *ac = (AvantMongoClient *)handle;
    mongoc_session_opt_t *sopts = NULL;
    {
        int oerr = 0;
        bson_t *od = parse_json_opt(opts_json, olen, &oerr);
        if (oerr) return NULL;
        if (od) {
            sopts = mongoc_session_opts_new();
            bson_iter_t it;
            if (bson_iter_init_find(&it, od, "causalConsistency") && BSON_ITER_HOLDS_BOOL(&it)) {
                mongoc_session_opts_set_causal_consistency(sopts, bson_iter_bool(&it));
            }
            if (bson_iter_init_find(&it, od, "snapshot") && BSON_ITER_HOLDS_BOOL(&it)) {
                mongoc_session_opts_set_snapshot(sopts, bson_iter_bool(&it));
            }
            bson_destroy(od);
        }
    }
    bson_error_t err;
    mongoc_client_session_t *s = mongoc_client_start_session(ac->client, sopts, &err);
    if (sopts) mongoc_session_opts_destroy(sopts);
    if (!s) {
        set_bson_err(&err, NULL);
        return NULL;
    }
    AvantMongoSession *as = (AvantMongoSession *)malloc(sizeof(AvantMongoSession));
    if (!as) {
        mongoc_client_session_destroy(s);
        set_err("out of memory");
        return NULL;
    }
    client_retain(ac);
    int64_t sid = register_session(s, ac);
    if (sid == 0) {
        free(as);
        mongoc_client_session_destroy(s);
        client_release(ac);
        set_err("too many active sessions");
        return NULL;
    }
    as->session = s;
    as->owner = ac;
    as->id = sid;
    return as;
}

int64_t avant_mongo_session_id(void *sh) {
    return sh ? ((AvantMongoSession *)sh)->id : 0;
}

int32_t avant_mongo_session_start_tx(void *sh, const char *opts_json, int64_t olen) {
    if (!sh) { set_err("session closed"); return -1; }
    AvantMongoSession *as = (AvantMongoSession *)sh;
    mongoc_transaction_opt_t *topts = NULL;
    {
        int oerr = 0;
        bson_t *od = parse_json_opt(opts_json, olen, &oerr);
        if (oerr) return -1;
        if (od) {
            topts = mongoc_transaction_opts_new();
            bson_iter_t it;
            if (bson_iter_init_find(&it, od, "readConcern") && BSON_ITER_HOLDS_DOCUMENT(&it)) {
                bson_iter_t ri;
                if (bson_iter_recurse(&it, &ri) && bson_iter_find(&ri, "level") && BSON_ITER_HOLDS_UTF8(&ri)) {
                    mongoc_read_concern_t *rc = mongoc_read_concern_new();
                    mongoc_read_concern_set_level(rc, bson_iter_utf8(&ri, NULL));
                    mongoc_transaction_opts_set_read_concern(topts, rc);
                    mongoc_read_concern_destroy(rc);
                }
            }
            if (bson_iter_init_find(&it, od, "writeConcern")) {
                mongoc_write_concern_t *wc = parse_write_concern_bson(&it);
                if (!wc) {
                    bson_destroy(od);
                    mongoc_transaction_opts_destroy(topts);
                    return -1;
                }
                mongoc_transaction_opts_set_write_concern(topts, wc);
                mongoc_write_concern_destroy(wc);
            }
            if (bson_iter_init_find(&it, od, "readPreference") && BSON_ITER_HOLDS_DOCUMENT(&it)) {
                bson_iter_t rpi;
                if (bson_iter_recurse(&it, &rpi) && bson_iter_find(&rpi, "mode") && BSON_ITER_HOLDS_UTF8(&rpi)) {
                    const char *m = bson_iter_utf8(&rpi, NULL);
                    mongoc_read_mode_t mode = MONGOC_READ_PRIMARY;
                    if (strcmp(m, "secondary") == 0) mode = MONGOC_READ_SECONDARY;
                    else if (strcmp(m, "primaryPreferred") == 0) mode = MONGOC_READ_PRIMARY_PREFERRED;
                    else if (strcmp(m, "secondaryPreferred") == 0) mode = MONGOC_READ_SECONDARY_PREFERRED;
                    else if (strcmp(m, "nearest") == 0) mode = MONGOC_READ_NEAREST;
                    mongoc_read_prefs_t *rp = mongoc_read_prefs_new(mode);
                    mongoc_transaction_opts_set_read_prefs(topts, rp);
                    mongoc_read_prefs_destroy(rp);
                }
            }
            bson_destroy(od);
        }
    }
    bson_error_t err;
    bool ok = mongoc_client_session_start_transaction(as->session, topts, &err);
    if (topts) mongoc_transaction_opts_destroy(topts);
    if (!ok) {
        set_bson_err(&err, NULL);
        return -1;
    }
    return 0;
}

int32_t avant_mongo_session_commit_tx(void *sh) {
    if (!sh) { set_err("session closed"); return -1; }
    AvantMongoSession *as = (AvantMongoSession *)sh;
    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_client_session_commit_transaction(as->session, &reply, &err);
    if (!ok) {
        set_last_reply_bson(&reply);
        set_bson_err(&err, &reply);
        bson_destroy(&reply);
        return -1;
    }
    bson_destroy(&reply);
    return 0;
}

int32_t avant_mongo_session_abort_tx(void *sh) {
    if (!sh) { set_err("session closed"); return -1; }
    AvantMongoSession *as = (AvantMongoSession *)sh;
    bson_error_t err;
    if (!mongoc_client_session_abort_transaction(as->session, &err)) {
        set_bson_err(&err, NULL);
        return -1;
    }
    return 0;
}

void avant_mongo_session_destroy(void *sh) {
    if (!sh) return;
    AvantMongoSession *as = (AvantMongoSession *)sh;
    unregister_session_id(as->id);
    free(as);
}

/* ==================== Change Streams ==================== */

static void *check_cs_init(mongoc_change_stream_t *cs, AvantMongoClient *owner, int sess_slot) {
    if (!cs) {
        release_session_slot(sess_slot);
        set_err("failed to create change stream");
        return NULL;
    }
    bson_error_t err;
    const bson_t *err_doc = NULL;
    if (mongoc_change_stream_error_document(cs, &err, &err_doc)) {
        set_last_reply_bson(err_doc);
        set_bson_err(&err, err_doc);
        mongoc_change_stream_destroy(cs);
        release_session_slot(sess_slot);
        return NULL;
    }
    AvantMongoChangeStream *acs = (AvantMongoChangeStream *)malloc(sizeof(AvantMongoChangeStream));
    if (!acs) {
        mongoc_change_stream_destroy(cs);
        release_session_slot(sess_slot);
        set_err("out of memory");
        return NULL;
    }
    client_retain(owner);
    acs->cs = cs;
    acs->owner = owner;
    acs->sess_slot = sess_slot;
    return acs;
}

void *avant_mongo_coll_watch(void *coll, const char *pipe_json, int64_t plen, const char *opts_json, int64_t olen) {
    if (!coll) { set_err("collection closed"); return NULL; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t *pipe = parse_json_req(pipe_json, plen);
    if (!pipe) return NULL;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, col->owner, &sess_slot, &oerr);
    if (oerr) { bson_destroy(pipe); return NULL; }
    mongoc_change_stream_t *cs = mongoc_collection_watch(col->coll, pipe, opts);
    bson_destroy(pipe);
    if (opts) bson_destroy(opts);
    return check_cs_init(cs, col->owner, sess_slot);
}

void *avant_mongo_db_watch(void *handle, const char *db_name, const char *pipe_json, int64_t plen, const char *opts_json, int64_t olen) {
    if (!handle) { set_err("client closed"); return NULL; }
    if (!db_name) { set_err("invalid database name"); return NULL; }
    AvantMongoClient *ac = (AvantMongoClient *)handle;
    bson_t *pipe = parse_json_req(pipe_json, plen);
    if (!pipe) return NULL;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, ac, &sess_slot, &oerr);
    if (oerr) { bson_destroy(pipe); return NULL; }
    mongoc_database_t *db = mongoc_client_get_database(ac->client, db_name);
    mongoc_change_stream_t *cs = mongoc_database_watch(db, pipe, opts);
    mongoc_database_destroy(db);
    bson_destroy(pipe);
    if (opts) bson_destroy(opts);
    return check_cs_init(cs, ac, sess_slot);
}

void *avant_mongo_client_watch(void *handle, const char *pipe_json, int64_t plen, const char *opts_json, int64_t olen) {
    if (!handle) { set_err("client closed"); return NULL; }
    AvantMongoClient *ac = (AvantMongoClient *)handle;
    bson_t *pipe = parse_json_req(pipe_json, plen);
    if (!pipe) return NULL;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, ac, &sess_slot, &oerr);
    if (oerr) { bson_destroy(pipe); return NULL; }
    mongoc_change_stream_t *cs = mongoc_client_watch(ac->client, pipe, opts);
    bson_destroy(pipe);
    if (opts) bson_destroy(opts);
    return check_cs_init(cs, ac, sess_slot);
}

/* Returns: JSON string on event, "" (empty string) on no-event-yet, NULL on error. */
char *avant_mongo_cs_next(void *cs_ptr) {
    if (!cs_ptr) { set_err("change stream closed"); return NULL; }
    AvantMongoChangeStream *acs = (AvantMongoChangeStream *)cs_ptr;
    mongoc_change_stream_t *cs = acs->cs;
    const bson_t *doc = NULL;
    if (mongoc_change_stream_next(cs, &doc)) {
        return bson_as_canonical_extended_json(doc, NULL);
    }
    bson_error_t err;
    const bson_t *err_doc = NULL;
    if (mongoc_change_stream_error_document(cs, &err, &err_doc)) {
        set_last_reply_bson(err_doc);
        set_bson_err(&err, err_doc);
        return NULL;
    }
    char *empty = (char *)bson_malloc(1);
    empty[0] = '\0';
    return empty;
}

char *avant_mongo_cs_resume_token(void *cs_ptr) {
    if (!cs_ptr) return NULL;
    AvantMongoChangeStream *acs = (AvantMongoChangeStream *)cs_ptr;
    const bson_t *tok = mongoc_change_stream_get_resume_token(acs->cs);
    if (!tok) return NULL;
    return bson_as_canonical_extended_json(tok, NULL);
}

void avant_mongo_cs_destroy(void *cs_ptr) {
    if (!cs_ptr) return;
    AvantMongoChangeStream *acs = (AvantMongoChangeStream *)cs_ptr;
    mongoc_change_stream_destroy(acs->cs);
    release_session_slot(acs->sess_slot);
    client_release(acs->owner);
    free(acs);
}

/* ==================== GridFS Bucket ==================== */

void *avant_mongo_gridfs_new(void *handle, const char *db_name, const char *opts_json, int64_t olen) {
    if (!handle) { set_err("client closed"); return NULL; }
    if (!db_name) { set_err("invalid database name"); return NULL; }
    AvantMongoClient *ac = (AvantMongoClient *)handle;
    int oerr = 0;
    bson_t *opts = parse_json_opt(opts_json, olen, &oerr);
    if (oerr) return NULL;
    mongoc_database_t *db = mongoc_client_get_database(ac->client, db_name);
    bson_error_t err;
    mongoc_gridfs_bucket_t *bucket = mongoc_gridfs_bucket_new(db, opts, NULL, &err);
    mongoc_database_destroy(db);
    if (opts) bson_destroy(opts);
    if (!bucket) {
        set_bson_err(&err, NULL);
        return NULL;
    }
    AvantMongoGridFS *gfs = (AvantMongoGridFS *)malloc(sizeof(AvantMongoGridFS));
    if (!gfs) {
        mongoc_gridfs_bucket_destroy(bucket);
        set_err("out of memory");
        return NULL;
    }
    client_retain(ac);
    gfs->bucket = bucket;
    gfs->owner = ac;
    return gfs;
}

void avant_mongo_gridfs_destroy(void *bucket) {
    if (!bucket) return;
    AvantMongoGridFS *gfs = (AvantMongoGridFS *)bucket;
    mongoc_gridfs_bucket_destroy(gfs->bucket);
    client_release(gfs->owner);
    free(gfs);
}

static char *gridfs_upload_raw(void *bucket, const char *filename, const uint8_t *bytes, size_t blen, const char *opts_json, int64_t olen) {
    if (!bucket) { set_err("bucket closed"); return NULL; }
    if (!filename) { set_err("invalid filename"); return NULL; }
    AvantMongoGridFS *gfs = (AvantMongoGridFS *)bucket;
    int oerr = 0;
    bson_t *opts = parse_json_opt(opts_json, olen, &oerr);
    if (oerr) return NULL;
    bson_value_t file_id;
    bson_error_t err = {0};
    mongoc_stream_t *stream = mongoc_gridfs_bucket_open_upload_stream(gfs->bucket, filename, opts, &file_id, &err);
    if (opts) bson_destroy(opts);
    if (!stream) {
        set_bson_err(&err, NULL);
        return NULL;
    }
    size_t off = 0;
    while (off < blen) {
        ssize_t w = mongoc_stream_write(stream, (void *)(bytes + off), blen - off, -1);
        if (w <= 0) {
            err.message[0] = '\0';
            bool has_err = mongoc_gridfs_bucket_stream_error(stream, &err);
            mongoc_gridfs_bucket_abort_upload(stream);
            mongoc_stream_destroy(stream);
            bson_value_destroy(&file_id);
            set_err((has_err && err.message[0]) ? err.message : "gridfs upload write returned zero bytes");
            return NULL;
        }
        off += (size_t)w;
    }
    if (mongoc_stream_close(stream) != 0) {
        err.message[0] = '\0';
        bool has_err = mongoc_gridfs_bucket_stream_error(stream, &err);
        mongoc_stream_destroy(stream);
        bson_value_destroy(&file_id);
        set_err((has_err && err.message[0]) ? err.message : "gridfs stream close failed");
        return NULL;
    }
    mongoc_stream_destroy(stream);
    bson_t id_doc;
    bson_init(&id_doc);
    BSON_APPEND_VALUE(&id_doc, "_id", &file_id);
    bson_value_destroy(&file_id);
    char *out = bson_as_canonical_extended_json(&id_doc, NULL);
    bson_destroy(&id_doc);
    return out;
}

char *avant_mongo_gridfs_upload_hex(void *bucket, const char *filename, const char *hex, int64_t hlen, const char *opts_json, int64_t olen) {
    size_t blen = 0;
    uint8_t *bytes = decode_hex(hex, hlen, &blen);
    if (!bytes) return NULL;
    char *out = gridfs_upload_raw(bucket, filename, bytes, blen, opts_json, olen);
    free(bytes);
    return out;
}

char *avant_mongo_gridfs_upload_bytes(void *bucket, const char *filename, const uint8_t *data, int64_t dlen, const char *opts_json, int64_t olen) {
    if (dlen < 0 || (!data && dlen > 0)) {
        set_err("invalid byte buffer");
        return NULL;
    }
    return gridfs_upload_raw(bucket, filename, data ? data : (const uint8_t *)"", (size_t)dlen, opts_json, olen);
}

static int bson_val_has_query_op(const bson_value_t *val) {
    if (!val || val->value_type != BSON_TYPE_DOCUMENT) return 0;
    bson_t sub;
    if (!bson_init_static(&sub, val->value.v_doc.data, val->value.v_doc.data_len)) return 0;
    bson_iter_t it;
    if (bson_iter_init(&it, &sub)) {
        while (bson_iter_next(&it)) {
            if (bson_iter_key(&it)[0] == '$') return 1;
        }
    }
    return 0;
}

static uint8_t *gridfs_download_raw(void *bucket, const char *id_doc_json, int64_t ilen, size_t *out_len) {
    *out_len = 0;
    if (!bucket) { set_err("bucket closed"); return NULL; }
    /* id_doc_json is {"_id": <value>} */
    bson_t *id_doc = parse_json_req(id_doc_json, ilen);
    if (!id_doc) return NULL;
    bson_iter_t it;
    if (!bson_iter_init_find(&it, id_doc, "_id")) {
        bson_destroy(id_doc);
        set_err("download expects {\"_id\": ...}");
        return NULL;
    }
    const bson_value_t *val = bson_iter_value(&it);
    if (bson_val_has_query_op(val)) {
        bson_destroy(id_doc);
        set_err("FileNotFound: query operator in file id");
        return NULL;
    }
    bson_error_t err = {0};
    mongoc_stream_t *stream = mongoc_gridfs_bucket_open_download_stream(((AvantMongoGridFS *)bucket)->bucket, val, &err);
    bson_destroy(id_doc);
    if (!stream) {
        set_bson_err(&err, NULL);
        return NULL;
    }
    size_t cap = 4096, len = 0;
    const size_t max_download = 64u * 1024u * 1024u;
    uint8_t *buf = (uint8_t *)malloc(cap);
    if (!buf) {
        mongoc_stream_destroy(stream);
        set_err("out of memory");
        return NULL;
    }
    uint8_t tmp[4096];
    while (1) {
        ssize_t r = mongoc_stream_read(stream, tmp, sizeof(tmp), 1, -1);
        if (r < 0) {
            err.message[0] = '\0';
            bool has_err = mongoc_gridfs_bucket_stream_error(stream, &err);
            mongoc_stream_destroy(stream);
            free(buf);
            set_err((has_err && err.message[0]) ? err.message : "gridfs stream read failed");
            return NULL;
        }
        if (r == 0) break;
        if ((size_t)r > max_download || len > max_download - (size_t)r) {
            mongoc_stream_destroy(stream);
            free(buf);
            set_err("GridFS download exceeds 64 MiB limit");
            return NULL;
        }
        if (len + (size_t)r > cap) {
            size_t new_cap = cap;
            while (new_cap < len + (size_t)r) new_cap *= 2;
            uint8_t *nbuf = (uint8_t *)realloc(buf, new_cap);
            if (!nbuf) {
                mongoc_stream_destroy(stream);
                free(buf);
                set_err("out of memory");
                return NULL;
            }
            buf = nbuf;
            cap = new_cap;
        }
        memcpy(buf + len, tmp, (size_t)r);
        len += (size_t)r;
    }
    mongoc_stream_destroy(stream);
    *out_len = len;
    return buf;
}

char *avant_mongo_gridfs_download_hex(void *bucket, const char *id_doc_json, int64_t ilen) {
    size_t len = 0;
    uint8_t *buf = gridfs_download_raw(bucket, id_doc_json, ilen, &len);
    if (!buf) return NULL;
    char *hex = encode_hex_upper(buf, len);
    free(buf);
    return hex;
}

typedef struct {
    uint8_t *data;
    int64_t len;
    int owns_data;
} AvantMongoBytes;

void *avant_mongo_gridfs_download_bytes(void *bucket, const char *id_doc_json, int64_t ilen) {
    size_t len = 0;
    uint8_t *buf = gridfs_download_raw(bucket, id_doc_json, ilen, &len);
    if (!buf) return NULL;
    AvantMongoBytes *ab = (AvantMongoBytes *)malloc(sizeof(AvantMongoBytes));
    if (!ab) {
        free(buf);
        set_err("out of memory");
        return NULL;
    }
    ab->data = buf;
    ab->len = (int64_t)len;
    ab->owns_data = 1;
    return ab;
}

const uint8_t *avant_mongo_bytes_ptr(void *b) {
    return b ? ((AvantMongoBytes *)b)->data : (const uint8_t *)"";
}

int64_t avant_mongo_bytes_len(void *b) {
    return b ? ((AvantMongoBytes *)b)->len : 0;
}

void avant_mongo_bytes_free(void *b) {
    if (!b) return;
    AvantMongoBytes *ab = (AvantMongoBytes *)b;
    if (ab->owns_data) free(ab->data);
    free(ab);
}

int32_t avant_mongo_gridfs_delete(void *bucket, const char *id_doc_json, int64_t ilen) {
    if (!bucket) { set_err("bucket closed"); return -1; }
    bson_t *id_doc = parse_json_req(id_doc_json, ilen);
    if (!id_doc) return -1;
    bson_iter_t it;
    if (!bson_iter_init_find(&it, id_doc, "_id")) {
        bson_destroy(id_doc);
        set_err("delete_by_id expects {\"_id\": ...}");
        return -1;
    }
    const bson_value_t *val = bson_iter_value(&it);
    if (bson_val_has_query_op(val)) {
        bson_destroy(id_doc);
        set_err("FileNotFound: query operator in file id");
        return -1;
    }
    bson_error_t err;
    bool ok = mongoc_gridfs_bucket_delete_by_id(((AvantMongoGridFS *)bucket)->bucket, val, &err);
    bson_destroy(id_doc);
    if (!ok) {
        set_bson_err(&err, NULL);
        return -1;
    }
    return 0;
}

char *avant_mongo_gridfs_find(void *bucket, const char *filter_json, int64_t flen, const char *opts_json, int64_t olen) {
    if (!bucket) { set_err("bucket closed"); return NULL; }
    AvantMongoGridFS *gfs = (AvantMongoGridFS *)bucket;
    bson_t *filter = parse_json_req(filter_json, flen);
    if (!filter) return NULL;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, gfs->owner, &sess_slot, &oerr);
    if (oerr) { bson_destroy(filter); return NULL; }
    mongoc_cursor_t *cursor = mongoc_gridfs_bucket_find(gfs->bucket, filter, opts);
    bson_destroy(filter);
    if (opts) bson_destroy(opts);
    char *out = drain_cursor_json_array(cursor);
    mongoc_cursor_destroy(cursor);
    release_session_slot(sess_slot);
    return out;
}

/* ==================== MongoDB 8.0 Client BulkWrite ==================== */

char *avant_mongo_client_bulk_write(void *handle, const char *wrapped_json, int64_t wlen, const char *opts_json, int64_t olen) {
    /* wrapped_json: {"models": [ {"insertOne": {"namespace": "db.c", "document": {...}}}, ... ]} */
    if (!handle) { set_err("client closed"); return NULL; }
    AvantMongoClient *ac = (AvantMongoClient *)handle;
    bson_t *wrap = parse_json_req(wrapped_json, wlen);
    if (!wrap) return NULL;
    mongoc_client_session_t *bw_sess = NULL;
    int bw_sess_slot = 0;
    bson_t *opts_doc = NULL;
    if (opts_json && olen > 0) {
        opts_doc = parse_json_req(opts_json, olen);
        if (!opts_doc) { bson_destroy(wrap); return NULL; }
        bson_iter_t si;
        if (bson_iter_init_find(&si, opts_doc, "$sessionId")) {
            if (!BSON_ITER_HOLDS_INT(&si)) {
                bson_destroy(opts_doc);
                bson_destroy(wrap);
                set_err("invalid $sessionId");
                return NULL;
            }
            bw_sess = acquire_session(bson_iter_as_int64(&si), ac, &bw_sess_slot);
            if (!bw_sess) {
                bson_destroy(opts_doc);
                bson_destroy(wrap);
                set_err("invalid, closed, or foreign session");
                return NULL;
            }
        }
    }

    mongoc_bulkwrite_t *bw = mongoc_client_bulkwrite_new(ac->client);
    if (bw_sess) mongoc_bulkwrite_set_session(bw, bw_sess);
    mongoc_bulkwriteopts_t *bwopts = mongoc_bulkwriteopts_new();
    if (opts_doc) {
        bson_iter_t oi;
        if (bson_iter_init(&oi, opts_doc)) {
            while (bson_iter_next(&oi)) {
                const char *k = bson_iter_key(&oi);
                if (strcmp(k, "ordered") == 0 && BSON_ITER_HOLDS_BOOL(&oi)) {
                    mongoc_bulkwriteopts_set_ordered(bwopts, bson_iter_bool(&oi));
                } else if (strcmp(k, "bypassDocumentValidation") == 0 && BSON_ITER_HOLDS_BOOL(&oi)) {
                    mongoc_bulkwriteopts_set_bypassdocumentvalidation(bwopts, bson_iter_bool(&oi));
                } else if (strcmp(k, "verboseResults") == 0 && BSON_ITER_HOLDS_BOOL(&oi)) {
                    mongoc_bulkwriteopts_set_verboseresults(bwopts, bson_iter_bool(&oi));
                } else if (strcmp(k, "let") == 0 && BSON_ITER_HOLDS_DOCUMENT(&oi)) {
                    const uint8_t *d; uint32_t dl; bson_iter_document(&oi, &dl, &d);
                    bson_t ldoc; bson_init_static(&ldoc, d, dl);
                    mongoc_bulkwriteopts_set_let(bwopts, &ldoc);
                } else if (strcmp(k, "comment") == 0) {
                    mongoc_bulkwriteopts_set_comment(bwopts, bson_iter_value(&oi));
                } else if (strcmp(k, "writeConcern") == 0) {
                    mongoc_write_concern_t *wc = parse_write_concern_bson(&oi);
                    if (!wc) {
                        bson_destroy(opts_doc);
                        mongoc_bulkwriteopts_destroy(bwopts);
                        mongoc_bulkwrite_destroy(bw);
                        release_session_slot(bw_sess_slot);
                        bson_destroy(wrap);
                        return NULL;
                    }
                    mongoc_bulkwriteopts_set_writeconcern(bwopts, wc);
                    mongoc_write_concern_destroy(wc);
                }
            }
        }
        bson_destroy(opts_doc);
    }

    bson_iter_t it, arr;
    if (!bson_iter_init_find(&it, wrap, "models") || !BSON_ITER_HOLDS_ARRAY(&it) || !bson_iter_recurse(&it, &arr)) {
        mongoc_bulkwriteopts_destroy(bwopts);
        mongoc_bulkwrite_destroy(bw);
    release_session_slot(bw_sess_slot);
        bson_destroy(wrap);
        set_err("client_bulk_write expects {\"models\": [...]}");
        return NULL;
    }

    bson_error_t err;
    while (bson_iter_next(&arr)) {
        if (!BSON_ITER_HOLDS_DOCUMENT(&arr)) {
            mongoc_bulkwriteopts_destroy(bwopts);
            mongoc_bulkwrite_destroy(bw);
            release_session_slot(bw_sess_slot);
            bson_destroy(wrap);
            set_err("clientBulkWrite model must be an object");
            return NULL;
        }
        bson_iter_t mi;
        if (!bson_iter_recurse(&arr, &mi) || !bson_iter_next(&mi) || !BSON_ITER_HOLDS_DOCUMENT(&mi)) {
            mongoc_bulkwriteopts_destroy(bwopts);
            mongoc_bulkwrite_destroy(bw);
            release_session_slot(bw_sess_slot);
            bson_destroy(wrap);
            set_err("clientBulkWrite model must contain an operation object");
            return NULL;
        }
        const char *op = bson_iter_key(&mi);
        const uint8_t *mdata; uint32_t mlen;
        bson_iter_document(&mi, &mlen, &mdata);
        bson_t mdoc; bson_init_static(&mdoc, mdata, mlen);

        bson_iter_t nsi;
        if (!bson_iter_init_find(&nsi, &mdoc, "namespace") || !BSON_ITER_HOLDS_UTF8(&nsi)) {
            mongoc_bulkwriteopts_destroy(bwopts);
            mongoc_bulkwrite_destroy(bw);
            release_session_slot(bw_sess_slot);
            bson_destroy(wrap);
            set_err("clientBulkWrite model missing namespace");
            return NULL;
        }
        const char *ns = bson_iter_utf8(&nsi, NULL);
        bool ok = true;

        if (strcmp(op, "insertOne") == 0) {
            bson_iter_t di;
            if (!bson_iter_init_find(&di, &mdoc, "document") || !BSON_ITER_HOLDS_DOCUMENT(&di)) {
                mongoc_bulkwriteopts_destroy(bwopts);
                mongoc_bulkwrite_destroy(bw);
                release_session_slot(bw_sess_slot);
                bson_destroy(wrap);
                set_err("clientBulkWrite insertOne requires document object");
                return NULL;
            }
            const uint8_t *d; uint32_t dl; bson_iter_document(&di, &dl, &d);
            bson_t doc; bson_init_static(&doc, d, dl);
            ok = mongoc_bulkwrite_append_insertone(bw, ns, &doc, NULL, &err);
        } else if (strcmp(op, "updateOne") == 0 || strcmp(op, "updateMany") == 0) {
            bool has_filter = false, has_upd = false;
            bson_t filter = BSON_INITIALIZER, upd = BSON_INITIALIZER;
            bson_iter_t fi;
            if (bson_iter_init_find(&fi, &mdoc, "replacement")) {
                bson_destroy(&filter); bson_destroy(&upd);
                mongoc_bulkwriteopts_destroy(bwopts);
                mongoc_bulkwrite_destroy(bw);
                release_session_slot(bw_sess_slot);
                bson_destroy(wrap);
                set_err("clientBulkWrite update operation does not accept replacement");
                return NULL;
            }
            if (bson_iter_init_find(&fi, &mdoc, "filter") && BSON_ITER_HOLDS_DOCUMENT(&fi)) {
                const uint8_t *d; uint32_t dl; bson_iter_document(&fi, &dl, &d);
                bson_destroy(&filter); bson_init_static(&filter, d, dl);
                has_filter = true;
            }
            if (!has_filter) {
                bson_destroy(&filter); bson_destroy(&upd);
                mongoc_bulkwriteopts_destroy(bwopts);
                mongoc_bulkwrite_destroy(bw);
                release_session_slot(bw_sess_slot);
                bson_destroy(wrap);
                set_err("clientBulkWrite update operation requires filter document");
                return NULL;
            }
            if (bson_iter_init_find(&fi, &mdoc, "update") && (BSON_ITER_HOLDS_DOCUMENT(&fi) || BSON_ITER_HOLDS_ARRAY(&fi))) {
                const uint8_t *d; uint32_t dl;
                if (BSON_ITER_HOLDS_ARRAY(&fi)) bson_iter_array(&fi, &dl, &d);
                else bson_iter_document(&fi, &dl, &d);
                bson_destroy(&upd); bson_init_static(&upd, d, dl);
                has_upd = true;
            }
            if (!has_upd) {
                bson_destroy(&filter); bson_destroy(&upd);
                mongoc_bulkwriteopts_destroy(bwopts);
                mongoc_bulkwrite_destroy(bw);
                release_session_slot(bw_sess_slot);
                bson_destroy(wrap);
                set_err("clientBulkWrite update operation requires update document or array");
                return NULL;
            }
            if (strcmp(op, "updateOne") == 0) {
                mongoc_bulkwrite_updateoneopts_t *uo = mongoc_bulkwrite_updateoneopts_new();
                if (bson_iter_init_find(&fi, &mdoc, "upsert") && BSON_ITER_HOLDS_BOOL(&fi)) mongoc_bulkwrite_updateoneopts_set_upsert(uo, bson_iter_bool(&fi));
                if (bson_iter_init_find(&fi, &mdoc, "collation") && BSON_ITER_HOLDS_DOCUMENT(&fi)) {
                    const uint8_t *d; uint32_t dl; bson_iter_document(&fi, &dl, &d);
                    bson_t col; bson_init_static(&col, d, dl);
                    mongoc_bulkwrite_updateoneopts_set_collation(uo, &col);
                }
                if (bson_iter_init_find(&fi, &mdoc, "hint")) mongoc_bulkwrite_updateoneopts_set_hint(uo, bson_iter_value(&fi));
                if (bson_iter_init_find(&fi, &mdoc, "arrayFilters") && BSON_ITER_HOLDS_ARRAY(&fi)) {
                    const uint8_t *d; uint32_t dl; bson_iter_array(&fi, &dl, &d);
                    bson_t af; bson_init_static(&af, d, dl);
                    mongoc_bulkwrite_updateoneopts_set_arrayfilters(uo, &af);
                }
                if (bson_iter_init_find(&fi, &mdoc, "sort") && BSON_ITER_HOLDS_DOCUMENT(&fi)) {
                    const uint8_t *d; uint32_t dl; bson_iter_document(&fi, &dl, &d);
                    bson_t so; bson_init_static(&so, d, dl);
                    mongoc_bulkwrite_updateoneopts_set_sort(uo, &so);
                }
                ok = mongoc_bulkwrite_append_updateone(bw, ns, &filter, &upd, uo, &err);
                mongoc_bulkwrite_updateoneopts_destroy(uo);
            } else {
                mongoc_bulkwrite_updatemanyopts_t *uo = mongoc_bulkwrite_updatemanyopts_new();
                if (bson_iter_init_find(&fi, &mdoc, "upsert") && BSON_ITER_HOLDS_BOOL(&fi)) mongoc_bulkwrite_updatemanyopts_set_upsert(uo, bson_iter_bool(&fi));
                if (bson_iter_init_find(&fi, &mdoc, "collation") && BSON_ITER_HOLDS_DOCUMENT(&fi)) {
                    const uint8_t *d; uint32_t dl; bson_iter_document(&fi, &dl, &d);
                    bson_t col; bson_init_static(&col, d, dl);
                    mongoc_bulkwrite_updatemanyopts_set_collation(uo, &col);
                }
                if (bson_iter_init_find(&fi, &mdoc, "hint")) mongoc_bulkwrite_updatemanyopts_set_hint(uo, bson_iter_value(&fi));
                if (bson_iter_init_find(&fi, &mdoc, "arrayFilters") && BSON_ITER_HOLDS_ARRAY(&fi)) {
                    const uint8_t *d; uint32_t dl; bson_iter_array(&fi, &dl, &d);
                    bson_t af; bson_init_static(&af, d, dl);
                    mongoc_bulkwrite_updatemanyopts_set_arrayfilters(uo, &af);
                }
                ok = mongoc_bulkwrite_append_updatemany(bw, ns, &filter, &upd, uo, &err);
                mongoc_bulkwrite_updatemanyopts_destroy(uo);
            }
            bson_destroy(&filter);
            bson_destroy(&upd);
        } else if (strcmp(op, "replaceOne") == 0) {
            bool has_filter = false, has_rep = false;
            bson_t filter = BSON_INITIALIZER, rep = BSON_INITIALIZER;
            bson_iter_t fi;
            if (bson_iter_init_find(&fi, &mdoc, "update")) {
                bson_destroy(&filter); bson_destroy(&rep);
                mongoc_bulkwriteopts_destroy(bwopts);
                mongoc_bulkwrite_destroy(bw);
                release_session_slot(bw_sess_slot);
                bson_destroy(wrap);
                set_err("clientBulkWrite replaceOne does not accept update");
                return NULL;
            }
            if (bson_iter_init_find(&fi, &mdoc, "filter") && BSON_ITER_HOLDS_DOCUMENT(&fi)) {
                const uint8_t *d; uint32_t dl; bson_iter_document(&fi, &dl, &d);
                bson_destroy(&filter); bson_init_static(&filter, d, dl);
                has_filter = true;
            }
            if (!has_filter) {
                bson_destroy(&filter); bson_destroy(&rep);
                mongoc_bulkwriteopts_destroy(bwopts);
                mongoc_bulkwrite_destroy(bw);
                release_session_slot(bw_sess_slot);
                bson_destroy(wrap);
                set_err("clientBulkWrite replaceOne requires filter document");
                return NULL;
            }
            if (bson_iter_init_find(&fi, &mdoc, "replacement") && BSON_ITER_HOLDS_DOCUMENT(&fi)) {
                const uint8_t *d; uint32_t dl; bson_iter_document(&fi, &dl, &d);
                bson_destroy(&rep); bson_init_static(&rep, d, dl);
                has_rep = true;
            }
            if (!has_rep) {
                bson_destroy(&filter); bson_destroy(&rep);
                mongoc_bulkwriteopts_destroy(bwopts);
                mongoc_bulkwrite_destroy(bw);
                release_session_slot(bw_sess_slot);
                bson_destroy(wrap);
                set_err("clientBulkWrite replaceOne requires replacement document");
                return NULL;
            }
            mongoc_bulkwrite_replaceoneopts_t *ro = mongoc_bulkwrite_replaceoneopts_new();
            if (bson_iter_init_find(&fi, &mdoc, "upsert") && BSON_ITER_HOLDS_BOOL(&fi)) mongoc_bulkwrite_replaceoneopts_set_upsert(ro, bson_iter_bool(&fi));
            if (bson_iter_init_find(&fi, &mdoc, "collation") && BSON_ITER_HOLDS_DOCUMENT(&fi)) {
                const uint8_t *d; uint32_t dl; bson_iter_document(&fi, &dl, &d);
                bson_t col; bson_init_static(&col, d, dl);
                mongoc_bulkwrite_replaceoneopts_set_collation(ro, &col);
            }
            if (bson_iter_init_find(&fi, &mdoc, "hint")) mongoc_bulkwrite_replaceoneopts_set_hint(ro, bson_iter_value(&fi));
            if (bson_iter_init_find(&fi, &mdoc, "sort") && BSON_ITER_HOLDS_DOCUMENT(&fi)) {
                const uint8_t *d; uint32_t dl; bson_iter_document(&fi, &dl, &d);
                bson_t so; bson_init_static(&so, d, dl);
                mongoc_bulkwrite_replaceoneopts_set_sort(ro, &so);
            }
            ok = mongoc_bulkwrite_append_replaceone(bw, ns, &filter, &rep, ro, &err);
            mongoc_bulkwrite_replaceoneopts_destroy(ro);
            bson_destroy(&filter);
            bson_destroy(&rep);
        } else if (strcmp(op, "deleteOne") == 0 || strcmp(op, "deleteMany") == 0) {
            bool has_filter = false;
            bson_t filter = BSON_INITIALIZER;
            bson_iter_t fi;
            if (bson_iter_init_find(&fi, &mdoc, "filter") && BSON_ITER_HOLDS_DOCUMENT(&fi)) {
                const uint8_t *d; uint32_t dl; bson_iter_document(&fi, &dl, &d);
                bson_destroy(&filter); bson_init_static(&filter, d, dl);
                has_filter = true;
            }
            if (!has_filter) {
                bson_destroy(&filter);
                mongoc_bulkwriteopts_destroy(bwopts);
                mongoc_bulkwrite_destroy(bw);
                release_session_slot(bw_sess_slot);
                bson_destroy(wrap);
                set_err("clientBulkWrite delete operation requires filter document");
                return NULL;
            }
            if (strcmp(op, "deleteOne") == 0) {
                mongoc_bulkwrite_deleteoneopts_t *do1 = mongoc_bulkwrite_deleteoneopts_new();
                if (bson_iter_init_find(&fi, &mdoc, "collation") && BSON_ITER_HOLDS_DOCUMENT(&fi)) {
                    const uint8_t *d; uint32_t dl; bson_iter_document(&fi, &dl, &d);
                    bson_t col; bson_init_static(&col, d, dl);
                    mongoc_bulkwrite_deleteoneopts_set_collation(do1, &col);
                }
                if (bson_iter_init_find(&fi, &mdoc, "hint")) mongoc_bulkwrite_deleteoneopts_set_hint(do1, bson_iter_value(&fi));
                ok = mongoc_bulkwrite_append_deleteone(bw, ns, &filter, do1, &err);
                mongoc_bulkwrite_deleteoneopts_destroy(do1);
            } else {
                mongoc_bulkwrite_deletemanyopts_t *dom = mongoc_bulkwrite_deletemanyopts_new();
                if (bson_iter_init_find(&fi, &mdoc, "collation") && BSON_ITER_HOLDS_DOCUMENT(&fi)) {
                    const uint8_t *d; uint32_t dl; bson_iter_document(&fi, &dl, &d);
                    bson_t col; bson_init_static(&col, d, dl);
                    mongoc_bulkwrite_deletemanyopts_set_collation(dom, &col);
                }
                if (bson_iter_init_find(&fi, &mdoc, "hint")) mongoc_bulkwrite_deletemanyopts_set_hint(dom, bson_iter_value(&fi));
                ok = mongoc_bulkwrite_append_deletemany(bw, ns, &filter, dom, &err);
                mongoc_bulkwrite_deletemanyopts_destroy(dom);
            }
            bson_destroy(&filter);
        } else {
            mongoc_bulkwriteopts_destroy(bwopts);
            mongoc_bulkwrite_destroy(bw);
            release_session_slot(bw_sess_slot);
            bson_destroy(wrap);
            set_err("unknown clientBulkWrite operation");
            return NULL;
        }
        if (!ok) {
            mongoc_bulkwriteopts_destroy(bwopts);
            mongoc_bulkwrite_destroy(bw);
    release_session_slot(bw_sess_slot);
            bson_destroy(wrap);
            set_err(err.message);
            return NULL;
        }
    }
    bson_destroy(wrap);

    mongoc_bulkwritereturn_t ret = mongoc_bulkwrite_execute(bw, bwopts);
    mongoc_bulkwriteopts_destroy(bwopts);
    mongoc_bulkwrite_destroy(bw);
    release_session_slot(bw_sess_slot);

    if (ret.exc) {
        bson_error_t be;
        const bson_t *er = mongoc_bulkwriteexception_errorreply(ret.exc);
        if (mongoc_bulkwriteexception_error(ret.exc, &be)) {
            set_bson_err(&be, er);
        } else {
            set_err("clientBulkWrite exception");
            set_last_reply_bson(er);
        }
        mongoc_bulkwriteexception_destroy(ret.exc);
        if (ret.res) mongoc_bulkwriteresult_destroy(ret.res);
        return NULL;
    }

    bson_t out;
    bson_init(&out);
    if (ret.res) {
        BSON_APPEND_BOOL(&out, "acknowledged", true);
        BSON_APPEND_INT64(&out, "insertedCount", mongoc_bulkwriteresult_insertedcount(ret.res));
        BSON_APPEND_INT64(&out, "upsertedCount", mongoc_bulkwriteresult_upsertedcount(ret.res));
        BSON_APPEND_INT64(&out, "matchedCount", mongoc_bulkwriteresult_matchedcount(ret.res));
        BSON_APPEND_INT64(&out, "modifiedCount", mongoc_bulkwriteresult_modifiedcount(ret.res));
        BSON_APPEND_INT64(&out, "deletedCount", mongoc_bulkwriteresult_deletedcount(ret.res));
        const bson_t *ir = mongoc_bulkwriteresult_insertresults(ret.res);
        if (ir) BSON_APPEND_DOCUMENT(&out, "insertResults", ir);
        const bson_t *ur = mongoc_bulkwriteresult_updateresults(ret.res);
        if (ur) BSON_APPEND_DOCUMENT(&out, "updateResults", ur);
        const bson_t *dr = mongoc_bulkwriteresult_deleteresults(ret.res);
        if (dr) BSON_APPEND_DOCUMENT(&out, "deleteResults", dr);
        mongoc_bulkwriteresult_destroy(ret.res);
    } else {
        BSON_APPEND_BOOL(&out, "acknowledged", false);
    }
    char *j = bson_as_canonical_extended_json(&out, NULL);
    bson_destroy(&out);
    return j;
}


/* ---- Server API (Versioned API v1) ---- */

int32_t avant_mongo_client_set_server_api(void *handle, const char *version, int32_t strict, int32_t deprecation_errors) {
    if (!handle) {
        set_err("client closed");
        return -1;
    }
    AvantMongoClient *ac = (AvantMongoClient *)handle;
    mongoc_server_api_version_t ver;
    if (!version || !mongoc_server_api_version_from_string(version, &ver)) {
        set_err("unsupported server API version");
        return -1;
    }
    mongoc_server_api_t *api = mongoc_server_api_new(ver);
    if (!api) {
        set_err("failed to allocate server API");
        return -1;
    }
    if (strict) mongoc_server_api_strict(api, true);
    if (deprecation_errors) mongoc_server_api_deprecation_errors(api, true);
    bson_error_t err;
    bool ok = mongoc_client_set_server_api(ac->client, api, &err);
    mongoc_server_api_destroy(api);
    if (!ok) {
        set_bson_err(&err, NULL);
        return -1;
    }
    return 0;
}

/* ---- Collection & Index Management ---- */

int32_t avant_mongo_create_collection(void *handle, const char *db, const char *coll, const char *opts_json, int64_t olen) {
    if (!handle) {
        set_err("client closed");
        return -1;
    }
    if (!db || !coll) {
        set_err("invalid database or collection name");
        return -1;
    }
    AvantMongoClient *ac = (AvantMongoClient *)handle;
    int had_err = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, ac, &sess_slot, &had_err);
    if (had_err) return -1;
    mongoc_database_t *database = mongoc_client_get_database(ac->client, db);
    bson_error_t err;
    mongoc_collection_t *c = mongoc_database_create_collection(database, coll, opts, &err);
    if (opts) bson_destroy(opts);
    mongoc_database_destroy(database);
    release_session_slot(sess_slot);
    if (!c) {
        set_bson_err(&err, NULL);
        return -1;
    }
    mongoc_collection_destroy(c);
    return 0;
}

char *avant_mongo_list_collection_names(void *handle, const char *db, const char *opts_json, int64_t olen) {
    if (!handle) {
        set_err("client closed");
        return NULL;
    }
    if (!db) {
        set_err("invalid database name");
        return NULL;
    }
    AvantMongoClient *ac = (AvantMongoClient *)handle;
    int had_err = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, ac, &sess_slot, &had_err);
    if (had_err) return NULL;
    mongoc_database_t *database = mongoc_client_get_database(ac->client, db);
    bson_error_t err;
    char **names = mongoc_database_get_collection_names_with_opts(database, opts, &err);
    if (opts) bson_destroy(opts);
    mongoc_database_destroy(database);
    release_session_slot(sess_slot);
    if (!names) {
        set_bson_err(&err, NULL);
        return NULL;
    }
    bson_t out, arr;
    bson_init(&out);
    BSON_APPEND_ARRAY_BEGIN(&out, "names", &arr);
    char idx_buf[16];
    for (int i = 0; names[i] != NULL; i++) {
        snprintf(idx_buf, sizeof(idx_buf), "%d", i);
        BSON_APPEND_UTF8(&arr, idx_buf, names[i]);
    }
    bson_append_array_end(&out, &arr);
    bson_strfreev(names);
    char *j = bson_as_canonical_extended_json(&out, NULL);
    bson_destroy(&out);
    if (!j) set_err("failed to encode BSON as JSON");
    return j;
}

char *avant_mongo_list_collections(void *handle, const char *db, const char *opts_json, int64_t olen) {
    if (!handle) {
        set_err("client closed");
        return NULL;
    }
    if (!db) {
        set_err("invalid database name");
        return NULL;
    }
    AvantMongoClient *ac = (AvantMongoClient *)handle;
    int had_err = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, ac, &sess_slot, &had_err);
    if (had_err) return NULL;
    mongoc_database_t *database = mongoc_client_get_database(ac->client, db);
    mongoc_cursor_t *cur = mongoc_database_find_collections_with_opts(database, opts);
    if (opts) bson_destroy(opts);
    bson_t out, arr;
    bson_init(&out);
    BSON_APPEND_ARRAY_BEGIN(&out, "documents", &arr);
    const bson_t *doc = NULL;
    char idx_buf[16];
    int i = 0;
    while (mongoc_cursor_next(cur, &doc)) {
        snprintf(idx_buf, sizeof(idx_buf), "%d", i++);
        BSON_APPEND_DOCUMENT(&arr, idx_buf, doc);
    }
    bson_append_array_end(&out, &arr);
    bson_error_t err;
    const bson_t *err_doc = NULL;
    if (mongoc_cursor_error_document(cur, &err, &err_doc)) {
        set_bson_err(&err, err_doc);
        mongoc_cursor_destroy(cur);
        mongoc_database_destroy(database);
        release_session_slot(sess_slot);
        bson_destroy(&out);
        return NULL;
    }
    mongoc_cursor_destroy(cur);
    mongoc_database_destroy(database);
    release_session_slot(sess_slot);
    char *j = bson_as_canonical_extended_json(&out, NULL);
    bson_destroy(&out);
    if (!j) set_err("failed to encode BSON as JSON");
    return j;
}

char *avant_mongo_create_index(void *coll, const char *keys_json, int64_t klen, const char *opts_json, int64_t olen) {
    if (!coll) {
        set_err("collection closed");
        return NULL;
    }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t *keys = parse_json_req(keys_json, klen);
    if (!keys) return NULL;
    int had_err = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, col->owner, &sess_slot, &had_err);
    if (had_err) {
        bson_destroy(keys);
        return NULL;
    }
    bson_t *cmd_opts = NULL;
    bson_t *idx_opts = NULL;
    if (opts) {
        cmd_opts = bson_new();
        idx_opts = bson_new();
        bson_iter_t it;
        if (bson_iter_init(&it, opts)) {
            while (bson_iter_next(&it)) {
                const char *k = bson_iter_key(&it);
                if (strcmp(k, "sessionId") == 0 || strcmp(k, "writeConcern") == 0 || strcmp(k, "commitQuorum") == 0) {
                    bson_append_iter(cmd_opts, k, -1, &it);
                } else {
                    bson_append_iter(idx_opts, k, -1, &it);
                }
            }
        }
        bson_destroy(opts);
    }
    mongoc_index_model_t *model = mongoc_index_model_new(keys, idx_opts);
    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_collection_create_indexes_with_opts(
        col->coll, &model, 1, cmd_opts, &reply, &err);
    mongoc_index_model_destroy(model);
    bson_destroy(keys);
    if (cmd_opts) bson_destroy(cmd_opts);
    if (idx_opts) bson_destroy(idx_opts);
    release_session_slot(sess_slot);
    if (!ok) {
        set_last_reply_bson(&reply);
        set_bson_err(&err, &reply);
        bson_destroy(&reply);
        return NULL;
    }
    char *j = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return j;
}

int32_t avant_mongo_drop_index(void *coll, const char *name, const char *opts_json, int64_t olen) {
    if (!coll) {
        set_err("collection closed");
        return -1;
    }
    if (!name) {
        set_err("invalid index name");
        return -1;
    }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    int had_err = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, col->owner, &sess_slot, &had_err);
    if (had_err) return -1;
    bson_error_t err;
    bool ok = mongoc_collection_drop_index_with_opts(col->coll, name, opts, &err);
    if (opts) bson_destroy(opts);
    release_session_slot(sess_slot);
    if (!ok) {
        set_bson_err(&err, NULL);
        return -1;
    }
    return 0;
}

char *avant_mongo_list_indexes(void *coll, const char *opts_json, int64_t olen) {
    if (!coll) {
        set_err("collection closed");
        return NULL;
    }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    int had_err = 0, sess_slot = 0;
    bson_t *opts = parse_json_opt_for(opts_json, olen, col->owner, &sess_slot, &had_err);
    if (had_err) return NULL;
    mongoc_cursor_t *cur = mongoc_collection_find_indexes_with_opts(col->coll, opts);
    if (opts) bson_destroy(opts);
    bson_t out, arr;
    bson_init(&out);
    BSON_APPEND_ARRAY_BEGIN(&out, "documents", &arr);
    const bson_t *doc = NULL;
    char idx_buf[16];
    int i = 0;
    while (mongoc_cursor_next(cur, &doc)) {
        snprintf(idx_buf, sizeof(idx_buf), "%d", i++);
        BSON_APPEND_DOCUMENT(&arr, idx_buf, doc);
    }
    bson_append_array_end(&out, &arr);
    bson_error_t err;
    const bson_t *err_doc = NULL;
    if (mongoc_cursor_error_document(cur, &err, &err_doc)) {
        set_bson_err(&err, err_doc);
        mongoc_cursor_destroy(cur);
        release_session_slot(sess_slot);
        bson_destroy(&out);
        return NULL;
    }
    mongoc_cursor_destroy(cur);
    release_session_slot(sess_slot);
    char *j = bson_as_canonical_extended_json(&out, NULL);
    bson_destroy(&out);
    if (!j) set_err("failed to encode BSON as JSON");
    return j;
}

/* ---- Explicit Client-Side Field Level Encryption (CSFLE via libmongocrypt) ---- */

static bool extract_value_field(const bson_t *doc, const char *field, bson_value_t *out) {
    bson_iter_t it;
    if (!bson_iter_init_find(&it, doc, field)) return false;
    bson_value_copy(bson_iter_value(&it), out);
    return true;
}

static char *wrap_bson_value_json(const bson_value_t *val) {
    bson_t out;
    bson_init(&out);
    bson_append_value(&out, "v", 1, val);
    char *j = bson_as_canonical_extended_json(&out, NULL);
    bson_destroy(&out);
    return j;
}

void *avant_mongo_ce_new(void *kv_client_handle, const char *kv_db, const char *kv_coll, const char *kms_json, int64_t klen) {
    ensure_init();
    if (!kv_client_handle) {
        set_err("keyvault client closed");
        return NULL;
    }
    if (!kv_db || !kv_coll) {
        set_err("invalid key vault namespace");
        return NULL;
    }
    bson_t *kms = parse_json_req(kms_json, klen);
    if (!kms) return NULL;
    AvantMongoClient *ac = (AvantMongoClient *)kv_client_handle;
    mongoc_client_encryption_opts_t *opts = mongoc_client_encryption_opts_new();
    mongoc_client_encryption_opts_set_keyvault_client(opts, ac->client);
    mongoc_client_encryption_opts_set_keyvault_namespace(opts, kv_db, kv_coll);
    mongoc_client_encryption_opts_set_kms_providers(opts, kms);
    bson_destroy(kms);
    bson_error_t err;
    mongoc_client_encryption_t *ce = mongoc_client_encryption_new(opts, &err);
    mongoc_client_encryption_opts_destroy(opts);
    if (!ce) {
        set_bson_err(&err, NULL);
        return NULL;
    }
    AvantMongoCE *ace = (AvantMongoCE *)malloc(sizeof(AvantMongoCE));
    if (!ace) {
        mongoc_client_encryption_destroy(ce);
        set_err("out of memory");
        return NULL;
    }
    client_retain(ac);
    ace->ce = ce;
    ace->owner = ac;
    return ace;
}

void avant_mongo_ce_destroy(void *ce) {
    if (!ce) return;
    AvantMongoCE *ace = (AvantMongoCE *)ce;
    mongoc_client_encryption_destroy(ace->ce);
    client_release(ace->owner);
    free(ace);
}

char *avant_mongo_ce_create_datakey(void *ce, const char *kms_provider, const char *opts_json, int64_t olen) {
    if (!ce) {
        set_err("client encryption closed");
        return NULL;
    }
    if (!kms_provider) {
        set_err("invalid KMS provider");
        return NULL;
    }
    int had_err = 0;
    bson_t *opts_doc = parse_json_opt(opts_json, olen, &had_err);
    if (had_err) return NULL;
    mongoc_client_encryption_datakey_opts_t *dkopts = mongoc_client_encryption_datakey_opts_new();
    char **alt_names = NULL;
    uint32_t alt_count = 0;
    if (opts_doc) {
        bson_iter_t it;
        if (bson_iter_init_find(&it, opts_doc, "masterKey") && BSON_ITER_HOLDS_DOCUMENT(&it)) {
            const uint8_t *d; uint32_t dl; bson_iter_document(&it, &dl, &d);
            bson_t mk; bson_init_static(&mk, d, dl);
            mongoc_client_encryption_datakey_opts_set_masterkey(dkopts, &mk);
        }
        if (bson_iter_init_find(&it, opts_doc, "keyAltNames") && BSON_ITER_HOLDS_ARRAY(&it)) {
            bson_iter_t sub;
            if (bson_iter_recurse(&it, &sub)) {
                while (bson_iter_next(&sub)) {
                    if (BSON_ITER_HOLDS_UTF8(&sub)) alt_count++;
                }
            }
            if (alt_count > 0) {
                alt_names = (char **)calloc(alt_count, sizeof(char *));
                if (!alt_names) {
                    mongoc_client_encryption_datakey_opts_destroy(dkopts);
                    bson_destroy(opts_doc);
                    set_err("out of memory");
                    return NULL;
                }
                uint32_t idx = 0;
                if (bson_iter_recurse(&it, &sub)) {
                    while (bson_iter_next(&sub) && idx < alt_count) {
                        if (BSON_ITER_HOLDS_UTF8(&sub)) {
                            alt_names[idx++] = bson_strdup(bson_iter_utf8(&sub, NULL));
                        }
                    }
                }
                mongoc_client_encryption_datakey_opts_set_keyaltnames(dkopts, alt_names, alt_count);
            }
        }
        if (bson_iter_init_find(&it, opts_doc, "keyMaterial") && BSON_ITER_HOLDS_BINARY(&it)) {
            const uint8_t *bin; uint32_t blen; bson_subtype_t st;
            bson_iter_binary(&it, &st, &blen, &bin);
            mongoc_client_encryption_datakey_opts_set_keymaterial(dkopts, bin, blen);
        }
    }
    bson_value_t keyid = {0};
    bson_error_t err;
    bool ok = mongoc_client_encryption_create_datakey(
        ((AvantMongoCE *)ce)->ce, kms_provider, dkopts, &keyid, &err);
    mongoc_client_encryption_datakey_opts_destroy(dkopts);
    if (alt_names) {
        for (uint32_t i = 0; i < alt_count; i++) bson_free(alt_names[i]);
        free(alt_names);
    }
    if (opts_doc) bson_destroy(opts_doc);
    if (!ok) {
        set_err(err.message);
        return NULL;
    }
    char *j = wrap_bson_value_json(&keyid);
    bson_value_destroy(&keyid);
    return j;
}

char *avant_mongo_ce_get_key(void *ce, const char *keyid_doc_json, int64_t klen) {
    if (!ce) {
        set_err("client encryption closed");
        return NULL;
    }
    bson_t *doc = parse_json_req(keyid_doc_json, klen);
    if (!doc) return NULL;
    bson_value_t keyid = {0};
    if (!extract_value_field(doc, "v", &keyid)) {
        bson_destroy(doc);
        set_err("missing 'v' field in keyid doc");
        return NULL;
    }
    bson_destroy(doc);
    bson_t key_doc;
    bson_error_t err;
    bool ok = mongoc_client_encryption_get_key(((AvantMongoCE *)ce)->ce, &keyid, &key_doc, &err);
    bson_value_destroy(&keyid);
    if (!ok) {
        bson_destroy(&key_doc);
        set_err(err.message);
        return NULL;
    }
    if (bson_empty(&key_doc)) {
        bson_destroy(&key_doc);
        return bson_strdup("null");
    }
    char *j = bson_as_canonical_extended_json(&key_doc, NULL);
    bson_destroy(&key_doc);
    return j;
}

char *avant_mongo_ce_get_keys(void *ce) {
    if (!ce) {
        set_err("client encryption closed");
        return NULL;
    }
    bson_error_t err;
    mongoc_cursor_t *cur = mongoc_client_encryption_get_keys(((AvantMongoCE *)ce)->ce, &err);
    if (!cur) {
        set_err(err.message);
        return NULL;
    }
    bson_t out, arr;
    bson_init(&out);
    BSON_APPEND_ARRAY_BEGIN(&out, "documents", &arr);
    const bson_t *doc = NULL;
    char idx_buf[16];
    int i = 0;
    while (mongoc_cursor_next(cur, &doc)) {
        snprintf(idx_buf, sizeof(idx_buf), "%d", i++);
        BSON_APPEND_DOCUMENT(&arr, idx_buf, doc);
    }
    bson_append_array_end(&out, &arr);
    if (mongoc_cursor_error(cur, &err)) {
        mongoc_cursor_destroy(cur);
        bson_destroy(&out);
        set_err(err.message);
        return NULL;
    }
    mongoc_cursor_destroy(cur);
    char *j = bson_as_canonical_extended_json(&out, NULL);
    bson_destroy(&out);
    return j;
}

char *avant_mongo_ce_get_key_by_alt_name(void *ce, const char *alt_name) {
    if (!ce) {
        set_err("client encryption closed");
        return NULL;
    }
    if (!alt_name) {
        set_err("invalid alt_name");
        return NULL;
    }
    bson_t key_doc;
    bson_error_t err;
    bool ok = mongoc_client_encryption_get_key_by_alt_name(
        ((AvantMongoCE *)ce)->ce, alt_name, &key_doc, &err);
    if (!ok) {
        bson_destroy(&key_doc);
        set_bson_err(&err, NULL);
        return NULL;
    }
    if (bson_empty(&key_doc)) {
        bson_destroy(&key_doc);
        return bson_strdup("null");
    }
    char *j = bson_as_canonical_extended_json(&key_doc, NULL);
    bson_destroy(&key_doc);
    return j;
}

char *avant_mongo_ce_add_key_alt_name(void *ce, const char *keyid_doc_json, int64_t klen, const char *alt_name) {
    if (!ce) {
        set_err("client encryption closed");
        return NULL;
    }
    if (!alt_name) {
        set_err("invalid alt_name");
        return NULL;
    }
    bson_t *doc = parse_json_req(keyid_doc_json, klen);
    if (!doc) return NULL;
    bson_value_t keyid = {0};
    if (!extract_value_field(doc, "v", &keyid)) {
        bson_destroy(doc);
        set_err("missing 'v' field in keyid doc");
        return NULL;
    }
    bson_destroy(doc);
    bson_t key_doc;
    bson_error_t err;
    bool ok = mongoc_client_encryption_add_key_alt_name(
        ((AvantMongoCE *)ce)->ce, &keyid, alt_name, &key_doc, &err);
    bson_value_destroy(&keyid);
    if (!ok) {
        bson_destroy(&key_doc);
        set_err(err.message);
        return NULL;
    }
    if (bson_empty(&key_doc)) {
        bson_destroy(&key_doc);
        return bson_strdup("null");
    }
    char *j = bson_as_canonical_extended_json(&key_doc, NULL);
    bson_destroy(&key_doc);
    return j;
}

char *avant_mongo_ce_remove_key_alt_name(void *ce, const char *keyid_doc_json, int64_t klen, const char *alt_name) {
    if (!ce) {
        set_err("client encryption closed");
        return NULL;
    }
    if (!alt_name) {
        set_err("invalid alt_name");
        return NULL;
    }
    bson_t *doc = parse_json_req(keyid_doc_json, klen);
    if (!doc) return NULL;
    bson_value_t keyid = {0};
    if (!extract_value_field(doc, "v", &keyid)) {
        bson_destroy(doc);
        set_err("missing 'v' field in keyid doc");
        return NULL;
    }
    bson_destroy(doc);
    bson_t key_doc;
    bson_error_t err;
    bool ok = mongoc_client_encryption_remove_key_alt_name(
        ((AvantMongoCE *)ce)->ce, &keyid, alt_name, &key_doc, &err);
    bson_value_destroy(&keyid);
    if (!ok) {
        bson_destroy(&key_doc);
        set_err(err.message);
        return NULL;
    }
    if (bson_empty(&key_doc)) {
        bson_destroy(&key_doc);
        return bson_strdup("null");
    }
    char *j = bson_as_canonical_extended_json(&key_doc, NULL);
    bson_destroy(&key_doc);
    return j;
}

char *avant_mongo_ce_delete_key(void *ce, const char *keyid_doc_json, int64_t klen) {
    if (!ce) {
        set_err("client encryption closed");
        return NULL;
    }
    bson_t *doc = parse_json_req(keyid_doc_json, klen);
    if (!doc) return NULL;
    bson_value_t keyid = {0};
    if (!extract_value_field(doc, "v", &keyid)) {
        bson_destroy(doc);
        set_err("missing 'v' field in keyid doc");
        return NULL;
    }
    bson_destroy(doc);
    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_client_encryption_delete_key(((AvantMongoCE *)ce)->ce, &keyid, &reply, &err);
    bson_value_destroy(&keyid);
    if (!ok) {
        bson_destroy(&reply);
        set_err(err.message);
        return NULL;
    }
    char *j = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return j;
}

char *avant_mongo_ce_encrypt(void *ce, const char *val_doc_json, int64_t vlen, const char *opts_json, int64_t olen) {
    if (!ce) {
        set_err("client encryption closed");
        return NULL;
    }
    bson_t *vdoc = parse_json_req(val_doc_json, vlen);
    if (!vdoc) return NULL;
    bson_value_t val = {0};
    if (!extract_value_field(vdoc, "v", &val)) {
        bson_destroy(vdoc);
        set_err("missing 'v' field in value doc");
        return NULL;
    }
    bson_destroy(vdoc);
    bson_t *odoc = parse_json_req(opts_json, olen);
    if (!odoc) {
        bson_value_destroy(&val);
        return NULL;
    }
    mongoc_client_encryption_encrypt_opts_t *eopts = mongoc_client_encryption_encrypt_opts_new();
    bson_iter_t it;
    if (bson_iter_init_find(&it, odoc, "keyId")) {
        mongoc_client_encryption_encrypt_opts_set_keyid(eopts, bson_iter_value(&it));
    }
    if (bson_iter_init_find(&it, odoc, "keyAltName") && BSON_ITER_HOLDS_UTF8(&it)) {
        mongoc_client_encryption_encrypt_opts_set_keyaltname(eopts, bson_iter_utf8(&it, NULL));
    }
    if (bson_iter_init_find(&it, odoc, "algorithm") && BSON_ITER_HOLDS_UTF8(&it)) {
        mongoc_client_encryption_encrypt_opts_set_algorithm(eopts, bson_iter_utf8(&it, NULL));
    }
    if (bson_iter_init_find(&it, odoc, "contentionFactor") && BSON_ITER_HOLDS_INT(&it)) {
        mongoc_client_encryption_encrypt_opts_set_contention_factor(eopts, bson_iter_as_int64(&it));
    }
    if (bson_iter_init_find(&it, odoc, "queryType") && BSON_ITER_HOLDS_UTF8(&it)) {
        mongoc_client_encryption_encrypt_opts_set_query_type(eopts, bson_iter_utf8(&it, NULL));
    }
    bson_value_t ct = {0};
    bson_error_t err;
    bool ok = mongoc_client_encryption_encrypt(((AvantMongoCE *)ce)->ce, &val, eopts, &ct, &err);
    mongoc_client_encryption_encrypt_opts_destroy(eopts);
    bson_destroy(odoc);
    bson_value_destroy(&val);
    if (!ok) {
        set_err(err.message);
        return NULL;
    }
    char *j = wrap_bson_value_json(&ct);
    bson_value_destroy(&ct);
    return j;
}

char *avant_mongo_ce_decrypt(void *ce, const char *ct_doc_json, int64_t clen) {
    if (!ce) {
        set_err("client encryption closed");
        return NULL;
    }
    bson_t *cdoc = parse_json_req(ct_doc_json, clen);
    if (!cdoc) return NULL;
    bson_value_t ct = {0};
    if (!extract_value_field(cdoc, "v", &ct)) {
        bson_destroy(cdoc);
        set_err("missing 'v' field in ciphertext doc");
        return NULL;
    }
    bson_destroy(cdoc);
    bson_value_t out = {0};
    bson_error_t err;
    bool ok = mongoc_client_encryption_decrypt(((AvantMongoCE *)ce)->ce, &ct, &out, &err);
    bson_value_destroy(&ct);
    if (!ok) {
        set_err(err.message);
        return NULL;
    }
    char *j = wrap_bson_value_json(&out);
    bson_value_destroy(&out);
    return j;
}

char *avant_mongo_ce_rewrap_many_datakey(void *ce, const char *filter_json, int64_t flen, const char *opts_json, int64_t olen) {
    if (!ce) {
        set_err("client encryption closed");
        return NULL;
    }
    bson_t *filter = parse_json_req(filter_json, flen);
    if (!filter) return NULL;
    int had_err = 0;
    bson_t *odoc = parse_json_opt(opts_json, olen, &had_err);
    if (had_err) {
        bson_destroy(filter);
        return NULL;
    }
    const char *provider = NULL;
    bson_t mk_storage;
    const bson_t *master_key = NULL;
    if (odoc) {
        bson_iter_t it;
        if (bson_iter_init_find(&it, odoc, "provider") && BSON_ITER_HOLDS_UTF8(&it)) {
            provider = bson_iter_utf8(&it, NULL);
        }
        if (bson_iter_init_find(&it, odoc, "masterKey") && BSON_ITER_HOLDS_DOCUMENT(&it)) {
            const uint8_t *d; uint32_t dl; bson_iter_document(&it, &dl, &d);
            bson_init_static(&mk_storage, d, dl);
            master_key = &mk_storage;
        }
    }
    mongoc_client_encryption_rewrap_many_datakey_result_t *res =
        mongoc_client_encryption_rewrap_many_datakey_result_new();
    bson_error_t err;
    bool ok = mongoc_client_encryption_rewrap_many_datakey(
        ((AvantMongoCE *)ce)->ce, filter, provider, master_key, res, &err);
    bson_destroy(filter);
    if (odoc) bson_destroy(odoc);
    if (!ok) {
        mongoc_client_encryption_rewrap_many_datakey_result_destroy(res);
        set_err(err.message);
        return NULL;
    }
    const bson_t *bwr = mongoc_client_encryption_rewrap_many_datakey_result_get_bulk_write_result(res);
    bson_t out;
    bson_init(&out);
    if (bwr) BSON_APPEND_DOCUMENT(&out, "bulkWriteResult", bwr);
    mongoc_client_encryption_rewrap_many_datakey_result_destroy(res);
    char *j = bson_as_canonical_extended_json(&out, NULL);
    bson_destroy(&out);
    return j;
}

/* ==================== Raw BSON Bytes Fast-Path CRUD ==================== */

static char g_bson_not_found_sentinel;

int32_t avant_mongo_is_not_found_sentinel(const void *p) {
    return p == (const void *)&g_bson_not_found_sentinel ? 1 : 0;
}

static AvantMongoBytes *bytes_from_bson(const bson_t *doc) {
    if (!doc || doc->len < 5) {
        set_err("empty bson document");
        return NULL;
    }
    size_t n = (size_t)doc->len;
    if (n > SIZE_MAX - sizeof(AvantMongoBytes)) {
        set_err("out of memory");
        return NULL;
    }
    AvantMongoBytes *ab = (AvantMongoBytes *)malloc(sizeof(AvantMongoBytes) + n);
    if (!ab) {
        set_err("out of memory");
        return NULL;
    }
    ab->data = (uint8_t *)(ab + 1);
    ab->len = (int64_t)n;
    ab->owns_data = 0;
    memcpy(ab->data, bson_get_data(doc), n);
    return ab;
}

static int parse_bson_doc_static(const uint8_t *data, int64_t len, bson_t *out, int *out_allocated) {
    *out_allocated = 0;
    if (len < 0 || (!data && len > 0)) {
        set_err("invalid bson buffer");
        return 0;
    }
    if (!data || len == 0) {
        bson_init(out);
        *out_allocated = 1;
        return 1;
    }
    if (len < 5 || len > 16777216LL) {
        set_err("invalid bson document length");
        return 0;
    }
    if (!bson_init_static(out, data, (size_t)len) ||
        !bson_validate(out, BSON_VALIDATE_NONE, NULL)) {
        set_err("invalid bson document");
        return 0;
    }
    return 1;
}

static bson_t *parse_bson_opts_for(const uint8_t *data, int64_t len, AvantMongoClient *owner, int *out_sess_slot, int *had_err) {
    *had_err = 0;
    if (out_sess_slot) *out_sess_slot = 0;
    if (len < 0 || (!data && len > 0)) {
        set_err("invalid bson buffer");
        *had_err = 1;
        return NULL;
    }
    if (!data || len == 0) return NULL;
    bson_t view;
    int alloc = 0;
    if (!parse_bson_doc_static(data, len, &view, &alloc)) {
        *had_err = 1;
        return NULL;
    }
    bson_iter_t it;
    if (bson_iter_init_find(&it, &view, "$sessionId")) {
        if (!out_sess_slot || !BSON_ITER_HOLDS_INT(&it)) {
            if (alloc) bson_destroy(&view);
            set_err("invalid or unsupported $sessionId");
            *had_err = 1;
            return NULL;
        }
        int64_t sid = bson_iter_as_int64(&it);
        int slot = 0;
        mongoc_client_session_t *sess = acquire_session(sid, owner, &slot);
        if (!sess) {
            if (alloc) bson_destroy(&view);
            set_err("invalid, closed, or foreign session");
            *had_err = 1;
            return NULL;
        }
        bson_t *clean = bson_new();
        bson_iter_t ci;
        if (bson_iter_init(&ci, &view)) {
            while (bson_iter_next(&ci)) {
                if (strcmp(bson_iter_key(&ci), "$sessionId") != 0) {
                    bson_append_iter(clean, bson_iter_key(&ci), -1, &ci);
                }
            }
        }
        if (alloc) bson_destroy(&view);
        bson_error_t err;
        if (!mongoc_client_session_append(sess, clean, &err)) {
            release_session_slot(slot);
            bson_destroy(clean);
            set_bson_err(&err, NULL);
            *had_err = 1;
            return NULL;
        }
        *out_sess_slot = slot;
        return clean;
    }
    bson_t *copy = bson_copy(&view);
    if (alloc) bson_destroy(&view);
    return copy;
}

void *avant_mongo_insert_one_bson(void *coll, const uint8_t *doc_data, int64_t doc_len,
                                  const uint8_t *opts_data, int64_t opts_len) {
    if (!coll) { set_err("collection closed"); return NULL; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t doc;
    int doc_alloc = 0;
    if (!parse_bson_doc_static(doc_data, doc_len, &doc, &doc_alloc)) return NULL;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_bson_opts_for(opts_data, opts_len, col->owner, &sess_slot, &oerr);
    if (oerr) {
        if (doc_alloc) bson_destroy(&doc);
        return NULL;
    }
    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_collection_insert_one(col->coll, &doc, opts, &reply, &err);
    if (doc_alloc) bson_destroy(&doc);
    if (opts) bson_destroy(opts);
    release_session_slot(sess_slot);
    if (!ok) {
        set_last_reply_bson(&reply);
        set_bson_err(&err, &reply);
        bson_destroy(&reply);
        return NULL;
    }
    AvantMongoBytes *ab = bytes_from_bson(&reply);
    bson_destroy(&reply);
    return ab;
}

void *avant_mongo_find_bson(void *coll, const uint8_t *filter_data, int64_t filter_len,
                            const uint8_t *opts_data, int64_t opts_len) {
    if (!coll) { set_err("collection closed"); return NULL; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t filter;
    int f_alloc = 0;
    if (!parse_bson_doc_static(filter_data, filter_len, &filter, &f_alloc)) return NULL;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_bson_opts_for(opts_data, opts_len, col->owner, &sess_slot, &oerr);
    if (oerr) {
        if (f_alloc) bson_destroy(&filter);
        return NULL;
    }
    mongoc_cursor_t *cursor = mongoc_collection_find_with_opts(col->coll, &filter, opts, NULL);
    if (f_alloc) bson_destroy(&filter);
    if (opts) bson_destroy(opts);

    size_t cap = 256;
    size_t len = 0;
    uint8_t *buf = (uint8_t *)malloc(cap);
    if (!buf) {
        mongoc_cursor_destroy(cursor);
        release_session_slot(sess_slot);
        set_err("out of memory");
        return NULL;
    }
    const bson_t *doc = NULL;
    while (mongoc_cursor_next(cursor, &doc)) {
        if ((size_t)doc->len > SIZE_MAX - len) {
            free(buf);
            mongoc_cursor_destroy(cursor);
            release_session_slot(sess_slot);
            set_err("result set exceeds memory limit");
            return NULL;
        }
        size_t need = len + doc->len;
        if (need > cap) {
            while (cap < need) cap = (cap > SIZE_MAX / 2) ? need : cap * 2;
            uint8_t *nbuf = (uint8_t *)realloc(buf, cap);
            if (!nbuf) {
                free(buf);
                mongoc_cursor_destroy(cursor);
                release_session_slot(sess_slot);
                set_err("out of memory");
                return NULL;
            }
            buf = nbuf;
        }
        memcpy(buf + len, bson_get_data(doc), doc->len);
        len += doc->len;
    }
    bson_error_t err;
    const bson_t *err_doc = NULL;
    if (mongoc_cursor_error_document(cursor, &err, &err_doc)) {
        set_last_reply_bson(err_doc);
        set_bson_err(&err, err_doc);
        free(buf);
        mongoc_cursor_destroy(cursor);
        release_session_slot(sess_slot);
        return NULL;
    }
    mongoc_cursor_destroy(cursor);
    release_session_slot(sess_slot);

    AvantMongoBytes *ab = (AvantMongoBytes *)malloc(sizeof(AvantMongoBytes));
    if (!ab) {
        free(buf);
        set_err("out of memory");
        return NULL;
    }
    ab->data = buf;
    ab->len = (int64_t)len;
    ab->owns_data = 1;
    return ab;
}

static const uint8_t g_limit1_bson[20] = {
    0x14, 0x00, 0x00, 0x00,
    0x12, 'l', 'i', 'm', 'i', 't', 0x00,
    0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00
};

void *avant_mongo_find_one_bson(void *coll, const uint8_t *filter_data, int64_t filter_len,
                                const uint8_t *opts_data, int64_t opts_len) {
    if (!coll) { set_err("collection closed"); return NULL; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t filter;
    int f_alloc = 0;
    if (!parse_bson_doc_static(filter_data, filter_len, &filter, &f_alloc)) return NULL;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_bson_opts_for(opts_data, opts_len, col->owner, &sess_slot, &oerr);
    if (oerr) {
        if (f_alloc) bson_destroy(&filter);
        return NULL;
    }
    bson_t static_opts;
    const bson_t *use_opts = NULL;
    if (!opts) {
        bson_init_static(&static_opts, g_limit1_bson, sizeof(g_limit1_bson));
        use_opts = &static_opts;
    } else {
        bson_iter_t lit;
        if (!bson_iter_init_find(&lit, opts, "limit")) {
            BSON_APPEND_INT64(opts, "limit", 1);
        }
        use_opts = opts;
    }
    mongoc_cursor_t *cursor = mongoc_collection_find_with_opts(col->coll, &filter, use_opts, NULL);
    if (f_alloc) bson_destroy(&filter);
    if (opts) bson_destroy(opts);

    const bson_t *doc = NULL;
    AvantMongoBytes *ab = NULL;
    if (mongoc_cursor_next(cursor, &doc)) {
        ab = bytes_from_bson(doc);
        mongoc_cursor_destroy(cursor);
        release_session_slot(sess_slot);
        return ab;
    }
    bson_error_t err;
    const bson_t *err_doc = NULL;
    if (mongoc_cursor_error_document(cursor, &err, &err_doc)) {
        set_last_reply_bson(err_doc);
        set_bson_err(&err, err_doc);
        mongoc_cursor_destroy(cursor);
        release_session_slot(sess_slot);
        return NULL;
    }
    mongoc_cursor_destroy(cursor);
    release_session_slot(sess_slot);
    return (void *)&g_bson_not_found_sentinel;
}

void *avant_mongo_replace_one_bson(void *coll, const uint8_t *filter_data, int64_t filter_len,
                                   const uint8_t *repl_data, int64_t repl_len,
                                   const uint8_t *opts_data, int64_t opts_len) {
    if (!coll) { set_err("collection closed"); return NULL; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t filter, repl;
    int f_alloc = 0, r_alloc = 0;
    if (!parse_bson_doc_static(filter_data, filter_len, &filter, &f_alloc)) return NULL;
    if (!parse_bson_doc_static(repl_data, repl_len, &repl, &r_alloc)) {
        if (f_alloc) bson_destroy(&filter);
        return NULL;
    }
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_bson_opts_for(opts_data, opts_len, col->owner, &sess_slot, &oerr);
    if (oerr) {
        if (f_alloc) bson_destroy(&filter);
        if (r_alloc) bson_destroy(&repl);
        return NULL;
    }
    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_collection_replace_one(col->coll, &filter, &repl, opts, &reply, &err);
    if (f_alloc) bson_destroy(&filter);
    if (r_alloc) bson_destroy(&repl);
    if (opts) bson_destroy(opts);
    release_session_slot(sess_slot);
    if (!ok) {
        set_last_reply_bson(&reply);
        set_bson_err(&err, &reply);
        bson_destroy(&reply);
        return NULL;
    }
    AvantMongoBytes *ab = bytes_from_bson(&reply);
    bson_destroy(&reply);
    return ab;
}

void *avant_mongo_update_bson(void *coll, const uint8_t *filter_data, int64_t filter_len,
                              const uint8_t *upd_data, int64_t upd_len,
                              const uint8_t *opts_data, int64_t opts_len, int32_t multi) {
    if (!coll) { set_err("collection closed"); return NULL; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t filter, upd;
    int f_alloc = 0, u_alloc = 0;
    if (!parse_bson_doc_static(filter_data, filter_len, &filter, &f_alloc)) return NULL;
    if (!parse_bson_doc_static(upd_data, upd_len, &upd, &u_alloc)) {
        if (f_alloc) bson_destroy(&filter);
        return NULL;
    }
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_bson_opts_for(opts_data, opts_len, col->owner, &sess_slot, &oerr);
    if (oerr) {
        if (f_alloc) bson_destroy(&filter);
        if (u_alloc) bson_destroy(&upd);
        return NULL;
    }
    bson_t reply;
    bson_error_t err;
    bool ok = multi
        ? mongoc_collection_update_many(col->coll, &filter, &upd, opts, &reply, &err)
        : mongoc_collection_update_one(col->coll, &filter, &upd, opts, &reply, &err);
    if (f_alloc) bson_destroy(&filter);
    if (u_alloc) bson_destroy(&upd);
    if (opts) bson_destroy(opts);
    release_session_slot(sess_slot);
    if (!ok) {
        set_last_reply_bson(&reply);
        set_bson_err(&err, &reply);
        bson_destroy(&reply);
        return NULL;
    }
    AvantMongoBytes *ab = bytes_from_bson(&reply);
    bson_destroy(&reply);
    return ab;
}

void *avant_mongo_find_and_modify_bson(void *coll, const uint8_t *filter_data, int64_t filter_len,
                                       const uint8_t *upd_data, int64_t upd_len,
                                       const uint8_t *opts_data, int64_t opts_len, int32_t remove_flag) {
    if (!coll) { set_err("collection closed"); return NULL; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t filter, upd;
    int f_alloc = 0, u_alloc = 0;
    if (!parse_bson_doc_static(filter_data, filter_len, &filter, &f_alloc)) return NULL;
    if (!remove_flag) {
        if (!parse_bson_doc_static(upd_data, upd_len, &upd, &u_alloc)) {
            if (f_alloc) bson_destroy(&filter);
            return NULL;
        }
    }
    int oerr = 0, sess_slot = 0;
    bson_t *opts_doc = parse_bson_opts_for(opts_data, opts_len, col->owner, &sess_slot, &oerr);
    if (oerr) {
        if (f_alloc) bson_destroy(&filter);
        if (u_alloc) bson_destroy(&upd);
        return NULL;
    }
    mongoc_find_and_modify_opts_t *fopts = mongoc_find_and_modify_opts_new();
    mongoc_find_and_modify_flags_t flags = remove_flag ? MONGOC_FIND_AND_MODIFY_REMOVE : MONGOC_FIND_AND_MODIFY_NONE;
    if (!remove_flag) {
        mongoc_find_and_modify_opts_set_update(fopts, &upd);
    }
    bson_t extra;
    bson_init(&extra);
    if (opts_doc) {
        bson_iter_t it;
        if (bson_iter_init(&it, opts_doc)) {
            while (bson_iter_next(&it)) {
                const char *k = bson_iter_key(&it);
                if (strcmp(k, "sort") == 0 && BSON_ITER_HOLDS_DOCUMENT(&it)) {
                    const uint8_t *d; uint32_t dl; bson_iter_document(&it, &dl, &d);
                    bson_t sdoc; bson_init_static(&sdoc, d, dl);
                    mongoc_find_and_modify_opts_set_sort(fopts, &sdoc);
                } else if (strcmp(k, "projection") == 0 && BSON_ITER_HOLDS_DOCUMENT(&it)) {
                    const uint8_t *d; uint32_t dl; bson_iter_document(&it, &dl, &d);
                    bson_t pdoc; bson_init_static(&pdoc, d, dl);
                    mongoc_find_and_modify_opts_set_fields(fopts, &pdoc);
                } else if (strcmp(k, "upsert") == 0 && BSON_ITER_HOLDS_BOOL(&it)) {
                    if (bson_iter_bool(&it)) flags |= MONGOC_FIND_AND_MODIFY_UPSERT;
                } else if (strcmp(k, "new") == 0 && BSON_ITER_HOLDS_BOOL(&it)) {
                    if (bson_iter_bool(&it)) flags |= MONGOC_FIND_AND_MODIFY_RETURN_NEW;
                } else if (strcmp(k, "returnDocument") == 0 && BSON_ITER_HOLDS_UTF8(&it)) {
                    const char *rd = bson_iter_utf8(&it, NULL);
                    if (rd && (strcmp(rd, "after") == 0 || strcmp(rd, "After") == 0)) {
                        flags |= MONGOC_FIND_AND_MODIFY_RETURN_NEW;
                    }
                } else if (strcmp(k, "bypassDocumentValidation") == 0 && BSON_ITER_HOLDS_BOOL(&it)) {
                    mongoc_find_and_modify_opts_set_bypass_document_validation(fopts, bson_iter_bool(&it));
                } else if (strcmp(k, "maxTimeMS") == 0 && BSON_ITER_HOLDS_INT(&it)) {
                    int64_t mt = bson_iter_as_int64(&it);
                    if (mt < 0 || mt > (int64_t)UINT32_MAX) {
                        bson_destroy(&extra);
                        mongoc_find_and_modify_opts_destroy(fopts);
                        if (f_alloc) bson_destroy(&filter);
                        if (u_alloc) bson_destroy(&upd);
                        bson_destroy(opts_doc);
                        release_session_slot(sess_slot);
                        set_err("invalid maxTimeMS");
                        return NULL;
                    }
                    mongoc_find_and_modify_opts_set_max_time_ms(fopts, (uint32_t)mt);
                } else {
                    bson_append_iter(&extra, k, -1, &it);
                }
            }
        }
    }
    if (flags) mongoc_find_and_modify_opts_set_flags(fopts, flags);
    if (!bson_empty(&extra)) mongoc_find_and_modify_opts_append(fopts, &extra);

    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_collection_find_and_modify_with_opts(col->coll, &filter, fopts, &reply, &err);
    bson_destroy(&extra);
    mongoc_find_and_modify_opts_destroy(fopts);
    if (f_alloc) bson_destroy(&filter);
    if (u_alloc) bson_destroy(&upd);
    if (opts_doc) bson_destroy(opts_doc);
    release_session_slot(sess_slot);
    if (!ok) {
        set_last_reply_bson(&reply);
        set_bson_err(&err, &reply);
        bson_destroy(&reply);
        return NULL;
    }
    bson_iter_t vit;
    if (bson_iter_init_find(&vit, &reply, "value") && BSON_ITER_HOLDS_DOCUMENT(&vit)) {
        const uint8_t *vd; uint32_t vdl;
        bson_iter_document(&vit, &vdl, &vd);
        bson_t vdoc;
        bson_init_static(&vdoc, vd, vdl);
        AvantMongoBytes *ab = bytes_from_bson(&vdoc);
        bson_destroy(&reply);
        return ab;
    }
    bson_destroy(&reply);
    return (void *)&g_bson_not_found_sentinel;
}

void *avant_mongo_delete_bson(void *coll, const uint8_t *filter_data, int64_t filter_len,
                              const uint8_t *opts_data, int64_t opts_len, int32_t multi) {
    if (!coll) { set_err("collection closed"); return NULL; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t filter;
    int f_alloc = 0;
    if (!parse_bson_doc_static(filter_data, filter_len, &filter, &f_alloc)) return NULL;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_bson_opts_for(opts_data, opts_len, col->owner, &sess_slot, &oerr);
    if (oerr) {
        if (f_alloc) bson_destroy(&filter);
        return NULL;
    }
    bson_t reply;
    bson_error_t err;
    bool ok = multi
        ? mongoc_collection_delete_many(col->coll, &filter, opts, &reply, &err)
        : mongoc_collection_delete_one(col->coll, &filter, opts, &reply, &err);
    if (f_alloc) bson_destroy(&filter);
    if (opts) bson_destroy(opts);
    release_session_slot(sess_slot);
    if (!ok) {
        set_last_reply_bson(&reply);
        set_bson_err(&err, &reply);
        bson_destroy(&reply);
        return NULL;
    }
    AvantMongoBytes *ab = bytes_from_bson(&reply);
    bson_destroy(&reply);
    return ab;
}

int64_t avant_mongo_count_bson(void *coll, const uint8_t *filter_data, int64_t filter_len,
                               const uint8_t *opts_data, int64_t opts_len) {
    if (!coll) { set_err("collection closed"); return -1; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t filter;
    int f_alloc = 0;
    if (!parse_bson_doc_static(filter_data, filter_len, &filter, &f_alloc)) return -1;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_bson_opts_for(opts_data, opts_len, col->owner, &sess_slot, &oerr);
    if (oerr) {
        if (f_alloc) bson_destroy(&filter);
        return -1;
    }
    bson_t reply;
    bson_error_t err;
    int64_t n = mongoc_collection_count_documents(col->coll, &filter, opts, NULL, &reply, &err);
    if (f_alloc) bson_destroy(&filter);
    if (opts) bson_destroy(opts);
    release_session_slot(sess_slot);
    if (n < 0) {
        set_last_reply_bson(&reply);
        set_bson_err(&err, &reply);
        bson_destroy(&reply);
        return -1;
    }
    bson_destroy(&reply);
    return n;
}

void *avant_mongo_bulk_write_bson(void *coll, const uint8_t *wrapped_data, int64_t wrapped_len,
                                  const uint8_t *opts_data, int64_t opts_len) {
    if (!coll) { set_err("collection closed"); return NULL; }
    AvantMongoCollection *col = (AvantMongoCollection *)coll;
    bson_t wrap;
    int w_alloc = 0;
    if (!parse_bson_doc_static(wrapped_data, wrapped_len, &wrap, &w_alloc)) return NULL;
    int oerr = 0, sess_slot = 0;
    bson_t *opts = parse_bson_opts_for(opts_data, opts_len, col->owner, &sess_slot, &oerr);
    if (oerr) {
        if (w_alloc) bson_destroy(&wrap);
        return NULL;
    }
    bson_t reply;
    int ok = execute_bulk_write_bson(col, &wrap, opts, sess_slot, &reply);
    if (w_alloc) bson_destroy(&wrap);
    if (!ok) return NULL;
    AvantMongoBytes *ab = bytes_from_bson(&reply);
    bson_destroy(&reply);
    return ab;
}
