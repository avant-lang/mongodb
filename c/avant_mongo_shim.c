#include <netdb.h>
#include <strings.h>
#include <bson/bson.h>
#include <mongoc/mongoc.h>
#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

static pthread_once_t g_init_once = PTHREAD_ONCE_INIT;
static _Thread_local char g_last_err[512];
static _Thread_local char g_last_reply[16384];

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

static void set_err(const char *src) {
    if (!src || !src[0]) src = "unknown mongo error";
    size_t n = strlen(src);
    if (n >= sizeof(g_last_err)) n = sizeof(g_last_err) - 1;
    memcpy(g_last_err, src, n);
    g_last_err[n] = '\0';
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
    bson_error_t err;
    bson_t *doc = bson_new_from_json((const uint8_t *)json, (ssize_t)len, &err);
    if (!doc) {
        set_err(err.message);
        return NULL;
    }
    return doc;
}

static bson_t *parse_json_opt(const char *json, int64_t len, int *had_err) {
    *had_err = 0;
    if (!json || len <= 0) return NULL;
    bson_t *doc = parse_json_req(json, len);
    if (!doc) *had_err = 1;
    return doc;
}

/* ==================== BSON Corpus Helpers ==================== */

static int hex_nibble(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return 10 + (c - 'a');
    if (c >= 'A' && c <= 'F') return 10 + (c - 'A');
    return -1;
}

static uint8_t *decode_hex(const char *hex, int64_t len, size_t *out_len) {
    if (!hex || len < 0 || (len % 2) != 0) {
        set_err("invalid hex string");
        return NULL;
    }
    size_t n = (size_t)(len / 2);
    uint8_t *buf = (uint8_t *)malloc(n > 0 ? n : 1);
    if (!buf) {
        set_err("out of memory");
        return NULL;
    }
    for (size_t i = 0; i < n; i++) {
        int hi = hex_nibble(hex[i * 2]);
        int lo = hex_nibble(hex[i * 2 + 1]);
        if (hi < 0 || lo < 0) {
            free(buf);
            set_err("invalid hex character");
            return NULL;
        }
        buf[i] = (uint8_t)((hi << 4) | lo);
    }
    *out_len = n;
    return buf;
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
    size_t blen = 0;
    uint8_t *bytes = decode_hex(hex, len, &blen);
    if (!bytes) return NULL;
    bson_t b;
    if (!bson_init_static(&b, bytes, blen)) {
        free(bytes);
        set_err("invalid bson document length or trailing bytes");
        return NULL;
    }
    size_t err_off = 0;
    if (!bson_validate(&b, BSON_VALIDATE_UTF8 | BSON_VALIDATE_UTF8_ALLOW_NULL, &err_off)) {
        free(bytes);
        set_err("invalid bson document");
        return NULL;
    }
    char *out = relaxed
        ? bson_as_relaxed_extended_json(&b, NULL)
        : bson_as_canonical_extended_json(&b, NULL);
    free(bytes);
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
    const char *p = json;
    const char *end = json + len;
    while (p < end) {
        const char *q = strstr(p, "\"$date\"");
        if (!q || q >= end) break;
        const char *r = q + 7;
        while (r < end && (*r == ' ' || *r == '\t' || *r == '\r' || *r == '\n')) r++;
        if (r < end && *r == ':') {
            r++;
            while (r < end && (*r == ' ' || *r == '\t' || *r == '\r' || *r == '\n')) r++;
            if (r < end && ((*r >= '0' && *r <= '9') || *r == '-')) return 1;
        }
        p = q + 7;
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
        strstr(msg, "for '") || strchr(msg, '"') || strchr(msg, '\'')) {
        set_err("invalid MongoDB URI");
        return;
    }
    set_err(msg);
}

/* Decode a JSON string literal at *pp (pointing at opening '"') into a heap buffer
 * preserving embedded NUL bytes (\u0000). Returns NULL on error. */
static char *decode_json_str_with_nul(const char *p, const char *end, size_t *out_len) {
    if (p >= end || *p != '"') return NULL;
    p++;
    size_t cap = (size_t)(end - p) + 1;
    char *buf = (char *)malloc(cap);
    size_t len = 0;
    while (p < end && *p != '"') {
        if (*p == '\\' && p + 1 < end) {
            p++;
            if (*p == 'u' && p + 4 < end) {
                unsigned int cp = 0;
                for (int i = 1; i <= 4; i++) {
                    int h = hex_nibble(p[i]);
                    if (h < 0) { free(buf); return NULL; }
                    cp = (cp << 4) | (unsigned int)h;
                }
                p += 5;
                if (cp < 0x80) {
                    buf[len++] = (char)cp;
                } else if (cp < 0x800) {
                    buf[len++] = (char)(0xC0 | (cp >> 6));
                    buf[len++] = (char)(0x80 | (cp & 0x3F));
                } else {
                    buf[len++] = (char)(0xE0 | (cp >> 12));
                    buf[len++] = (char)(0x80 | ((cp >> 6) & 0x3F));
                    buf[len++] = (char)(0x80 | (cp & 0x3F));
                }
            } else {
                char c = *p++;
                if (c == 'n') buf[len++] = '\n';
                else if (c == 'r') buf[len++] = '\r';
                else if (c == 't') buf[len++] = '\t';
                else buf[len++] = c;
            }
        } else {
            buf[len++] = *p++;
        }
    }
    if (p >= end || *p != '"') { free(buf); return NULL; }
    buf[len] = '\0';
    *out_len = len;
    return buf;
}

/* If extJSON is a single-field {"$code": "..."} (optionally with "$scope": {}) containing
 * \u0000, build the exact BSON binary directly because libbson's bson_append_code uses strlen(). */
static char *try_encode_code_with_nul(const char *json, int64_t len) {
    if (!strstr(json, "\"$code\"") || !strstr(json, "\\u0000")) return NULL;
    const char *end = json + len;
    const char *kstart = strchr(json, '"');
    if (!kstart) return NULL;
    size_t klen = 0;
    char *key = decode_json_str_with_nul(kstart, end, &klen);
    if (!key) return NULL;
    const char *cq = strstr(json, "\"$code\"");
    const char *colon = cq ? strchr(cq + 7, ':') : NULL;
    const char *vstart = colon ? strchr(colon + 1, '"') : NULL;
    if (!vstart) { free(key); return NULL; }
    size_t clen = 0;
    char *code = decode_json_str_with_nul(vstart, end, &clen);
    if (!code) { free(key); return NULL; }

    int has_scope = (strstr(json, "\"$scope\"") != NULL);
    /* Build raw BSON document */
    uint8_t out[4096];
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
    return encode_hex_upper(out, pos);
}

char *avant_bson_extjson_to_hex(const char *json, int64_t len) {
    if (has_legacy_numeric_date(json, len)) {
        set_err("invalid $date value: must be string or $numberLong object");
        return NULL;
    }
    char *nul_code = try_encode_code_with_nul(json, len);
    if (nul_code) return nul_code;
    bson_t *doc = parse_json_req(json, len);
    if (!doc) return NULL;
    char *hex = encode_hex_upper(bson_get_data(doc), doc->len);
    bson_destroy(doc);
    return hex;
}

/* ==================== URI Parser (Connection String & URI Options) ==================== */

static int validate_proxy_options(const char *uri_str) {
    /* Enforce MongoDB SOCKS5 proxy URI option rules (uri-options/proxy-options.json). */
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

typedef struct {
    mongoc_client_t *client;
    pthread_mutex_t mu;
    char *events_buf;
    size_t events_len;
    size_t events_cap;
    int event_count;
} AvantMongoClient;

static void on_cmd_started(const mongoc_apm_command_started_t *ev) {
    AvantMongoClient *ac = (AvantMongoClient *)mongoc_apm_command_started_get_context(ev);
    if (!ac) return;
    bson_t doc;
    bson_init(&doc);
    BSON_APPEND_UTF8(&doc, "commandName", mongoc_apm_command_started_get_command_name(ev));
    BSON_APPEND_UTF8(&doc, "databaseName", mongoc_apm_command_started_get_database_name(ev));
    const bson_t *cmd = mongoc_apm_command_started_get_command(ev);
    if (cmd) BSON_APPEND_DOCUMENT(&doc, "command", cmd);
    size_t jlen = 0;
    char *j = bson_as_canonical_extended_json(&doc, &jlen);
    bson_destroy(&doc);
    if (!j) return;

    pthread_mutex_lock(&ac->mu);
    size_t need = ac->events_len + jlen + 4;
    if (need > ac->events_cap) {
        size_t ncap = ac->events_cap ? ac->events_cap * 2 : 1024;
        while (ncap < need) ncap *= 2;
        ac->events_buf = (char *)realloc(ac->events_buf, ncap);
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
    ac->client = client;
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
    AvantMongoClient *ac = (AvantMongoClient *)handle;
    mongoc_client_destroy(ac->client);
    free(ac->events_buf);
    pthread_mutex_destroy(&ac->mu);
    free(ac);
}

void *avant_mongo_get_collection(void *handle, const char *db, const char *coll, const char *opts_json, int64_t olen) {
    AvantMongoClient *ac = (AvantMongoClient *)handle;
    mongoc_collection_t *c = mongoc_client_get_collection(ac->client, db, coll);
    if (opts_json && olen > 0) {
        int oerr = 0;
        bson_t *opts = parse_json_opt(opts_json, olen, &oerr);
        if (opts) {
            bson_iter_t it;
            if (bson_iter_init_find(&it, opts, "writeConcern") && BSON_ITER_HOLDS_DOCUMENT(&it)) {
                bson_iter_t wi;
                if (bson_iter_recurse(&it, &wi)) {
                    mongoc_write_concern_t *wc = mongoc_write_concern_new();
                    while (bson_iter_next(&wi)) {
                        const char *k = bson_iter_key(&wi);
                        if (strcmp(k, "w") == 0) {
                            if (BSON_ITER_HOLDS_INT(&wi)) mongoc_write_concern_set_w(wc, (int32_t)bson_iter_as_int64(&wi));
                            else if (BSON_ITER_HOLDS_UTF8(&wi)) {
                                const char *ws = bson_iter_utf8(&wi, NULL);
                                if (strcmp(ws, "majority") == 0) mongoc_write_concern_set_w(wc, MONGOC_WRITE_CONCERN_W_MAJORITY);
                                else mongoc_write_concern_set_wtag(wc, ws);
                            }
                        } else if ((strcmp(k, "j") == 0 || strcmp(k, "journal") == 0) && BSON_ITER_HOLDS_BOOL(&wi)) {
                            mongoc_write_concern_set_journal(wc, bson_iter_bool(&wi));
                        } else if ((strcmp(k, "wtimeoutMS") == 0 || strcmp(k, "wtimeout") == 0) && BSON_ITER_HOLDS_INT(&wi)) {
                            mongoc_write_concern_set_wtimeout_int64(wc, bson_iter_as_int64(&wi));
                        }
                    }
                    mongoc_collection_set_write_concern(c, wc);
                    mongoc_write_concern_destroy(wc);
                }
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
    return c;
}

void avant_mongo_collection_destroy(void *coll) {
    if (coll) mongoc_collection_destroy((mongoc_collection_t *)coll);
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
        size_t need = len + jlen + 3;
        if (need > cap) {
            while (cap < need) cap *= 2;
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
        set_err(err.message);
        return NULL;
    }
    buf[len++] = ']';
    buf[len] = '\0';
    return buf;
}

/* ==================== Database & Command Operations ==================== */

char *avant_mongo_command(void *handle, const char *db, const char *cmd_json, int64_t cmd_len) {
    AvantMongoClient *ac = (AvantMongoClient *)handle;
    bson_t *cmd = parse_json_req(cmd_json, cmd_len);
    if (!cmd) return NULL;
    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_client_command_simple(ac->client, db, cmd, NULL, &reply, &err);
    bson_destroy(cmd);
    if (!ok) {
        set_last_reply_bson(&reply);
        bson_destroy(&reply);
        set_err(err.message);
        return NULL;
    }
    char *out = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

char *avant_mongo_db_aggregate(void *handle, const char *db_name, const char *pipe_json, int64_t plen, const char *opts_json, int64_t olen) {
    AvantMongoClient *ac = (AvantMongoClient *)handle;
    bson_t *pipe = parse_json_req(pipe_json, plen);
    if (!pipe) return NULL;
    int oerr = 0;
    bson_t *opts = parse_json_opt(opts_json, olen, &oerr);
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
    return out;
}

/* ==================== Collection CRUD Operations ==================== */

char *avant_mongo_insert_one(void *coll, const char *doc_json, int64_t doc_len, const char *opts_json, int64_t olen) {
    bson_t *doc = parse_json_req(doc_json, doc_len);
    if (!doc) return NULL;
    int oerr = 0;
    bson_t *opts = parse_json_opt(opts_json, olen, &oerr);
    if (oerr) {
        bson_destroy(doc);
        return NULL;
    }
    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_collection_insert_one((mongoc_collection_t *)coll, doc, opts, &reply, &err);
    bson_destroy(doc);
    if (opts) bson_destroy(opts);
    if (!ok) {
        set_last_reply_bson(&reply);
        bson_destroy(&reply);
        set_err(err.message);
        return NULL;
    }
    char *out = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

char *avant_mongo_insert_many(void *coll, const char *wrapped_json, int64_t wlen, const char *opts_json, int64_t olen) {
    /* wrapped_json is {"documents": [ ... ]} */
    bson_t *wrap = parse_json_req(wrapped_json, wlen);
    if (!wrap) return NULL;
    int oerr = 0;
    bson_t *opts = parse_json_opt(opts_json, olen, &oerr);
    if (oerr) {
        bson_destroy(wrap);
        return NULL;
    }
    bson_iter_t it, arr;
    if (!bson_iter_init_find(&it, wrap, "documents") || !BSON_ITER_HOLDS_ARRAY(&it) || !bson_iter_recurse(&it, &arr)) {
        bson_destroy(wrap);
        if (opts) bson_destroy(opts);
        set_err("insert_many expects {\"documents\": [...]}");
        return NULL;
    }
    size_t cap = 16, n = 0;
    bson_t **docs = (bson_t **)malloc(cap * sizeof(bson_t *));
    while (bson_iter_next(&arr)) {
        if (!BSON_ITER_HOLDS_DOCUMENT(&arr)) continue;
        const uint8_t *data = NULL;
        uint32_t dlen = 0;
        bson_iter_document(&arr, &dlen, &data);
        if (n == cap) {
            cap *= 2;
            docs = (bson_t **)realloc(docs, cap * sizeof(bson_t *));
        }
        docs[n++] = bson_new_from_data(data, dlen);
    }
    bson_destroy(wrap);
    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_collection_insert_many((mongoc_collection_t *)coll, (const bson_t **)docs, n, opts, &reply, &err);
    for (size_t i = 0; i < n; i++) bson_destroy(docs[i]);
    free(docs);
    if (opts) bson_destroy(opts);
    if (!ok) {
        set_last_reply_bson(&reply);
        bson_destroy(&reply);
        set_err(err.message);
        return NULL;
    }
    char *out = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

char *avant_mongo_update(void *coll, const char *filter_json, int64_t flen, const char *upd_json, int64_t ulen, const char *opts_json, int64_t olen, int32_t many) {
    bson_t *filter = parse_json_req(filter_json, flen);
    if (!filter) return NULL;
    bson_t *upd = parse_json_req(upd_json, ulen);
    if (!upd) {
        bson_destroy(filter);
        return NULL;
    }
    int oerr = 0;
    bson_t *opts = parse_json_opt(opts_json, olen, &oerr);
    if (oerr) {
        bson_destroy(filter);
        bson_destroy(upd);
        return NULL;
    }
    bson_t reply;
    bson_error_t err;
    bool ok = many
        ? mongoc_collection_update_many((mongoc_collection_t *)coll, filter, upd, opts, &reply, &err)
        : mongoc_collection_update_one((mongoc_collection_t *)coll, filter, upd, opts, &reply, &err);
    bson_destroy(filter);
    bson_destroy(upd);
    if (opts) bson_destroy(opts);
    if (!ok) {
        set_last_reply_bson(&reply);
        bson_destroy(&reply);
        set_err(err.message);
        return NULL;
    }
    char *out = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

char *avant_mongo_replace_one(void *coll, const char *filter_json, int64_t flen, const char *rep_json, int64_t rlen, const char *opts_json, int64_t olen) {
    bson_t *filter = parse_json_req(filter_json, flen);
    if (!filter) return NULL;
    bson_t *rep = parse_json_req(rep_json, rlen);
    if (!rep) {
        bson_destroy(filter);
        return NULL;
    }
    int oerr = 0;
    bson_t *opts = parse_json_opt(opts_json, olen, &oerr);
    if (oerr) {
        bson_destroy(filter);
        bson_destroy(rep);
        return NULL;
    }
    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_collection_replace_one((mongoc_collection_t *)coll, filter, rep, opts, &reply, &err);
    bson_destroy(filter);
    bson_destroy(rep);
    if (opts) bson_destroy(opts);
    if (!ok) {
        set_last_reply_bson(&reply);
        bson_destroy(&reply);
        set_err(err.message);
        return NULL;
    }
    char *out = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

char *avant_mongo_delete(void *coll, const char *filter_json, int64_t flen, const char *opts_json, int64_t olen, int32_t many) {
    bson_t *filter = parse_json_req(filter_json, flen);
    if (!filter) return NULL;
    int oerr = 0;
    bson_t *opts = parse_json_opt(opts_json, olen, &oerr);
    if (oerr) {
        bson_destroy(filter);
        return NULL;
    }
    bson_t reply;
    bson_error_t err;
    bool ok = many
        ? mongoc_collection_delete_many((mongoc_collection_t *)coll, filter, opts, &reply, &err)
        : mongoc_collection_delete_one((mongoc_collection_t *)coll, filter, opts, &reply, &err);
    bson_destroy(filter);
    if (opts) bson_destroy(opts);
    if (!ok) {
        set_last_reply_bson(&reply);
        bson_destroy(&reply);
        set_err(err.message);
        return NULL;
    }
    char *out = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

char *avant_mongo_find_and_modify(void *coll, const char *filter_json, int64_t flen, const char *upd_json, int64_t ulen, const char *opts_json, int64_t olen, int32_t is_remove) {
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
    int oerr = 0;
    bson_t *opts_doc = parse_json_opt(opts_json, olen, &oerr);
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
                } else if (strcmp(k, "returnDocument") == 0 && BSON_ITER_HOLDS_UTF8(&it)) {
                    if (strcmp(bson_iter_utf8(&it, NULL), "After") == 0) flags |= MONGOC_FIND_AND_MODIFY_RETURN_NEW;
                } else if (strcmp(k, "bypassDocumentValidation") == 0 && BSON_ITER_HOLDS_BOOL(&it)) {
                    mongoc_find_and_modify_opts_set_bypass_document_validation(fopts, bson_iter_bool(&it));
                } else if (strcmp(k, "maxTimeMS") == 0 && BSON_ITER_HOLDS_INT(&it)) {
                    mongoc_find_and_modify_opts_set_max_time_ms(fopts, (uint32_t)bson_iter_as_int64(&it));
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
    bool ok = mongoc_collection_find_and_modify_with_opts((mongoc_collection_t *)coll, filter, fopts, &reply, &err);
    bson_destroy(&extra);
    mongoc_find_and_modify_opts_destroy(fopts);
    bson_destroy(filter);
    if (upd) bson_destroy(upd);
    if (opts_doc) bson_destroy(opts_doc);
    if (!ok) {
        set_last_reply_bson(&reply);
        bson_destroy(&reply);
        set_err(err.message);
        return NULL;
    }
    char *out = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

int64_t avant_mongo_count(void *coll, const char *filter_json, int64_t flen, const char *opts_json, int64_t olen) {
    bson_t *filter = parse_json_req(filter_json, flen);
    if (!filter) return -1;
    int oerr = 0;
    bson_t *opts = parse_json_opt(opts_json, olen, &oerr);
    if (oerr) {
        bson_destroy(filter);
        return -1;
    }
    bson_t reply;
    bson_error_t err;
    int64_t n = mongoc_collection_count_documents((mongoc_collection_t *)coll, filter, opts, NULL, &reply, &err);
    bson_destroy(filter);
    if (opts) bson_destroy(opts);
    if (n < 0) {
        set_last_reply_bson(&reply);
        bson_destroy(&reply);
        set_err(err.message);
        return -1;
    }
    bson_destroy(&reply);
    return n;
}

int64_t avant_mongo_estimated_count(void *coll, const char *opts_json, int64_t olen) {
    int oerr = 0;
    bson_t *opts = parse_json_opt(opts_json, olen, &oerr);
    if (oerr) return -1;
    bson_t reply;
    bson_error_t err;
    int64_t n = mongoc_collection_estimated_document_count((mongoc_collection_t *)coll, opts, NULL, &reply, &err);
    if (opts) bson_destroy(opts);
    if (n < 0) {
        set_last_reply_bson(&reply);
        bson_destroy(&reply);
        set_err(err.message);
        return -1;
    }
    bson_destroy(&reply);
    return n;
}

char *avant_mongo_distinct(void *coll, const char *field, const char *filter_json, int64_t flen, const char *opts_json, int64_t olen) {
    bson_t *filter = parse_json_req(filter_json, flen);
    if (!filter) return NULL;
    int oerr = 0;
    bson_t *opts = parse_json_opt(opts_json, olen, &oerr);
    if (oerr) {
        bson_destroy(filter);
        return NULL;
    }
    const char *cname = mongoc_collection_get_name((mongoc_collection_t *)coll);
    bson_t cmd;
    bson_init(&cmd);
    BSON_APPEND_UTF8(&cmd, "distinct", cname);
    BSON_APPEND_UTF8(&cmd, "key", field);
    BSON_APPEND_DOCUMENT(&cmd, "query", filter);
    bson_destroy(filter);

    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_collection_read_command_with_opts((mongoc_collection_t *)coll, &cmd, NULL, opts, &reply, &err);
    bson_destroy(&cmd);
    if (opts) bson_destroy(opts);
    if (!ok) {
        set_last_reply_bson(&reply);
        bson_destroy(&reply);
        set_err(err.message);
        return NULL;
    }
    char *out = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

char *avant_mongo_find(void *coll, const char *filter_json, int64_t flen, const char *opts_json, int64_t olen) {
    bson_t *filter = parse_json_req(filter_json, flen);
    if (!filter) return NULL;
    int oerr = 0;
    bson_t *opts = parse_json_opt(opts_json, olen, &oerr);
    if (oerr) {
        bson_destroy(filter);
        return NULL;
    }
    mongoc_cursor_t *cursor = mongoc_collection_find_with_opts((mongoc_collection_t *)coll, filter, opts, NULL);
    bson_destroy(filter);
    if (opts) bson_destroy(opts);
    char *out = drain_cursor_json_array(cursor);
    mongoc_cursor_destroy(cursor);
    return out;
}

char *avant_mongo_aggregate(void *coll, const char *pipeline_json, int64_t plen, const char *opts_json, int64_t olen) {
    bson_t *pipe = parse_json_req(pipeline_json, plen);
    if (!pipe) return NULL;
    int oerr = 0;
    bson_t *opts = parse_json_opt(opts_json, olen, &oerr);
    if (oerr) {
        bson_destroy(pipe);
        return NULL;
    }
    mongoc_cursor_t *cursor = mongoc_collection_aggregate((mongoc_collection_t *)coll, MONGOC_QUERY_NONE, pipe, opts, NULL);
    bson_destroy(pipe);
    if (opts) bson_destroy(opts);
    char *out = drain_cursor_json_array(cursor);
    mongoc_cursor_destroy(cursor);
    return out;
}

char *avant_mongo_bulk_write(void *coll, const char *wrapped_json, int64_t wlen, const char *opts_json, int64_t olen) {
    /* wrapped_json: {"requests": [ { "insertOne": {"document": ...} }, ... ]} */
    bson_t *wrap = parse_json_req(wrapped_json, wlen);
    if (!wrap) return NULL;
    int oerr = 0;
    bson_t *opts = parse_json_opt(opts_json, olen, &oerr);
    if (oerr) {
        bson_destroy(wrap);
        return NULL;
    }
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
    mongoc_bulk_operation_t *bulk = mongoc_collection_create_bulk_operation_with_opts((mongoc_collection_t *)coll, clean_opts);
    if (clean_opts) bson_destroy(clean_opts);
    if (has_bdv) mongoc_bulk_operation_set_bypass_document_validation(bulk, bdv_val);

    bson_iter_t it, arr;
    if (!bson_iter_init_find(&it, wrap, "requests") || !BSON_ITER_HOLDS_ARRAY(&it) || !bson_iter_recurse(&it, &arr)) {
        mongoc_bulk_operation_destroy(bulk);
        bson_destroy(wrap);
        set_err("bulk_write expects {\"requests\": [...]}");
        return NULL;
    }
    bson_error_t err;
    while (bson_iter_next(&arr)) {
        if (!BSON_ITER_HOLDS_DOCUMENT(&arr)) continue;
        bson_iter_t req_it;
        if (!bson_iter_recurse(&arr, &req_it) || !bson_iter_next(&req_it) || !BSON_ITER_HOLDS_DOCUMENT(&req_it)) continue;
        const char *op = bson_iter_key(&req_it);
        const uint8_t *odata; uint32_t odata_len;
        bson_iter_document(&req_it, &odata_len, &odata);
        bson_t opdoc;
        bson_init_static(&opdoc, odata, odata_len);

        bool added = true;
        if (strcmp(op, "insertOne") == 0) {
            bson_iter_t di;
            if (bson_iter_init_find(&di, &opdoc, "document") && BSON_ITER_HOLDS_DOCUMENT(&di)) {
                const uint8_t *d; uint32_t dl;
                bson_iter_document(&di, &dl, &d);
                bson_t doc; bson_init_static(&doc, d, dl);
                added = mongoc_bulk_operation_insert_with_opts(bulk, &doc, NULL, &err);
            }
        } else if (strcmp(op, "updateOne") == 0 || strcmp(op, "updateMany") == 0 || strcmp(op, "replaceOne") == 0) {
            bson_t filter = BSON_INITIALIZER, upd = BSON_INITIALIZER, bopts = BSON_INITIALIZER;
            bson_iter_t fi;
            if (bson_iter_init(&fi, &opdoc)) {
                while (bson_iter_next(&fi)) {
                    const char *k = bson_iter_key(&fi);
                    if (strcmp(k, "filter") == 0 && BSON_ITER_HOLDS_DOCUMENT(&fi)) {
                        const uint8_t *d; uint32_t dl; bson_iter_document(&fi, &dl, &d);
                        bson_destroy(&filter); bson_init_static(&filter, d, dl);
                    } else if ((strcmp(k, "update") == 0 || strcmp(k, "replacement") == 0) && (BSON_ITER_HOLDS_DOCUMENT(&fi) || BSON_ITER_HOLDS_ARRAY(&fi))) {
                        const uint8_t *d; uint32_t dl;
                        if (BSON_ITER_HOLDS_ARRAY(&fi)) bson_iter_array(&fi, &dl, &d);
                        else bson_iter_document(&fi, &dl, &d);
                        bson_destroy(&upd); bson_init_static(&upd, d, dl);
                    } else {
                        bson_append_iter(&bopts, k, -1, &fi);
                    }
                }
            }
            if (strcmp(op, "updateOne") == 0) added = mongoc_bulk_operation_update_one_with_opts(bulk, &filter, &upd, &bopts, &err);
            else if (strcmp(op, "updateMany") == 0) added = mongoc_bulk_operation_update_many_with_opts(bulk, &filter, &upd, &bopts, &err);
            else added = mongoc_bulk_operation_replace_one_with_opts(bulk, &filter, &upd, &bopts, &err);
            bson_destroy(&bopts);
        } else if (strcmp(op, "deleteOne") == 0 || strcmp(op, "deleteMany") == 0) {
            bson_t filter = BSON_INITIALIZER, bopts = BSON_INITIALIZER;
            bson_iter_t fi;
            if (bson_iter_init(&fi, &opdoc)) {
                while (bson_iter_next(&fi)) {
                    const char *k = bson_iter_key(&fi);
                    if (strcmp(k, "filter") == 0 && BSON_ITER_HOLDS_DOCUMENT(&fi)) {
                        const uint8_t *d; uint32_t dl; bson_iter_document(&fi, &dl, &d);
                        bson_destroy(&filter); bson_init_static(&filter, d, dl);
                    } else {
                        bson_append_iter(&bopts, k, -1, &fi);
                    }
                }
            }
            if (strcmp(op, "deleteOne") == 0) added = mongoc_bulk_operation_remove_one_with_opts(bulk, &filter, &bopts, &err);
            else added = mongoc_bulk_operation_remove_many_with_opts(bulk, &filter, &bopts, &err);
            bson_destroy(&bopts);
        }
        if (!added) {
            mongoc_bulk_operation_destroy(bulk);
            bson_destroy(wrap);
            set_err(err.message);
            return NULL;
        }
    }
    bson_destroy(wrap);

    bson_t reply;
    uint32_t rc = mongoc_bulk_operation_execute(bulk, &reply, &err);
    mongoc_bulk_operation_destroy(bulk);
    if (rc == 0) {
        set_last_reply_bson(&reply);
        bson_destroy(&reply);
        set_err(err.message);
        return NULL;
    }
    char *out = bson_as_canonical_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

int32_t avant_mongo_drop(void *coll, const char *opts_json, int64_t olen) {
    int oerr = 0;
    bson_t *opts = parse_json_opt(opts_json, olen, &oerr);
    if (oerr) return -1;
    bson_error_t err;
    bool ok = mongoc_collection_drop_with_opts((mongoc_collection_t *)coll, opts, &err);
    if (opts) bson_destroy(opts);
    if (!ok) {
        set_err(err.message);
        return -1;
    }
    return 0;
}
