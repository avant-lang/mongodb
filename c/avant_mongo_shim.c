#include <bson/bson.h>
#include <mongoc/mongoc.h>
#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

static pthread_once_t g_init_once = PTHREAD_ONCE_INIT;
static _Thread_local char g_last_err[512];

static void do_init(void) {
    mongoc_init();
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

const char *avant_mongo_last_err(void) {
    return g_last_err;
}

void avant_mongo_str_free(void *s) {
    if (s) bson_free(s);
}

void *avant_mongo_connect(const char *uri_str) {
    ensure_init();
    bson_error_t err;
    mongoc_uri_t *uri = mongoc_uri_new_with_error(uri_str, &err);
    if (!uri) {
        set_err(err.message);
        return NULL;
    }
    mongoc_client_t *client = mongoc_client_new_from_uri(uri);
    mongoc_uri_destroy(uri);
    if (!client) {
        set_err("failed to create mongodb client");
        return NULL;
    }
    g_last_err[0] = '\0';
    return client;
}

void avant_mongo_client_destroy(void *client) {
    if (client) mongoc_client_destroy((mongoc_client_t *)client);
}

void *avant_mongo_get_collection(void *client, const char *db, const char *coll) {
    return mongoc_client_get_collection((mongoc_client_t *)client, db, coll);
}

void avant_mongo_collection_destroy(void *coll) {
    if (coll) mongoc_collection_destroy((mongoc_collection_t *)coll);
}

static bson_t *parse_json(const char *json, int64_t len) {
    bson_error_t err;
    bson_t *doc = bson_new_from_json((const uint8_t *)json, (ssize_t)len, &err);
    if (!doc) {
        set_err(err.message);
        return NULL;
    }
    return doc;
}

char *avant_mongo_command(void *client, const char *db, const char *cmd_json, int64_t cmd_len) {
    bson_t *cmd = parse_json(cmd_json, cmd_len);
    if (!cmd) return NULL;
    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_client_command_simple((mongoc_client_t *)client, db, cmd, NULL, &reply, &err);
    bson_destroy(cmd);
    if (!ok) {
        bson_destroy(&reply);
        set_err(err.message);
        return NULL;
    }
    char *out = bson_as_relaxed_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

char *avant_mongo_insert_one(void *coll, const char *doc_json, int64_t doc_len) {
    bson_t *doc = parse_json(doc_json, doc_len);
    if (!doc) return NULL;
    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_collection_insert_one((mongoc_collection_t *)coll, doc, NULL, &reply, &err);
    bson_destroy(doc);
    if (!ok) {
        bson_destroy(&reply);
        set_err(err.message);
        return NULL;
    }
    char *out = bson_as_relaxed_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

char *avant_mongo_update(void *coll, const char *filter_json, int64_t flen, const char *upd_json, int64_t ulen, int32_t many) {
    bson_t *filter = parse_json(filter_json, flen);
    if (!filter) return NULL;
    bson_t *upd = parse_json(upd_json, ulen);
    if (!upd) {
        bson_destroy(filter);
        return NULL;
    }
    bson_t reply;
    bson_error_t err;
    bool ok = many
        ? mongoc_collection_update_many((mongoc_collection_t *)coll, filter, upd, NULL, &reply, &err)
        : mongoc_collection_update_one((mongoc_collection_t *)coll, filter, upd, NULL, &reply, &err);
    bson_destroy(filter);
    bson_destroy(upd);
    if (!ok) {
        bson_destroy(&reply);
        set_err(err.message);
        return NULL;
    }
    char *out = bson_as_relaxed_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

char *avant_mongo_replace_one(void *coll, const char *filter_json, int64_t flen, const char *rep_json, int64_t rlen) {
    bson_t *filter = parse_json(filter_json, flen);
    if (!filter) return NULL;
    bson_t *rep = parse_json(rep_json, rlen);
    if (!rep) {
        bson_destroy(filter);
        return NULL;
    }
    bson_t reply;
    bson_error_t err;
    bool ok = mongoc_collection_replace_one((mongoc_collection_t *)coll, filter, rep, NULL, &reply, &err);
    bson_destroy(filter);
    bson_destroy(rep);
    if (!ok) {
        bson_destroy(&reply);
        set_err(err.message);
        return NULL;
    }
    char *out = bson_as_relaxed_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

char *avant_mongo_delete(void *coll, const char *filter_json, int64_t flen, int32_t many) {
    bson_t *filter = parse_json(filter_json, flen);
    if (!filter) return NULL;
    bson_t reply;
    bson_error_t err;
    bool ok = many
        ? mongoc_collection_delete_many((mongoc_collection_t *)coll, filter, NULL, &reply, &err)
        : mongoc_collection_delete_one((mongoc_collection_t *)coll, filter, NULL, &reply, &err);
    bson_destroy(filter);
    if (!ok) {
        bson_destroy(&reply);
        set_err(err.message);
        return NULL;
    }
    char *out = bson_as_relaxed_extended_json(&reply, NULL);
    bson_destroy(&reply);
    return out;
}

int64_t avant_mongo_count(void *coll, const char *filter_json, int64_t flen) {
    bson_t *filter = parse_json(filter_json, flen);
    if (!filter) return -1;
    bson_error_t err;
    int64_t n = mongoc_collection_count_documents((mongoc_collection_t *)coll, filter, NULL, NULL, NULL, &err);
    bson_destroy(filter);
    if (n < 0) {
        set_err(err.message);
        return -1;
    }
    return n;
}

static char *drain_cursor_json_array(mongoc_cursor_t *cursor) {
    size_t cap = 256;
    size_t len = 0;
    char *buf = (char *)bson_malloc(cap);
    buf[len++] = '[';
    const bson_t *doc = NULL;
    int first = 1;
    while (mongoc_cursor_next(cursor, &doc)) {
        size_t jlen = 0;
        char *j = bson_as_relaxed_extended_json(doc, &jlen);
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
    if (mongoc_cursor_error(cursor, &err)) {
        bson_free(buf);
        set_err(err.message);
        return NULL;
    }
    buf[len++] = ']';
    buf[len] = '\0';
    return buf;
}

char *avant_mongo_find(void *coll, const char *filter_json, int64_t flen, int64_t limit) {
    bson_t *filter = parse_json(filter_json, flen);
    if (!filter) return NULL;
    bson_t *opts = NULL;
    if (limit > 0) {
        opts = BCON_NEW("limit", BCON_INT64(limit));
    }
    mongoc_cursor_t *cursor = mongoc_collection_find_with_opts((mongoc_collection_t *)coll, filter, opts, NULL);
    bson_destroy(filter);
    if (opts) bson_destroy(opts);
    char *out = drain_cursor_json_array(cursor);
    mongoc_cursor_destroy(cursor);
    return out;
}

char *avant_mongo_aggregate(void *coll, const char *pipeline_json, int64_t plen) {
    bson_t *pipe = parse_json(pipeline_json, plen);
    if (!pipe) return NULL;
    mongoc_cursor_t *cursor = mongoc_collection_aggregate((mongoc_collection_t *)coll, MONGOC_QUERY_NONE, pipe, NULL, NULL);
    bson_destroy(pipe);
    char *out = drain_cursor_json_array(cursor);
    mongoc_cursor_destroy(cursor);
    return out;
}

int32_t avant_mongo_drop(void *coll) {
    bson_error_t err;
    if (!mongoc_collection_drop((mongoc_collection_t *)coll, &err)) {
        set_err(err.message);
        return -1;
    }
    return 0;
}
