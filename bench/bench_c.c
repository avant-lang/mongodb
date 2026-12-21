// Equivalent C reference benchmark using libmongoc2 + libbson2 directly.
#define _POSIX_C_SOURCE 200809L
#include <bson/bson.h>
#include <mongoc/mongoc.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static double now_sec(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec + (double)ts.tv_nsec * 1e-9;
}

static long read_vmhwm_kib(void) {
    FILE *f = fopen("/proc/self/status", "r");
    if (!f) return 0;
    char line[256];
    long kib = 0;
    while (fgets(line, sizeof(line), f)) {
        if (strncmp(line, "VmHWM:", 6) == 0) {
            sscanf(line + 6, "%ld", &kib);
            break;
        }
    }
    fclose(f);
    return kib;
}

typedef struct {
    mongoc_client_pool_t *pool;
    int tid;
    int iters;
} PoolWorkerArgs;

static void *pool_worker(void *arg) {
    PoolWorkerArgs *w = (PoolWorkerArgs *)arg;
    mongoc_client_t *c = mongoc_client_pool_pop(w->pool);
    mongoc_collection_t *coll = mongoc_client_get_collection(c, "avant_c_bench", "pool_items");
    int base = w->tid * 100000;
    bson_error_t err;
    for (int i = 0; i < w->iters; i++) {
        int doc_id = base + i;
        bson_t doc;
        bson_init(&doc);
        BSON_APPEND_INT32(&doc, "_id", doc_id);
        BSON_APPEND_INT32(&doc, "w", w->tid);
        mongoc_collection_insert_one(coll, &doc, NULL, NULL, &err);
        bson_destroy(&doc);

        bson_t flt;
        bson_init(&flt);
        BSON_APPEND_INT32(&flt, "_id", doc_id);
        mongoc_cursor_t *cur = mongoc_collection_find_with_opts(coll, &flt, NULL, NULL);
        const bson_t *found = NULL;
        mongoc_cursor_next(cur, &found);
        mongoc_cursor_destroy(cur);
        bson_destroy(&flt);
    }
    mongoc_collection_destroy(coll);
    mongoc_client_pool_push(w->pool, c);
    return NULL;
}

int main(void) {
    mongoc_init();
    const char *uri_s = getenv("MONGODB_URI");
    if (!uri_s) uri_s = "mongodb://127.0.0.1:27017/?replicaSet=rs0";
    int n_crud = getenv("BENCH_CRUD") ? atoi(getenv("BENCH_CRUD")) : 2000;
    int n_bulk = getenv("BENCH_BULK") ? atoi(getenv("BENCH_BULK")) : 200;
    int n_pool = getenv("BENCH_POOL") ? atoi(getenv("BENCH_POOL")) : 500;

    bson_error_t err;
    mongoc_uri_t *uri = mongoc_uri_new_with_error(uri_s, &err);
    if (!uri) {
        fprintf(stderr, "uri error: %s\n", err.message);
        return 1;
    }
    mongoc_client_t *c = mongoc_client_new_from_uri(uri);
    mongoc_collection_t *coll = mongoc_client_get_collection(c, "avant_c_bench", "items");
    mongoc_collection_drop(coll, NULL);

    for (int i = 0; i < 50; i++) {
        bson_t doc;
        bson_init(&doc);
        BSON_APPEND_INT32(&doc, "_id", i);
        BSON_APPEND_UTF8(&doc, "name", "warm");
        BSON_APPEND_INT32(&doc, "v", 1);
        mongoc_collection_insert_one(coll, &doc, NULL, NULL, &err);
        bson_destroy(&doc);
    }
    mongoc_collection_drop(coll, NULL);

    double t0 = now_sec();
    for (int i = 0; i < n_crud; i++) {
        bson_t doc;
        bson_init(&doc);
        BSON_APPEND_INT32(&doc, "_id", i);
        BSON_APPEND_UTF8(&doc, "name", "user");
        BSON_APPEND_INT32(&doc, "v", i);
        mongoc_collection_insert_one(coll, &doc, NULL, NULL, &err);
        bson_destroy(&doc);
    }
    double dt_ins = now_sec() - t0;
    long ops_ins = (long)((double)n_crud / dt_ins);

    double t1 = now_sec();
    for (int i = 0; i < n_crud; i++) {
        bson_t flt;
        bson_init(&flt);
        BSON_APPEND_INT32(&flt, "_id", i);
        mongoc_cursor_t *cur = mongoc_collection_find_with_opts(coll, &flt, NULL, NULL);
        const bson_t *found = NULL;
        mongoc_cursor_next(cur, &found);
        mongoc_cursor_destroy(cur);
        bson_destroy(&flt);
    }
    double dt_find = now_sec() - t1;
    long ops_find = (long)((double)n_crud / dt_find);

    bson_t *upd = BCON_NEW("$set", "{", "v", BCON_INT32(99), "}");
    double t2 = now_sec();
    for (int i = 0; i < n_crud; i++) {
        bson_t flt;
        bson_init(&flt);
        BSON_APPEND_INT32(&flt, "_id", i);
        mongoc_collection_update_one(coll, &flt, upd, NULL, NULL, &err);
        bson_destroy(&flt);
    }
    double dt_upd = now_sec() - t2;
    long ops_upd = (long)((double)n_crud / dt_upd);
    bson_destroy(upd);

    mongoc_collection_drop(coll, NULL);
    double t3 = now_sec();
    for (int i = 0; i < n_bulk; i++) {
        mongoc_bulk_operation_t *bulk = mongoc_collection_create_bulk_operation_with_opts(coll, NULL);
        for (int j = 0; j < 50; j++) {
            bson_t doc;
            bson_init(&doc);
            BSON_APPEND_INT32(&doc, "k", j);
            BSON_APPEND_UTF8(&doc, "v", "payload");
            mongoc_bulk_operation_insert_with_opts(bulk, &doc, NULL, &err);
            bson_destroy(&doc);
        }
        mongoc_bulk_operation_execute(bulk, NULL, &err);
        mongoc_bulk_operation_destroy(bulk);
    }
    double dt_bulk = now_sec() - t3;
    long ops_bulk = (long)((double)(n_bulk * 50) / dt_bulk);
    mongoc_collection_drop(coll, NULL);

    mongoc_client_pool_t *pool = mongoc_client_pool_new(uri);
    pthread_t th[8];
    PoolWorkerArgs args[8];
    double t4 = now_sec();
    for (int tid = 0; tid < 8; tid++) {
        args[tid].pool = pool;
        args[tid].tid = tid;
        args[tid].iters = n_pool;
        pthread_create(&th[tid], NULL, pool_worker, &args[tid]);
    }
    for (int tid = 0; tid < 8; tid++) pthread_join(th[tid], NULL);
    double dt_pool = now_sec() - t4;
    long ops_pool = (long)((double)(8L * n_pool * 2) / dt_pool);

    mongoc_collection_t *pcoll = mongoc_client_get_collection(c, "avant_c_bench", "pool_items");
    mongoc_collection_drop(pcoll, NULL);
    mongoc_collection_destroy(pcoll);
    mongoc_client_pool_destroy(pool);
    mongoc_collection_destroy(coll);
    mongoc_client_destroy(c);
    mongoc_uri_destroy(uri);
    mongoc_cleanup();

    long rss = read_vmhwm_kib();
    printf("C insert=%ld find=%ld update=%ld bulk50=%ld pool8_rw=%ld rss_kib=%ld\n",
           ops_ins, ops_find, ops_upd, ops_bulk, ops_pool, rss);
    return 0;
}
