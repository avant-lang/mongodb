# avant-mongo

A full-featured MongoDB driver for [Avant](https://github.com/avant-lang/avant) backed by `libmongoc2` + `libbson2` (2.2.x). It provides standalone clients (`Client`), thread-safe connection pools (`Pool`), CRUD, `bulk_write` and MongoDB 8.0 `clientBulkWrite`, multi-document ACID transactions, change streams, GridFS (binary `Bytes` and hex), explicit client-side field-level encryption (CSFLE), Stable API (Versioned API), and Extended JSON / BSON utilities—with full GC safepoint safety on every blocking network call.

## Table of Contents

- [Quick Start](#quick-start)
- [Installation](#installation)
- [Core Concepts](#core-concepts)
  - [Client (Standalone)](#client-standalone)
  - [Pool (Thread-Safe)](#pool-thread-safe)
  - [Collection CRUD and Indexes](#collection-crud-and-indexes)
  - [Bulk Writes](#bulk-writes)
  - [Sessions and Transactions](#sessions-and-transactions)
  - [Change Streams](#change-streams)
  - [GridFS](#gridfs)
  - [Client-Side Field-Level Encryption (CSFLE)](#client-side-field-level-encryption-csfle)
  - [BSON and URI Utilities](#bson-and-uri-utilities)
- [Error Handling and Safety](#error-handling-and-safety)
- [Official MongoDB Specifications Compliance](#official-mongodb-specifications-compliance)
- [Benchmarks](#benchmarks)
- [Testing and CI](#testing-and-ci)
- [License](#license)

## Quick Start

```avant
import mongo

fn main {
  c = mongo.connect("mongodb://127.0.0.1:27017/?replicaSet=rs0") else e {
    panic(e.message())
  }
  defer c.close()

  coll = c.collection("shop", "products") else e { panic(e.message()) }
  defer coll.close()

  _ = coll.insert_one("{\"name\":\"Widget\",\"price\":19.99}")
  if doc = coll.find_one("{\"name\":\"Widget\"}") {
    print("${doc}\n")
  }
}
```

## Installation

Install `libmongoc2` + `libbson2` (`mongoc2` and `bson2` via `pkg-config`, version 2.2+) and add `avant-mongo` to your project's `avant.toml`:

```toml
[dependencies]
mongo = { git = "https://github.com/avant-lang/mongodb.git" }
```

Avant resolves `mongoc2` and `bson2` automatically via `pkg-config` and compiles `c/avant_mongo_shim.c`.

## Core Concepts

### Client (Standalone)

`Client` wraps a single `mongoc_client_t`. Documents and options are exchanged as JSON or MongoDB Extended JSON strings.

```avant
c = mongo.connect("mongodb://127.0.0.1:27017") else e { panic(e.message()) }
defer c.close()

_ = c.set_server_api("1", strict: true, deprecation_errors: true)
_ = c.ping()
```

| Constructor / Method | Description |
| --- | --- |
| `mongo.connect(uri)` / `Client.connect(uri)` | Connects a standalone client. |
| `mongo.connect_with_apm(uri)` | Connects with APM command-started event capture (`c.take_events()`). |
| `c.ping()` / `c.run_command(db, cmd_json)` | Runs a ping or arbitrary database command. |
| `c.collection(db, name, opts_json = "")` | Opens a `Collection` handle with optional read/write concern options. |
| `c.create_collection(db, name, opts_json = "")` | Creates a collection explicitly. |
| `c.list_collection_names(db, opts_json = "")` / `c.list_collections(db, opts_json = "")` | Lists collection names or full metadata. |
| `c.database_aggregate(db, pipeline_json, opts_json = "")` | Runs a database-level aggregation pipeline. |
| `c.set_server_api(version, strict = false, deprecation_errors = false)` | Enables MongoDB Stable API (`"1"`). |
| `c.is_closed()` / `c.close()` | Inspects or closes the client (also guarded by a GC finalizer). |

### Pool (Thread-Safe)

`Pool` is a `const class` backed by `mongoc_client_pool_t`, so a single `Pool` instance can be captured directly by `spawn` tasks and shared across HTTP/WebSocket worker loops. Call `pool.pop()` to check out a `Client`; calling `defer c.close()` (or letting GC finalize it) pushes the connection back into the pool instead of destroying it.

```avant
pool = mongo.connect_pool("mongodb://127.0.0.1:27017/?replicaSet=rs0&maxPoolSize=32") else e {
  panic(e.message())
}
defer pool.close()

task = spawn {
  if c = pool.pop() {
    defer c.close() // returns client to pool
    _ = c.ping()
  }
  0
}
```

| Method | Description |
| --- | --- |
| `mongo.connect_pool(uri)` / `Pool.connect(uri)` | Creates a thread-safe `mongoc_client_pool_t`. |
| `pool.pop(): Client \| MongoError` | Checks out a `Client` from the pool (`c.close()` returns it). |
| `pool.watch(db, coll, pipeline_json = "{\"pipeline\": []}", opts_json = "")` | Opens a collection `ChangeStream` that owns its popped `Client` and returns it to the pool on `cs.close()`. |
| `pool.set_server_api(version, strict = false, deprecation_errors = false)` | Configures Stable API on the pool before the first `pop()`. |
| `pool.is_closed()` / `pool.close()` | Closes the pool safely (active popped clients remain valid until returned). |

### Collection CRUD and Indexes

`Collection` exposes the full MongoDB CRUD and index management surface:

| Category | Methods |
| --- | --- |
| Insert | `insert_one(doc_json, opts_json = "")`, `insert_many(docs_json, opts_json = "")` |
| Query | `find(filter_json, opts_json = "")`, `find_one(filter_json, opts_json = "")`, `aggregate(pipeline_json, opts_json = "")`, `distinct(field, filter_json, opts_json = "")` |
| Count | `count_documents(filter_json, opts_json = "")`, `estimated_document_count(opts_json = "")`, `count(filter_json, opts_json = "")` |
| Update / Replace | `update_one(filter, update, opts = "")`, `update_many(filter, update, opts = "")`, `replace_one(filter, replacement, opts = "")` |
| Delete | `delete_one(filter, opts = "")`, `delete_many(filter, opts = "")` |
| Atomic Find-and-Modify | `find_one_and_delete(filter, opts = "")`, `find_one_and_replace(filter, replacement, opts = "")`, `find_one_and_update(filter, update, opts = "")` |
| Raw BSON `Bytes` Fast Path | `insert_one_bson`, `find_bson`, `find_one_bson`, `replace_one_bson`, `update_one_bson`, `update_many_bson`, `find_one_and_update_bson`, `find_one_and_replace_bson`, `find_one_and_delete_bson`, `delete_one_bson`, `delete_many_bson`, `count_documents_bson`, `bulk_write_bson` (zero JSON parsing/formatting via `bson_init_static`) |
| Indexes & Lifecycle | `create_index(keys_json, opts_json = "")`, `drop_index(name, opts_json = "")`, `list_indexes(opts_json = "")`, `drop(opts_json = "")`, `close()` |

### Bulk Writes

Both collection-level `coll.bulk_write(requests_json, opts_json = "")` and MongoDB 8.0 multi-namespace `client.bulk_write(models_json, opts_json = "")` are supported:

```avant
_ = coll.bulk_write("{\"requests\":[{\"insertOne\":{\"document\":{\"x\":1}}},{\"updateOne\":{\"filter\":{\"x\":1},\"update\":{\"$set\":{\"y\":2}}}}]}")
```

### Sessions and Transactions

Attach a `Session` to any CRUD operation or command by passing `"$sessionId": sess.id()` in `opts_json`:

```avant
sess = c.start_session() else e { panic(e.message()) }
defer sess.close()

_ = sess.start_transaction()
opts = "{\"$sessionId\":${sess.id()}}"
_ = coll.insert_one("{\"account\":\"A\",\"delta\":-50}", opts)
_ = coll.insert_one("{\"account\":\"B\",\"delta\":50}", opts)
_ = sess.commit_transaction()
```

Or use `sess.with_transaction((s) { ... }, opts_json = "", max_retries = 5)` for automatic abort on error and automatic retry on `TransientTransactionError` and `UnknownTransactionCommitResult`.

### Change Streams

Watch a collection (`coll.watch`), database (`c.database_watch`), or entire deployment (`c.watch`):

```avant
cs = coll.watch("[]", "{\"fullDocument\":\"updateLookup\"}") else e { panic(e.message()) }
defer cs.close()

if ev = cs.next() {
  print("event: ${ev}\n")
}
token = cs.resume_token()
```

### GridFS

`GridFSBucket` supports both direct binary `Bytes` (`upload_bytes` / `download_bytes`, zero hex overhead, preserves NUL and arbitrary bytes) and hex (`upload_hex` / `download_hex`) APIs:

```avant
bucket = c.gridfs_bucket("app") else e { panic(e.message()) }
defer bucket.close()

id_doc = bucket.upload_bytes("avatar.png", raw_bytes) else e { panic(e.message()) }
downloaded = bucket.download_bytes(id_doc) else e { panic(e.message()) }
_ = bucket.delete_by_id(id_doc)
```

### Client-Side Field-Level Encryption (CSFLE)

`c.client_encryption(kv_db, kv_coll, kms_providers_json)` creates a `ClientEncryption` handle supporting `create_data_key`, `get_key`, `get_keys`, `get_key_by_alt_name`, `add_key_alt_name`, `remove_key_alt_name`, `delete_key`, `encrypt`, `decrypt`, and `rewrap_many_data_key`.

### BSON and URI Utilities

| Function | Description |
| --- | --- |
| `mongo.bson_hex_to_canonical(hex)` | Decodes BSON hex to Canonical Extended JSON. |
| `mongo.bson_hex_to_relaxed(hex)` | Decodes BSON hex to Relaxed Extended JSON. |
| `mongo.bson_extjson_to_hex(json)` | Encodes Extended JSON to uppercase BSON hex. |
| `mongo.unpack_bson_array(raw)` | Splits a concatenated raw BSON cursor `Bytes` buffer into individual BSON document `Bytes` slices with strict length/bounds validation. |
| `mongo.parse_uri(uri)` | Parses a MongoDB connection URI into JSON metadata (with credentials redacted on error). |
| `mongo.last_error_reply()` | Returns the last server error reply document as Extended JSON. |

## Error Handling and Safety

- **Typed structured errors:** Fallible operations return `T | MongoError` with `e.message()`, `e.code`, `e.domain`, and predicates `e.is_duplicate_key()`, `e.is_not_found()`, `e.is_transient_transaction()`, and `e.is_unknown_transaction_commit()`. Connection URI errors redact embedded credentials before surfacing diagnostics.
- **GC safepoint safety:** Every blocking network and teardown call is declared `fun blocking`, releasing Avant's GC safepoint so stop-the-world collections never stall behind MongoDB I/O.
- **Lifecycle safety:** `Client` uses C-side reference counting so child handles (`Collection`, `Session`, `ChangeStream`, `GridFSBucket`, `ClientEncryption`) and pooled `Client`s popped from `Pool` never use-after-free even if closed out of order or finalized by GC. Child handles reject operations cleanly once their parent `Client` is closed.
- **Boundary validation:** All string identifiers (URIs, database/collection/index/field names, filenames, KMS providers) reject embedded NUL bytes before crossing FFI.

## Official MongoDB Specifications Compliance

Verified against `mongodb/specifications` on a live MongoDB 8.0 replica set (`--setParameter enableTestCommands=1 --setParameter acceptApiVersion2=1 --setParameter transactionLifetimeLimitSeconds=20 --setParameter minWaitForStreamingHelloMillis=0`) with `libmongoc2 2.2.2`:

| Official Spec Suite | Passed | Failed | Notes |
| --- | ---: | ---: | --- |
| BSON Corpus | 986 | 0 | 100% |
| BSON Binary Vector | 9 | 0 | 100% (13 skipped) |
| Connection String + URI Options | 354 | 6 | 6 upstream `libmongoc2` (GSSAPI / multi-unix-socket) |
| CRUD (incl. `clientBulkWrite`) | 376 | 8 | 8 MongoDB 8.2+ `rawData` tests |
| Retryable Reads | 214 | 0 | 100% |
| Retryable Writes | 118 | 0 | 100% |
| Change Streams | 68 | 0 | 100% |
| Versioned API (Stable API) | 41 | 0 | 100% |
| GridFS | 30 | 3 | 3 upstream `libmongoc2` rename / orphan-delete cases |
| CSFLE Explicit | 23 | 0 | 100% |
| Sessions | 19 | 0 | 100% |
| Causal Consistency | 18 | 0 | 100% |
| Collection Management | 10 | 0 | 100% |
| Read/Write Concern | 10 | 0 | 100% |
| Run Command | 9 | 1 | 1 failpoint timeout case |

### Combined Spec + Unit Coverage (`mongo.av`)

Compiling `tools/spec_cli.av` with `AVANT_COVERAGE=1` and merging `AVANT_COVERAGE_LCOV` from the official MongoDB Specifications Test Suite with `avant test --coverage`:

| Source | Instrumented Lines Hit (`mongo.av`) | Coverage |
| --- | ---: | ---: |
| Official MongoDB Spec Suite alone | 382 / 512 | 74.61% |
| **Unit tests (`tests/test_mongo.av`) alone** | **100% Stmts / 100% Branch / 100% Funcs / 100% Lines** | **100%** |
| **Combined (Spec ∪ Unit)** | **100%** | **100%** |

## Benchmarks

Measured against local Docker `mongo:8` single-node replica set (`rs0`) with Avant v0.86.0 (`avant compile --release --cpu=native`) against a direct C client using the same `libmongoc2 2.2.2` (`cc -O3 -march=native`), median of 3 rounds:

| Workload | C (`libmongoc2 -O3`) | Avant JSON (`--release`) | Avant Raw BSON (`*_bson`) | Raw BSON / C |
| --- | ---: | ---: | ---: | ---: |
| `insert_one` (ops/s) | 232 | 241 (1.04×) | 229 | **0.99×** |
| `find_one` (ops/s) | 3,997 | 3,745 (0.94×) | 3,929 | **0.98×** |
| `update_one` (ops/s) | 209 | 226 (1.08×) | 241 | **1.15×** |
| `bulk_write` batch-50 (docs/s) | 6,982 | 7,132 (1.02×) | 6,472 | **0.93×** |
| 8-thread `Pool` `insert+find` (ops/s) | 1,131 | 1,280 (1.13×) | 1,259 | **1.11×** |
| Peak RSS (`VmHWM`) | 12.0 MiB | 16.0 MiB | 16.9 MiB | 1.4× |

Single-node replica-set writes are heavily dominated by WiredTiger journal `fsync` (~4 ms/write); on a zero-disk TCP loopback MongoDB wire server isolating client/driver overhead, Raw BSON (`*_bson`) runs **1.16×** faster than JSON on `insert_one` (260 ms vs 301 ms for 5,000 ops), **1.15×** faster on `find_one` (266 ms vs 305 ms for 5,000 ops), and **1.38×** faster on `bulk_write` batch-50 (128 ms vs 176 ms for 1,000 batches / 50,000 docs). In a dedicated 9-round live `bulk_write` batch-50 run smoothing WiredTiger journal checkpoint variance, Raw BSON averaged **7,152 docs/s** (1.06× of C's 6,746 docs/s mean and +3.2% over JSON's 6,929 docs/s mean).

For latency-sensitive workloads that want to avoid JSON parsing and formatting overhead on the wire, use the 13 raw BSON `Bytes` fast paths (`insert_one_bson`, `find_one_bson`, `find_bson`, `replace_one_bson`, `update_one_bson`, `update_many_bson`, `find_one_and_update_bson`, `find_one_and_replace_bson`, `find_one_and_delete_bson`, `delete_one_bson`, `delete_many_bson`, `count_documents_bson`, `bulk_write_bson`) together with [`avant-bson`](https://github.com/avant-lang/bson) (pure-Avant BSON encoding/decoding at **1.02×–1.45×** of C `libbson2`).

Reproduce locally against any running MongoDB replica set:

```sh
MONGODB_URI="mongodb://127.0.0.1:27017/?replicaSet=rs0" sh bench/run.sh
```

## Testing and CI

- **Offline unit & wire-protocol suite (452 assertions, 100% Stmts / 100% Branch / 100% Funcs / 100% Lines coverage of `mongo.av`):**
  ```sh
  avant test --coverage --coverage-full-lines
  ```
- **Mutation testing gate (43/44 = 97% killed on `mongo.av`):**
  ```sh
  avant test --mutate --jobs 4 --mutate-filter /mongo.av --mutate-min 95 tests/test_mongo.av
  ```
- **Live MongoDB 8.0 integration suite:**
  ```sh
  MONGODB_URI="mongodb://127.0.0.1:27017/?replicaSet=rs0" avant run tests/live_mongo.av
  ```
- **CI:** `.github/workflows/ci.yml` runs a `unit` job (format check, 100% offline coverage, `--mutate-min 95` gate, Codecov `unit` upload) and a 4-topology `live` MongoDB 8.0 matrix (`standalone`, `replicaset`, `sharded`, `load-balanced` via HAProxy + `mongos` `loadBalancerPort=27020` `send-proxy-v2`), executing `tests/live_mongo.av` on every topology and the official MongoDB Specifications Test Suite with `AVANT_COVERAGE=1` on `replicaset`.

## License

MIT
