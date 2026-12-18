# mongo

A fast, type-safe MongoDB driver for [Avant](https://github.com/avant-lang/avant) backed by [mongo-c-driver](https://github.com/mongodb/mongo-c-driver) (`libmongoc2` and `libbson2`) via Avant's native C FFI. Documents and options are exchanged as JSON / Extended JSON strings (composing directly with `std.json`), and all blocking network calls release the GC safepoint via `blocking`.

## Quick Example

```avant
import mongo

fn main {
  if client = mongo.connect("mongodb://127.0.0.1:27017") {
    defer client.close()
    if coll = client.collection("mydb", "users") {
      defer coll.close()
      _ = coll.insert_one("{\"name\": \"Ada\", \"role\": \"admin\"}")
      if docs = coll.find("{\"role\": \"admin\"}") {
        puts(docs)
      } else e {
        puts("find failed: ${e.message()}")
      }
    } else e {
      puts("collection failed: ${e.message()}")
    }
  } else e {
    puts("connect failed: ${e.message()}")
  }
}
```

---

## Table of Contents

- [Features](#features)
- [Requirements and Installation](#requirements-and-installation)
- [Connecting and Client Lifecycle](#connecting-and-client-lifecycle)
  - [URI Options, TLS, and Timeouts](#uri-options-tls-and-timeouts)
  - [URI Parsing and Credential Redaction](#uri-parsing-and-credential-redaction)
  - [Versioned Server API](#versioned-server-api)
- [Collections and CRUD](#collections-and-crud)
  - [Reading and Writing Documents](#reading-and-writing-documents)
  - [Counts, Distinct, Aggregation, and Commands](#counts-distinct-aggregation-and-commands)
  - [Bulk Writes](#bulk-writes)
- [Collection and Index Management](#collection-and-index-management)
- [Sessions and Transactions](#sessions-and-transactions)
- [Change Streams](#change-streams)
- [GridFS](#gridfs)
- [Explicit Client-Side Field Level Encryption (CSFLE)](#explicit-client-side-field-level-encryption-csfle)
- [BSON and Extended JSON Utilities](#bson-and-extended-json-utilities)
- [APM Command Monitoring](#apm-command-monitoring)
- [Error Handling](#error-handling)
- [Concurrency, Lifetimes, and Safety](#concurrency-lifetimes-and-safety)
- [Testing and Official MongoDB Spec Suites](#testing-and-official-mongodb-spec-suites)
- [Contributing](#contributing)
- [License](#license)

---

## Features

- Full collection and database CRUD (`insert_one`, `insert_many`, `find`, `find_one`, `find_one_and_delete`, `find_one_and_replace`, `find_one_and_update`, `update_one`, `update_many`, `replace_one`, `delete_one`, `delete_many`, `count_documents`, `estimated_document_count`, `count`, `distinct`, `aggregate`, `database_aggregate`, `bulk_write`, `run_command`, `ping`, `drop`).
- MongoDB 8.0 client-level `Client.bulk_write` across namespaces.
- Explicit sessions (causal consistency and snapshot reads) and multi-document ACID transactions.
- Collection management (`create_collection`, `list_collection_names`, `list_collections`) and index management (`create_index`, `drop_index`, `list_indexes`).
- Versioned Server API (`Client.set_server_api`).
- Change streams at collection, database, and client scope (`watch`, `next`, `resume_token`).
- GridFS buckets (`upload_hex`, `download_hex`, `delete_by_id`, `find`).
- Explicit Client-Side Field Level Encryption (CSFLE) when `libmongoc2` is built with `libmongocrypt`.
- BSON corpus and Extended JSON conversion utilities plus URI parsing with credential-redacted error reporting.
- APM `command_started` event capture (`connect_with_apm`, `take_events`).

---

## Requirements and Installation

- **Avant** `>= 0.59.0`
- **`libmongoc-dev`** providing `pkg-config` packages `mongoc2` and `bson2` (plus `libmongocrypt` support compiled into `libmongoc2` if you use explicit CSFLE at runtime).

Add `mongo` to your project's `avant.toml` and opt in to its C shim under `[link]`:

```toml
[dependencies]
mongo = { git = "https://github.com/avant-lang/mongo.git", rev = "v0.1.0" }

[link]
mongo = "source"
```

Then fetch dependencies:

```sh
avant fetch
```

---

## Connecting and Client Lifecycle

Use `mongo.connect(uri)` (or `mongo.Client.connect(uri)`) to create a `Client`. Connections are lazy; call `client.ping(db: "admin")` to force a server round-trip.

```avant
if client = mongo.connect("mongodb://127.0.0.1:27017") {
  defer client.close()
  if _ = client.ping() {
    puts("connected")
  } else e {
    puts("ping failed: ${e.message()}")
  }
} else e {
  puts("connect failed: ${e.message()}")
}
```

Use `client.is_closed()` to check handle state and `client.close()` to release resources immediately (idempotent).

### URI Options, TLS, and Timeouts

There is no separate TLS or timeout builder API; pass standard MongoDB URI options parsed by `libmongoc2` (such as `tls=true`, `tlsCAFile`, `connectTimeoutMS`, `socketTimeoutMS`, and `serverSelectionTimeoutMS`). Per-operation `maxTimeMS` and `writeConcern` (`w`, `j`/`journal`, `wtimeoutMS`/`wtimeout`) are passed via `opts_json`.

Both `connect` and `parse_uri` validate SOCKS5 proxy options (`proxyHost`, `proxyPort` in `1..65535`, `proxyUsername`/`proxyPassword` of 1–255 bytes required together, no duplicates, and `proxyHost` required when any other proxy option is set) and restrict `srvAllowedHostsSuffix` to `mongodb+srv://`.

### URI Parsing and Credential Redaction

`mongo.parse_uri(uri): String | MongoError` parses a connection string into Relaxed Extended JSON (`hosts`, `database`, `username`, `password`, `authSource`, `authMechanism`, `options`, `credentials`, `compressors`, `readPreference`, `readPreferenceTags`, `maxStalenessSeconds`, `writeConcern`, `readConcernLevel`).

When URI parsing fails (in `connect` or `parse_uri`), `libmongoc2` error messages that could echo sensitive URI components are redacted to `"invalid MongoDB URI"`. Note that on *success*, `parse_uri` returns the parsed `username` and `password` fields as part of its JSON output.

### Versioned Server API

Call `client.set_server_api(version, strict: false, deprecation_errors: false)` before running operations:

```avant
_ = client.set_server_api("1", strict: true, deprecation_errors: true)
```

---

## Collections and CRUD

There are no separate `Database` or `Cursor` classes. Obtain a `Collection` via `client.collection(db, name, opts_json: "")`, where `opts_json` accepts `writeConcern`, `readConcern` (`level`), and `readPreference` (`mode`).

All document replies are returned as **Canonical Extended JSON** strings (except `parse_uri` and `bson_hex_to_relaxed`). Methods returning multiple documents (`find`, `aggregate`, `database_aggregate`, `GridFSBucket.find`) eagerly drain the cursor into a JSON array string (`[...]`).

### Reading and Writing Documents

| Method | Input / Notes | Return Type |
| --- | --- | --- |
| `insert_one(doc_json, opts_json: "")` | Single document JSON | `String \| MongoError` |
| `insert_many(wrapped_docs_json, opts_json: "")` | Expects `{"documents": [...]}` | `String \| MongoError` |
| `find(filter_json: "{}", opts_json: "")` | Drains full cursor into `[...]` | `String \| MongoError` |
| `find_one(filter_json: "{}")` | Calls `find(filter_json, "{\"limit\": 1}")` (returns `[...]` of 0 or 1 docs) | `String \| MongoError` |
| `find_one_and_delete(filter_json, opts_json: "")` | Supports `sort`, `projection`, `maxTimeMS`, etc. | `String \| MongoError` |
| `find_one_and_replace(filter_json, replacement_json, opts_json: "")` | Supports `upsert`, `returnDocument` (`"After"`), `bypassDocumentValidation`, etc. | `String \| MongoError` |
| `find_one_and_update(filter_json, update_json, opts_json: "")` | Same options as `find_one_and_replace` | `String \| MongoError` |
| `update_one(filter_json, update_json, opts_json: "")` | Updates first matching document | `String \| MongoError` |
| `update_many(filter_json, update_json, opts_json: "")` | Updates all matching documents | `String \| MongoError` |
| `replace_one(filter_json, replacement_json, opts_json: "")` | Replaces first matching document | `String \| MongoError` |
| `delete_one(filter_json, opts_json: "")` | Deletes first matching document | `String \| MongoError` |
| `delete_many(filter_json, opts_json: "")` | Deletes all matching documents | `String \| MongoError` |

```avant
_ = coll.insert_many("{\"documents\": [{\"x\": 1}, {\"x\": 2}]}")
_ = coll.update_one("{\"x\": 1}", "{\"$set\": {\"label\": \"first\"}}")
_ = coll.delete_many("{\"x\": {\"$gt\": 1}}")
```

### Counts, Distinct, Aggregation, and Commands

- `coll.count_documents(filter_json: "{}", opts_json: ""): Int | MongoError`
- `coll.estimated_document_count(opts_json: ""): Int | MongoError`
- `coll.count(filter_json: "{}", opts_json: ""): String | MongoError` (legacy count command reply)
- `coll.distinct(field, filter_json: "{}", opts_json: ""): String | MongoError` (full command reply JSON)
- `coll.aggregate(pipeline_json, opts_json: ""): String | MongoError` (returns `[...]`)
- `client.database_aggregate(db, pipeline_json, opts_json: ""): String | MongoError` (returns `[...]`)
- `client.run_command(db, cmd_json): String | MongoError` (to run with a session, include `"$sessionId"` inside `cmd_json`)
- `coll.drop(opts_json: ""): Void | MongoError`

### Bulk Writes

- **Collection bulk write:** `coll.bulk_write(wrapped_requests_json, opts_json: "")` expects `{"requests": [...]}` containing `insertOne`, `updateOne`, `updateMany`, `replaceOne`, `deleteOne`, or `deleteMany` operations.
- **MongoDB 8.0 client-level bulk write:** `client.bulk_write(wrapped_models_json, opts_json: "")` expects `{"models": [...]}` where each model specifies `"namespace": "db.coll"`. `opts_json` supports `ordered`, `bypassDocumentValidation`, `verboseResults`, `let`, `comment`, `writeConcern`, and `$sessionId`. Returns `{acknowledged, insertedCount, upsertedCount, matchedCount, modifiedCount, deletedCount, insertResults?, updateResults?, deleteResults?}`.

---

## Collection and Index Management

- `client.create_collection(db, name, opts_json: ""): Void | MongoError`
- `client.list_collection_names(db, opts_json: ""): String | MongoError` (returns `{"names": [...]}`)
- `client.list_collections(db, opts_json: ""): String | MongoError` (returns `{"documents": [...]}`)
- `coll.create_index(keys_json, opts_json: ""): String | MongoError` (`sessionId`, `writeConcern`, and `commitQuorum` are split into command options; remaining keys go to index options)
- `coll.drop_index(name, opts_json: ""): Void | MongoError`
- `coll.list_indexes(opts_json: ""): String | MongoError` (returns `{"documents": [...]}`)

---

## Sessions and Transactions

Create an explicit session with `client.start_session(opts_json: "")` (`opts_json` supports `causalConsistency` and `snapshot`). Attach the session to operations by passing `"$sessionId": <session.id()>` inside `opts_json` (or inside `cmd_json` for `run_command`).

```avant
if sess = client.start_session("{\"causalConsistency\": true}") {
  defer sess.close()
  sid = sess.id()
  _ = sess.start_transaction()
  if _ = coll.insert_one("{\"item\": \"book\"}", "{\"$sessionId\": ${sid}}") {
    _ = sess.commit_transaction()
  } else _ {
    _ = sess.abort_transaction()
  }
}
```

- `start_transaction(opts_json: "")` supports `readConcern` (`level`), `writeConcern`, and `readPreference` (`mode`).
- Active sessions live in a process-wide, generation-tagged table of **255** slots. Each lookup verifies that the session is open, matches its generation, and belongs to the same `Client`.

---

## Change Streams

Watch changes on a collection (`coll.watch`), database (`client.database_watch`), or entire deployment (`client.watch`). All default `pipeline_json` to `"{\"pipeline\": []}"`.

- `cs.next(): String? | MongoError` — returns the Canonical Extended JSON event, `nil` when no event is currently ready, or `MongoError`.
- `cs.resume_token(): String?` — returns the current resume token as Canonical Extended JSON, if available.
- `cs.is_closed()` and `cs.close()`.

```avant
if cs = coll.watch() {
  defer cs.close()
  if ev = cs.next() {
    if doc = ev {
      puts(doc)
    }
  } else e {
    puts("watch error: ${e.message()}")
  }
}
```

---

## GridFS

Open a bucket with `client.gridfs_bucket(db, opts_json: "")`:

- `bucket.upload_hex(filename, data_hex, opts_json: ""): String | MongoError` — streams decoded bytes and returns `{"_id": <value>}`.
- `bucket.download_hex(id_doc_json): String | MongoError` — expects `{"_id": <value>}` and returns an uppercase hex string. Enforces a **64 MiB** limit.
- `bucket.delete_by_id(id_doc_json): Void | MongoError` — expects `{"_id": <value>}`.
- `bucket.find(filter_json: "{}", opts_json: ""): String | MongoError` — returns a JSON array string of matching file documents.

Both `download_hex` and `delete_by_id` reject `_id` documents containing any `$`-prefixed key (`"FileNotFound: query operator in file id"`).

---

## Explicit Client-Side Field Level Encryption (CSFLE)

Create a `ClientEncryption` handle using `client.client_encryption(kv_db, kv_coll, kms_providers_json)` (uses `client` as the key-vault client). Requires `libmongoc2` compiled with `libmongocrypt` at runtime; otherwise `client_encryption` returns `MongoError`.

Single BSON values and key IDs are wrapped as `{"v": <value>}` in Canonical Extended JSON. Methods:

- `create_data_key(kms_provider, opts_json: "")` (`masterKey`, `keyAltNames`, `keyMaterial`)
- `get_key(keyid_doc_json)` / `get_key_by_alt_name(alt_name)` (return `"null"` when not found)
- `get_keys()` (returns `{"documents": [...]}`)
- `add_key_alt_name(keyid_doc_json, alt_name)` / `remove_key_alt_name(keyid_doc_json, alt_name)` (return `"null"` when not found)
- `delete_key(keyid_doc_json)`
- `encrypt(val_doc_json, opts_json)` (`keyId`, `keyAltName`, `algorithm`, `contentionFactor`, `queryType`)
- `decrypt(ct_doc_json)` (returns `{"v": <plaintext>}`)
- `rewrap_many_data_key(filter_json, opts_json: "")` (`provider`, `masterKey`)

---

## BSON and Extended JSON Utilities

- `mongo.bson_hex_to_canonical(hex): String | MongoError`
- `mongo.bson_hex_to_relaxed(hex): String | MongoError`
- `mongo.bson_extjson_to_hex(extjson): String | MongoError` (returns uppercase hex, rejects legacy numeric `$date` values, and preserves `\u0000` inside `{"$code": "..."}` documents)

---

## APM Command Monitoring

Connect with `mongo.connect_with_apm(uri)` (or `Client.connect_with_apm`) to capture `command_started` events (`commandName`, `databaseName`, and `command` as Canonical Extended JSON). Call `client.take_events(): String | MongoError` to drain and return buffered events as a JSON array string. Only `command_started` is recorded (no `command_succeeded`, `command_failed`, or SDAM/CMAP callbacks).

---

## Error Handling

All fallible calls return `T | MongoError`, where `MongoError` is an `Error` struct with `msg: String` and `message(): String` (backed by a 512-byte thread-local buffer, so messages truncate at 511 bytes).

`MongoError` does not expose numeric error codes or `errorLabels` directly. Immediately after a failed call on the same thread, call `mongo.last_error_reply(): String` to retrieve the Canonical Extended JSON of the last server error reply document (truncated at 16,383 bytes).

---

## Concurrency, Lifetimes, and Safety

- **Single-client, not thread-safe for sharing:** All six classes (`Client`, `Collection`, `Session`, `ChangeStream`, `GridFSBucket`, `ClientEncryption`) are mutable `pub class` handles wrapping a single `mongoc_client_t *` (not `mongoc_client_pool_t`). Do not share a `Client` or its derived handles concurrently across threads; create one `Client` per task when needed.
- **GC safepoints:** All blocking network calls and handle destructors use `fun blocking` FFI so concurrent Avant tasks and garbage collection do not stall.
- **Lifetimes and cleanup:** Every handle registers a `gc.finalize` callback and exposes an idempotent `close()`. Prefer `defer handle.close()` for deterministic cleanup. Child handles retain both an Avant reference to `Client` and a C-level reference count so closing or GC-ing a parent early cannot cause use-after-free. Closing `Client` marks all child handles closed (`is_closed() == true`) so further operations return `MongoError`.
- **NUL-byte validation:** C-string parameters (`uri`, `db`, `name`, `field`, `filename`, `version`, `kv_db`, `kv_coll`, `kms_provider`, `alt_name`) reject embedded NUL bytes with `MongoError`. JSON payloads are passed with explicit byte lengths.

---

## Testing and Official MongoDB Spec Suites

Unit and in-process wire-protocol tests (**184/184 passed**, **100% Stmts / Branch / Funcs / Lines** coverage on `mongo.av`):

```sh
avant test --coverage
```

Official `mongodb/specifications` suites (`tools/spec_cli.av`, `tools/run_spec_tests.py`, `tools/run_unified_spec.py`) verified against a live MongoDB `8.0.4` replica set:

| Official Suite | Passed | Failed |
| --- | ---: | ---: |
| **BSON Corpus** (`source/bson-corpus/tests/*.json`) | **986 / 986 (100%)** | **0** |
| **BSON Binary Vector** (`source/bson-binary-vector/tests/*.json`) | **9 / 9 (100%)** | **0** |
| **Unified CRUD + Client BulkWrite** (`source/crud/tests/unified/*.json`) | **384 / 384 (100%)** | **0** |
| **Retryable Reads** (`source/retryable-reads/tests/unified/*.json`) | **169 / 169 (100%)** | **0** |
| **Retryable Writes** (`source/retryable-writes/tests/unified/*.json`) | **118 / 118 (100%)** | **0** |
| **Change Streams** (`source/change-streams/tests/unified/*.json`) | **66 / 66 (100%)** | **0** |
| **Client-Side Encryption (Explicit CSFLE, local KMS)** (`source/client-side-encryption/tests/unified/*.json`) | **23 / 23 (100%)** | **0** |
| **Sessions (incl. Snapshot Sessions)** (`source/sessions/tests/*.json`) | **19 / 19 (100%)** | **0** |
| **Causal Consistency** (`source/causal-consistency/tests/*.json`) | **18 / 18 (100%)** | **0** |
| **Collection Management** (`source/collection-management/tests/*.json`) | **10 / 10 (100%)** | **0** |
| **Read/Write Concern Operations** (`source/read-write-concern/tests/operation/*.json`) | **10 / 10 (100%)** | **0** |
| **Index Management** (`source/index-management/tests/*.json`) | **1 / 1 (100% non-Atlas-Search)** | **0** |
| **Versioned API** (`source/versioned-api/tests/*.json`) | **40 / 41 (97.6%)** | **1** (`testDeprecationInVersion2` requires `acceptApiVersion2=true`) |
| **Transactions** (`source/transactions/tests/unified/*.json`) | **144 / 151 (95.4%)** | **7** (4 MongoDB 8.2+ backpressure + 3 secondary read-pref error tests) |
| **GridFS** (`source/gridfs/tests/*.json`) | **30 / 33 (90.9%)** | **3** |
| **Connection String + URI Options** | **354 / 360 (98.3%)** | **6** (upstream `libmongoc2` 2.2.2 parser quirks) |

Run the spec suites with:

```sh
avant compile tools/spec_cli.av /tmp/avant_mongo_spec_cli --release
python3 tools/run_spec_tests.py --suite all
python3 tools/run_unified_spec.py --suite all --uri "mongodb://127.0.0.1:27017/?replicaSet=rs0"
```

---

## Contributing

Contributions are welcome. Please open an issue before starting significant work.

```sh
git clone https://github.com/avant-lang/mongo
cd mongo
avant test --coverage
```

---

## License

MIT — see [LICENSE](LICENSE).
