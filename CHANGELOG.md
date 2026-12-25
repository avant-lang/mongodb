# avant-mongo Changelog

## 0.3.0 - 2026-12-25

### Added

* **Public `unpack_bson_array` helper (`mongo.av`):** exported `mongo.unpack_bson_array(raw: Bytes): Array(Bytes) | MongoError` to split concatenated raw BSON cursor buffers into individual document `Bytes` slices with strict length and bounds validation.
* **4-topology MongoDB 8.0 CI matrix (`.github/workflows/ci.yml`, `tests/live_mongo.av`):** split CI into a `unit` job (format check, 100% coverage, `--mutate-min 95` gate, Codecov `unit` upload) and a 4-topology `live` matrix (`standalone`, `replicaset`, `sharded`, and `load-balanced` via HAProxy + `mongos` `loadBalancerPort=27020` `send-proxy-v2`) with retryable Docker image pulls, SHA-256 verified downloads (`libmongocrypt 1.17.0`, `mongo-c-driver 2.2.2`, `avant v0.86.0`), and the official MongoDB Specifications Test Suite + Codecov `spec` upload on `replicaset`.

### Changed

* **Zero-copy BSON fast-path optimizations (`c/avant_mongo_shim.c`):** eliminated heap `bson_copy` allocations for non-session BSON options in `parse_bson_opts_for` and non-`bypassDocumentValidation` options in `execute_bulk_write_bson`, moved `avant_mongo_find_bson` to a single contiguous `AvantMongoBytes` allocation with a zero-allocation static sentinel on empty cursors, and replaced per-call empty-doc allocations with a static `g_empty_bson[5]` view (`find_one` improved to `3,929 ops/s` = `0.98×` of C `libmongoc2`, `update_one` `1.15×`, 8-thread `Pool` `1.11×`, peak RSS `16.9 MiB`).
* **100% unit coverage & 97% mutation score (`mongo.av`, `tests/test_mongo.av`):** removed dead branches in `Session.id`, `Session.with_transaction`, and `Pool.watch` (shared `Collection.watch_owned`) and expanded offline tests to 452 assertions reaching **100% Stmts / 100% Branch / 100% Funcs / 100% Lines** coverage on `mongo.av` (`0` uncovered lines) and **43/44 = 97%** mutation score.

### Fixed

* **C shim bounds & OOM hardening (`c/avant_mongo_shim.c`):** clamped `avant_mongo_find_bson` payload growth to `min(INT64_MAX, SIZE_MAX - sizeof(AvantMongoBytes))` and added an explicit `NULL` check after `bson_copy(opts)` in `avant_mongo_find_one_bson`.
* **README install URL & docs (`README.md`):** corrected the `avant.toml` git dependency URL to `https://github.com/avant-lang/mongodb.git`, documented `mongo.unpack_bson_array`, and refreshed benchmark, coverage, and CI documentation.

## 0.2.0 - 2026-12-24

### Added

* **Structured `MongoError` (`mongo.av`, `c/avant_mongo_shim.c`):** added `code: Int`, `domain: Int`, `transient_tx: Bool`, `unknown_commit: Bool`, `is_duplicate_key()`, `is_not_found()`, `is_transient_transaction()`, and `is_unknown_transaction_commit()` on `MongoError`.
* **Transactions & Change Streams (`mongo.av`):** added `Session.with_transaction(...)` with automatic retry handling for `TransientTransactionError` / `UnknownTransactionCommitResult` and `Pool.watch(...)` for pooled Change Streams.
* **Raw BSON `Bytes` CRUD fast paths (`mongo.av`, `c/avant_mongo_shim.c`):** added 13 zero-JSON-roundtrip `*_bson` methods (`insert_one_bson`, `find_one_bson`, `find_bson`, `replace_one_bson`, `update_one_bson`, `update_many_bson`, `find_one_and_update_bson`, `find_one_and_replace_bson`, `find_one_and_delete_bson`, `delete_one_bson`, `delete_many_bson`, `count_documents_bson`, `bulk_write_bson`) with single-allocation `bytes_from_bson` replies and static `{limit: 1}` options, pairing directly with `avant-bson` at `0.96×`–`1.05×` of C `libmongoc2`.
* **Mutation testing gate (`.github/workflows/ci.yml`, `tests/test_mongo.av`):** expanded standalone unit coverage to 99% lines / 100% branches / 100% functions (437 assertions) and added `--mutate-filter /mongo.av --mutate-min 90` (39/42 = 92% killed) to CI.

### Fixed

* **GC rooting across blocking FFI (`mongo.av`):** kept `self` live across all `fun blocking` FFI calls on `Collection`, `Session`, `ChangeStream`, `GridFSBucket`, `Client`, `ClientEncryption`, and `Pool` so GC finalization can never free an in-flight handle during a blocking call.
* **C shim hardening (`c/avant_mongo_shim.c`):** added NULL handle/string and negative-length guards across all exported entrypoints and BSON/JSON parsers, bounded APM `events_buf` at 16 MiB with overflow guards and sensitive-command body redaction, routed `avant_mongo_pool_new` and `://`/`@` URI errors through credential redaction, preserved structured error codes via `set_bson_err` across count/collection/index/bulkWrite paths, cleared stale `g_last_reply` on non-BSON errors, aborted failed GridFS upload streams cleanly, and added `"new"` / `"returnDocument": "after"` parity to JSON `find_and_modify`.

### Changed

* Updated `README.md` with Avant v0.86.0 JSON and raw BSON benchmark tables vs C `libmongoc2` and upgraded `.github/workflows/ci.yml` to trigger on `master` with SHA-pinned `actions/checkout` `v7.0.1` and `actions/cache` `v6.1.0`.

## 0.1.0 - 2026-12-21

### Added

* Initial MongoDB driver backed by `libmongoc2 2.2.2` with standalone `Client`, thread-safe `Pool`, CRUD, indexes, bulk writes, sessions, GridFS, CSFLE, benchmarks (`0.92×`–`1.23×` of C), and official MongoDB Specifications Test Suite CI.
