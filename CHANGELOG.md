# avant-mongo Changelog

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
