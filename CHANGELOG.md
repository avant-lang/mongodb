# avant-mongo Changelog

## 0.2.0 - 2026-12-22

### Added

* **Structured `MongoError` (`mongo.av`, `c/avant_mongo_shim.c`):** added `code: Int`, `domain: Int`, `labels: Array(String)`, `has_label(...)`, and `is_duplicate_key()` on `MongoError`.
* **Transactions & Change Streams (`mongo.av`):** added `Session.with_transaction(...)` with automatic retry handling for `TransientTransactionError` / `UnknownTransactionCommitResult` and `Pool.watch(...)` for pooled Change Streams.
* **Raw BSON `Bytes` CRUD fast paths (`mongo.av`, `c/avant_mongo_shim.c`):** added 12 zero-JSON-roundtrip `*_bson` methods (`insert_one_bson`, `find_one_bson`, `find_bson`, `update_one_bson`, `find_one_and_update_bson`, `replace_one_bson`, `delete_one_bson`, `bulk_write_bson`, etc.) pairing directly with `avant-bson`.

### Changed

* Updated `README.md` with raw BSON fast-path notes and upgraded `.github/workflows/ci.yml` to trigger on `master` with SHA-pinned `actions/checkout` `v7.0.1` and `actions/cache` `v6.1.0`.

## 0.1.0 - 2026-12-21

### Added

* Initial MongoDB driver backed by `libmongoc2 2.2.2` with standalone `Client`, thread-safe `Pool`, CRUD, indexes, bulk writes, sessions, GridFS, CSFLE, benchmarks (`0.92×`–`1.23×` of C), and official MongoDB Specifications Test Suite CI.
