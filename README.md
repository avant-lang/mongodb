# avant-mongo

A fast, type-safe MongoDB client for Avant backed by [mongo-c-driver](https://github.com/mongodb/mongo-c-driver) (`libmongoc2` + `libbson2`) via Avant's native C FFI. Documents and options are exchanged as JSON / Extended JSON strings (composing directly with `std.json`), and all blocking network calls release the GC safepoint via `blocking`.

## Features

- Full Collection & Database CRUD (`insert_one`, `insert_many`, `find`, `find_one`, `find_one_and_delete`, `find_one_and_replace`, `find_one_and_update`, `update_one`, `update_many`, `replace_one`, `delete_one`, `delete_many`, `count`, `count_documents`, `estimated_document_count`, `distinct`, `aggregate`, `database_aggregate`, `bulk_write`, `run_command`, `ping`, `drop`)
- MongoDB 8.0 Client-Level `Client.bulk_write`
- Explicit Sessions (including snapshot & causal consistency) & Multi-Document ACID Transactions (`Client.start_session`, `start_transaction`, `commit_transaction`, `abort_transaction`)
- Explicit Client-Side Field Level Encryption (`Client.client_encryption` via `libmongocrypt`: `create_data_key`, `get_key`, `get_keys`, `get_key_by_alt_name`, `add_key_alt_name`, `remove_key_alt_name`, `delete_key`, `encrypt`, `decrypt`, `rewrap_many_data_key`)
- Versioned Server API (`Client.set_server_api`), Collection Management (`create_collection`, `list_collection_names`, `list_collections`), and Index Management (`create_index`, `drop_index`, `list_indexes`)
- Change Streams (`Collection.watch`, `Client.database_watch`, `Client.watch`, `next`, `resume_token`)
- GridFS (`Client.gridfs_bucket`, `upload_hex`, `download_hex`, `delete_by_id`, `find`)
- BSON Corpus & Extended JSON utilities (`bson_hex_to_canonical`, `bson_hex_to_relaxed`, `bson_extjson_to_hex`) and Credential-Redacted URI Parser (`parse_uri`)
- APM Command-Started Event Capture (`connect_with_apm`, `take_events`)

## Requirements

- Avant `>= 0.59.0`
- `libmongoc-dev` (`pkg-config` packages `mongoc2` and `bson2`)

## Installation

Add `mongo` to your project's `avant.toml` and opt in to its C link:

```toml
[dependencies]
mongo = { git = "https://github.com/avant-lang/avant-mongo.git", tag = "v0.1.0" }

[link]
mongo = "source"
```

Then run `avant fetch`.

## Testing, Coverage & Official MongoDB Spec Suites

Unit & wire-protocol tests (**184/184 passed**, **100% Stmts / Branch / Funcs / Lines** coverage on `mongo.av`):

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

```sh
avant compile tools/spec_cli.av /tmp/avant_mongo_spec_cli --release
python3 tools/run_spec_tests.py --suite all
python3 tools/run_unified_spec.py --suite all --uri "mongodb://127.0.0.1:27017/?replicaSet=rs0"
```

## License

MIT
