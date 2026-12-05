# avant-mongo

A fast, type-safe MongoDB client for Avant backed by [mongo-c-driver](https://github.com/mongodb/mongo-c-driver) (`libmongoc2` + `libbson2`) via Avant's native C FFI. Documents and options are exchanged as JSON / Extended JSON strings (composing directly with `std.json`), and all blocking network calls release the GC safepoint via `blocking`.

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

## Usage

```avant
import mongo

fn main {
  if c = mongo.connect("mongodb://127.0.0.1:27017") {
    defer c.close()
    _ = c.ping()
    if users = c.collection("app", "users") {
      defer users.close()
      _ = users.insert_one("{\"name\": \"Ada\", \"role\": \"admin\"}")
      puts(users.find("{\"role\": \"admin\"}") ?? "[]")
    }
  }
}
```

## Testing, Coverage & Official MongoDB Spec Suites

Unit & wire-protocol tests (**100% Stmts / Branch / Funcs / Lines** coverage on `mongo.av`):

```sh
avant test --coverage
```

Official `mongodb/specifications` suites (`tools/spec_cli.av`, `tools/run_spec_tests.py`, `tools/run_crud_spec.py`):

- **BSON Corpus (`source/bson-corpus/tests/*.json`):** **986 / 986 (100%)**
- **Unified CRUD (`source/crud/tests/unified/*.json`, live MongoDB 8.0.4 replica set):** **334 / 334 (100%)** of applicable tests (`clientBulkWrite` deferred to Wave 2)
- **Connection String & URI Options (`source/connection-string/tests/*.json`, `source/uri-options/tests/*.json`):** **354 / 360 (98.3%)** (100% of `credential-disclosure`, `proxy-options`, and `srv-options`; remaining 6 are upstream `libmongoc2` 2.2.2 parser limitations on `CANONICALIZE_HOST_NAME:forward` and multiple `.sock` hosts with dotted DB names)

```sh
avant compile tools/spec_cli.av /tmp/avant_mongo_spec_cli --release
python3 tools/run_spec_tests.py --suite all
python3 tools/run_crud_spec.py --uri "mongodb://127.0.0.1:27017/?replicaSet=rs0"
```

## License

MIT
