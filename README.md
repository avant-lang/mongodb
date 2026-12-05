# avant-mongo

A fast, type-safe MongoDB client for Avant backed by [mongo-c-driver](https://github.com/mongodb/mongo-c-driver) (`libmongoc2` + `libbson2`) via Avant's native C FFI. Documents are exchanged as JSON strings (composing directly with `std.json`), and all blocking network calls release the GC safepoint via `blocking`.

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

## Testing & Coverage

```sh
avant test --coverage
```

The test suite runs an in-process MongoDB Wire Protocol (`OP_QUERY` + `OP_MSG` + BSON) loopback server so every `libmongoc2`/`libbson2` code path and error path is verified deterministically with 100% coverage.

## License

MIT
