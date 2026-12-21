#!/bin/sh
set -eu

DIR=$(cd "$(dirname "$0")/.." && pwd)
COMPILER=${AVANT_COMPILER:-"$DIR/../avant/bin/avant-c-release"}
if [ ! -x "$COMPILER" ]; then
  COMPILER=${AVANT_COMPILER:-"$DIR/../avant/bin/avant-c-llvm"}
fi

MONGODB_URI=${MONGODB_URI:-"mongodb://127.0.0.1:27017/?replicaSet=rs0"}
export MONGODB_URI

OUT=$(mktemp -d /tmp/avant-mongo-bench.XXXXXX)
trap 'rm -rf "$OUT"' EXIT

"$COMPILER" compile "$DIR/bench/bench_avant.av" "$OUT/bench_avant" --release --cpu=native
cc -O3 -march=native "$DIR/bench/bench_c.c" $(pkg-config --cflags --libs mongoc2 bson2) -lpthread -o "$OUT/bench_c"

echo "Running 3 rounds against $MONGODB_URI..."
for r in 1 2 3; do
  echo "--- Round $r ---"
  "$OUT/bench_c"
  "$OUT/bench_avant"
done
