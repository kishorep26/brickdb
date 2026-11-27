#!/usr/bin/env bash
# Runs identical SQL scripts through the BrickDB and SQLite command-line tools
# and prints wall-clock times. Requires: python3, sqlite3, and bin/brickdb
# (run `make build` first). Each run uses fresh database files in a new
# temporary directory.
set -euo pipefail
BRICKDB="$(cd "$(dirname "$0")/.." && pwd)/bin/brickdb"
WORK="$(mktemp -d)"
cd "$WORK"
echo "working in $WORK"
python3 - <<'EOF'
import random
random.seed(1)
N = 50000
with open("load.sql", "w") as f:
    f.write("create table kv (k int primary key, grp int, v text);\ncreate index kv_grp on kv (grp);\nbegin;\n")
    for i in range(N):
        f.write(f"insert into kv values ({i}, {i % 100}, 'value-{i:08d}');\n")
    f.write("commit;\n")
with open("point.sql", "w") as f:
    for _ in range(5000):
        f.write(f"select v from kv where k = {random.randrange(N)};\n")
with open("range.sql", "w") as f:
    for _ in range(500):
        lo = random.randrange(N - 100)
        f.write(f"select k, v from kv where k >= {lo} and k < {lo + 100};\n")
with open("agg.sql", "w") as f:
    for _ in range(20):
        f.write("select grp, count(*), max(k) from kv group by grp;\n")
EOF
sqlite3 --version
for run in 1 2 3; do
  for w in load point range agg; do
    bt=$( { /usr/bin/time -p "$BRICKDB" "b$run.db" < "$w.sql" > /dev/null; } 2>&1 | awk '/real/{print $2}')
    st=$( { /usr/bin/time -p sqlite3 "s$run.db" < "$w.sql" > /dev/null; } 2>&1 | awk '/real/{print $2}')
    echo "run$run $w brickdb=${bt}s sqlite=${st}s"
  done
done
"$BRICKDB" -c "select count(*), sum(k) from kv" b1.db
sqlite3 s1.db "select count(*), sum(k) from kv"
