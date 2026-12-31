#!/usr/bin/env bash
# Runs a three-node BrickDB cluster on this machine as three separate
# processes, kills the leader with SIGKILL in the middle of a write workload,
# and checks that nothing acknowledged was lost.
#
#   scripts/cluster_demo.sh            build, run, print a summary, clean up
#   KEEP=1 scripts/cluster_demo.sh     leave the cluster running to explore with psql
#
# Needs: go, psql. Uses ports 15431-15433 (SQL) and 17001-17003 (replication).
set -euo pipefail

cd "$(dirname "$0")/.."
command -v psql >/dev/null || { echo "psql is required (macOS: brew install libpq; Debian/Ubuntu: apt install postgresql-client)" >&2; exit 1; }
GO="${GO:-go}"
DIR="$(mktemp -d "${TMPDIR:-/tmp}/brickdb-cluster.XXXXXX")"
BIN="$DIR/brickdb"
PEERS="1=127.0.0.1:17001,2=127.0.0.1:17002,3=127.0.0.1:17003"
SQL_PEERS="1=127.0.0.1:15431,2=127.0.0.1:15432,3=127.0.0.1:15433"
declare -a PIDS=(0 0 0 0)

q() { # q NODE SQL...  -> psql's output; fails at the first statement that fails
  local node=$1; shift
  local args=()
  for s in "$@"; do args+=(-c "$s"); done
  psql -h 127.0.0.1 -p "1543$node" -X -A -t -q -v ON_ERROR_STOP=1 "${args[@]}" 2>&1
}
start() {
  "$BIN" serve -node "$1" -peers "$PEERS" -sql-peers "$SQL_PEERS" -addr "127.0.0.1:1543$1" "$DIR/node$1.db" \
    >>"$DIR/node$1.log" 2>&1 &
  PIDS[$1]=$!
}
stop_all() {
  for pid in "${PIDS[@]}"; do
    if [ "$pid" != 0 ]; then kill "$pid" 2>/dev/null || true; fi
  done
  wait 2>/dev/null || true
}
cleanup() { stop_all; rm -rf "$DIR"; }
leader() { # prints the id of the node that says it is a ready leader
  local deadline=$((SECONDS + 15))
  while [ $SECONDS -lt $deadline ]; do
    local out
    for n in 1 2 3; do
      [ "${PIDS[$n]}" != 0 ] || continue
      out=$(q "$n" "SHOW CLUSTER") || continue
      if [[ $out == *"|leader|"*"|t|"* ]]; then echo "$n"; return; fi
    done
    sleep 0.05
  done
  echo "no leader within 15s" >&2; exit 1
}
now_ms() { python3 -c 'import time; print(int(time.time()*1000))'; }

"$GO" build -o "$BIN" ./cmd/brickdb
trap cleanup EXIT
for n in 1 2 3; do start "$n"; done
L=$(leader)
echo "cluster up; node $L is the leader"

q "$L" "CREATE TABLE acct (id INT PRIMARY KEY, bal INT NOT NULL)" "INSERT INTO acct VALUES (1, 1000), (2, 1000)" >/dev/null
q "$L" "CREATE TABLE done_transfers (n INT PRIMARY KEY)" >/dev/null
F=$(( L % 3 + 1 ))
echo "a write sent to node $F (a follower) is refused:"
refused=$(q "$F" "INSERT INTO acct VALUES (3, 1)" || true)
echo "    ${refused%%$'\n'*}"

# Move 1 from account 1 to account 2, one transaction at a time, and record
# every transfer the server acknowledged.
transfer() { # transfer NODE N -> 0 if COMMIT was acknowledged
  q "$1" "BEGIN" "UPDATE acct SET bal = bal - 1 WHERE id = 1" "UPDATE acct SET bal = bal + 1 WHERE id = 2" \
    "INSERT INTO done_transfers VALUES ($2)" "COMMIT" >/dev/null
}
acked=0
for i in $(seq 1 40); do
  if transfer "$L" "$i"; then acked=$((acked + 1)); fi
done
echo "$acked transfers acknowledged by node $L"

echo "kill -9 node $L (pid ${PIDS[$L]})"
# The group's stderr is discarded so bash's own "Killed: 9" notice stays out
# of the output.
{ kill -9 "${PIDS[$L]}"; t0=$(now_ms); wait "${PIDS[$L]}" || true; } 2>/dev/null
PIDS[L]=0
# Keep trying the next transfer on the survivors until one accepts it.
i=41
while :; do
  for n in 1 2 3; do
    if [ "${PIDS[$n]}" != 0 ] && transfer "$n" "$i"; then NEW=$n; break 2; fi
  done
done
echo "node $NEW accepted the next transfer $(( $(now_ms) - t0 )) ms after the kill"
acked=$((acked + 1))
for i in $(seq 42 60); do
  if transfer "$NEW" "$i"; then acked=$((acked + 1)); fi
done

echo "restart node $L; it recovers from its own files and catches up"
start "$L"
want=$(q "$NEW" "SHOW CLUSTER" | cut -d'|' -f6)
deadline=$((SECONDS + 15))
until [ "$(q "$L" "SHOW CLUSTER" | cut -d'|' -f8 || true)" = "$want" ]; do
  [ $SECONDS -lt $deadline ] || { echo "node $L did not catch up" >&2; exit 1; }
  sleep 0.05
done

L2=$(leader)
rows=$(q "$L2" "SELECT COUNT(*) FROM done_transfers")
bal=$(q "$L2" "SELECT bal FROM acct ORDER BY id" | tr '\n' ' ')
total=$(q "$L2" "SELECT SUM(bal) FROM acct")
echo "acknowledged transfers: $acked   recorded: $rows   balances: $bal  total: $total"
[ "$rows" = "$acked" ] && [ "$total" = 2000 ] || { echo "FAILED: an acknowledged transfer is missing or money was created" >&2; exit 1; }
for n in 1 2 3; do echo "    node $n: $(q "$n" "SHOW CLUSTER")"; done
echo "OK: every acknowledged transfer survived the leader's death, exactly once"

if [ "${KEEP:-}" = 1 ]; then
  trap - EXIT
  echo "left running in $DIR (pids ${PIDS[*]:1}); try: psql -h 127.0.0.1 -p 1543$L2 -c 'SHOW CLUSTER'"
fi
