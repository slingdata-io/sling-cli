#!/bin/bash
# CDC continuous run from MySQL into a DuckDB-family target (env TARGET:
# DUCKDB or DUCKLAKE). A hard and a soft stream write to one target file in
# 3 write cycles. The run must open the target one time and keep it.
# Needs MYSQL_GTID (binlog on), POSTGRES and the TARGET connection.
# Usage: TARGET=DUCKDB bash p.44.cdc_arrow_continuous.sh

set -e

: "${TARGET:?TARGET is required}"
NAME=$(echo "$TARGET" | tr 'A-Z' 'a-z')
H="cdc_arrow_cont_${NAME}_hard"
S="cdc_arrow_cont_${NAME}_soft"
WORK="$(mktemp -d)"
trap '/bin/rm -f "$WORK"/*; rmdir "$WORK" >/dev/null 2>&1 || true' EXIT

export SLING_STATE="POSTGRES/sling_state_cdc_arrow_cont_${NAME}"
export SLING_LOGGING=NO_COLOR

fail() {
  echo "FAIL: $1"
  sed 's/\x1b\[[0-9;]*m//g' "$WORK/run.log" 2>/dev/null | tail -40
  exit 1
}

query() { # connection sql
  sling conns exec "$1" "$2" >/dev/null
}

cat > "$WORK/repl.yaml" <<YAML
source: MYSQL_GTID
target: $TARGET

defaults:
  mode: change-capture
  object: main.{stream_table}
  change_capture_options:
    run_max_duration: 15s

continuous:
  interval: 1s
  status_interval: 1h
  max_rows: 2

streams:
  test_db.$H:
  test_db.$S:
    change_capture_options:
      soft_delete: true
YAML

# setup: source tables, clean target and state, snapshot
query MYSQL_GTID "DROP TABLE IF EXISTS test_db.$H"
query MYSQL_GTID "DROP TABLE IF EXISTS test_db.$S"
query MYSQL_GTID "CREATE TABLE test_db.$H (id INT PRIMARY KEY, amount INT, note VARCHAR(50))"
query MYSQL_GTID "CREATE TABLE test_db.$S (id INT PRIMARY KEY, amount INT, note VARCHAR(50))"
for t in $H $S; do
  query MYSQL_GTID "INSERT INTO test_db.$t VALUES (1, 10, 'n1'), (2, 20, 'n2'), (3, 30, 'n3'), (4, 40, 'n4'), (5, 50, 'n5')"
  query "$TARGET" "DROP TABLE IF EXISTS main.$t"
done
query POSTGRES "DROP TABLE IF EXISTS sling_state_cdc_arrow_cont_${NAME}._sling_state"
sling run -d -r "$WORK/repl.yaml" > "$WORK/snapshot.log" 2>&1 || { cp "$WORK/snapshot.log" "$WORK/run.log"; fail "snapshot run"; }

# 6 changes in autocommit: 3 write cycles of 2 events
for t in $H $S; do
  query MYSQL_GTID "INSERT INTO test_db.$t VALUES (6, 60, 'n6')"
  query MYSQL_GTID "UPDATE test_db.$t SET amount = amount + 1 WHERE id = 2"
  query MYSQL_GTID "DELETE FROM test_db.$t WHERE id = 5"
done

SLING_CONTINUOUS_MAX_CYCLES=4 sling run -d -r "$WORK/repl.yaml" --continuous > "$WORK/run.log" 2>&1 || fail "continuous run"

OPENED=$(grep -c "opened \"$NAME\" connection" "$WORK/run.log" || true)
[ "$OPENED" = "1" ] || fail "the target connection opened $OPENED times, expected 1"
grep -q 'CDC writer: reusing the open target connection' "$WORK/run.log" || fail "no reuse of the target connection"
grep -q 'duckdb: loaded arrow file' "$WORK/run.log" || fail "the arrow file was not loaded with read_arrow"

# the run closed the target: read the live rows from it
live() { # table
  sling run --src-conn "$TARGET" --stdout --src-stream "select string_agg(id::varchar, '-' order by id) || ':' || sum(amount)::varchar as v from main.$1 where coalesce(_sling_synced_op, '') <> 'D'" 2>/dev/null | tail -n 1 | tr -d '"'
}
for t in $H $S; do
  GOT=$(live "$t")
  [ "$GOT" = "1-2-3-4-6:161" ] || fail "$t has $GOT, expected 1-2-3-4-6:161"
done

DEL=$(sling run --src-conn "$TARGET" --stdout --src-stream "select string_agg(id::varchar, '-' order by id) as v from main.$S where _sling_synced_op = 'D'" 2>/dev/null | tail -n 1 | tr -d '"')
[ "$DEL" = "5" ] || fail "soft stream has deleted ids '$DEL', expected 5"

echo "CDC arrow continuous $TARGET PASSED"
