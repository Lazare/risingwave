#!/usr/bin/env bash
# Upgrade in place of a cluster whose functions were declared with the former `UdfVolatility` enum
# of this fork (`IMMUTABLE | STABLE | VOLATILE` stored as an enum) to a build with the upstream
# purity options (`is_immutable`, `unsafe_skip_materializing_exprs`).
#
# With the old binary: creates functions of every language and kind with every declared
# volatility, tables, materialized views and a generated column that call them, and
# saves the plan of every materialized view. Then restarts on the same data with the new binary
# and checks the function catalog, the calls persisted in the stream plans, that every job still
# runs, and that the same definitions get the same plans as before, with the migrated functions
# and with functions declared again with `unsafe_skip_materializing_exprs = true`. Functions
# declared again without the option follow upstream's default: new jobs materialize their results.
#
# Usage: udf_purity_upgrade.sh <old binary> <new binary> <output dir> [sqlite|postgres]
#   postgres: the meta store is the database `$META_PG_DATABASE` of the Postgres server at
#   `$META_PG_ENDPOINT` (user `$META_PG_USER`, password `$META_PG_PASSWORD`); it must be empty.
# Run from the root of the repository, with the WASM module of the UDF tests built
# (`cargo build --release` in `e2e_test/udf/embedded_wasm`).
set -uo pipefail

OLD_BIN=$1
NEW_BIN=$2
OUT=$3
BACKEND=${4:-sqlite}
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
STORE="$OUT/store"
rm -rf "$STORE"
# Embedded Python functions are off by default. A debug build compiles the WASM module of every
# actor slowly enough at a restart to starve the heartbeats of the compute node: give it time.
CONFIG="$OUT/config.toml"
printf '[udf]\nenable_embedded_python_udf = true\n\n[meta]\nmax_heartbeat_interval_secs = 900\n' >"$CONFIG"
WASM="fs://e2e_test/udf/embedded_wasm/target/wasm32-wasip1/release/udf.wasm"
[[ -f "${WASM#fs://}" ]] || { echo "FAILED: ${WASM#fs://} is missing"; exit 1; }

PSQL=(psql -h localhost -p 4566 -d dev -U root -X -q -v ON_ERROR_STOP=1)
NODE=
FAILURES=0

fail() {
  echo "FAILED: $*"
  FAILURES=$((FAILURES + 1))
}

# DDL fails until the compute node has registered.
compute_node_is_running() {
  [[ "$("${PSQL[@]}" -At -c "select count(*) > 0 from rw_catalog.rw_worker_nodes
    where type like '%COMPUTE%' and state like '%RUNNING%'" 2>/dev/null)" == t ]]
}

start_node() {
  local bin=$1 log=$2 waited=0 status=""
  if [[ "$BACKEND" == postgres ]]; then
    RW_BACKEND=postgres RW_SQL_ENDPOINT="$META_PG_ENDPOINT" RW_SQL_USERNAME="$META_PG_USER" \
      RW_SQL_PASSWORD="$META_PG_PASSWORD" RW_SQL_DATABASE="$META_PG_DATABASE" \
      "$bin" single-node --config-path "$CONFIG" --store-directory "$STORE" --parallelism 2 >"$log" 2>&1 &
  else
    "$bin" single-node --config-path "$CONFIG" --store-directory "$STORE" --parallelism 2 >"$log" 2>&1 &
  fi
  NODE=$!
  # The cluster recovers its streaming jobs after a restart and refuses DML until then: the
  # database is ready when FLUSH succeeds.
  until [[ "$status" == "RUNNING" ]] && compute_node_is_running && "${PSQL[@]}" -c "flush" >/dev/null 2>&1; do
    if ! kill -0 "$NODE" 2>/dev/null; then
      echo "FAILED: the node exited, see $log"
      tail -40 "$log" | cut -c1-400
      return 1
    fi
    if ((waited >= 900)); then
      echo "FAILED: the node is not running after ${waited}s (status: ${status:-unreachable})"
      tail -40 "$log" | cut -c1-400
      return 1
    fi
    sleep 2
    waited=$((waited + 2))
    status=$("${PSQL[@]}" -At -c "select rw_recovery_status()" 2>/dev/null)
  done
  echo "node started in ${waited}s: $("${PSQL[@]}" -At -c 'select version()')"
}

stop_node() {
  [[ -n "$NODE" ]] || return 0
  kill -TERM "$NODE" 2>/dev/null
  for _ in $(seq 1 30); do
    kill -0 "$NODE" 2>/dev/null || break
    sleep 1
  done
  kill -KILL "$NODE" 2>/dev/null
  wait "$NODE" 2>/dev/null
  NODE=
  sleep 3
}
trap stop_node EXIT

# The declarations of the functions, in the schema given as a prefix (`""` or `"name."`). The
# second argument is appended to the declarations of the scalar functions declared IMMUTABLE that
# are not SQL functions.
functions_sql() {
  sed -e "s/@@/$1/g" -e "s/##/$2/g" <<EOF
create function @@gcd(int, int) returns int immutable language wasm using link '$WASM'##;
create function @@gcd(int, int, int) returns int stable language wasm using link '$WASM';
create function @@int_42() returns int language wasm using link '$WASM';
create function @@count_char(varchar, varchar) returns int volatile language wasm using link '$WASM';
create function @@series(int) returns table (x int) immutable language wasm using link '$WASM';
create function @@key_values(varchar) returns table (key varchar, value varchar) language wasm using link '$WASM';
create function @@js_double(n int) returns int language javascript immutable as \$\$
export function js_double(n) { return n * 2; }
\$\$##;
create function @@js_series(n int) returns table (x int) language javascript immutable as \$\$
export function* js_series(n) { for (let i = 0; i < n; i++) { yield i; } }
\$\$;
create function @@py_inc(n int) returns int language python immutable as \$\$
def py_inc(n):
    return n + 1
\$\$##;
create function @@sql_plus_one(n int) returns int language sql immutable as 'select n + 1';
EOF
}

# name|query. Every query reads `t`, which receives updates and deletes: a retract stream.
MVS="mv_wasm|select id, a, b, gcd(a, b) as g from t where gcd(a, b) > 1
mv_wasm_nested|select id, gcd(gcd(a, b), 6) as g, js_double(gcd(a, b)) as d from t
mv_wasm_stable|select id, gcd(a, b, 6) as g from t
mv_wasm_undeclared|select id, a + int_42() as v from t
mv_wasm_volatile|select id, count_char(a::varchar, '1') as c from t
mv_wasm_series|select id, series(a % 4) as x from t
mv_js|select id, js_double(a) as d from t where js_double(b) > 10
mv_js_series|select id, js_series(b % 3) as x from t
mv_py|select id, py_inc(a) as p from t
mv_sql|select id, sql_plus_one(a) as s from t where sql_plus_one(b) > 4
mv_agg|select g, count(*) as n from (select gcd(a, b) as g from t) s group by g"

mv_names() { cut -d'|' -f1 <<<"$MVS"; }
mv_query() { grep "^$1|" <<<"$MVS" | cut -d'|' -f2-; }

# Saves the plan of every definition, with the functions found through the given search path.
save_plans() {
  local dir=$1 search_path=$2 name
  mkdir -p "$dir"
  for name in $(mv_names); do
    "${PSQL[@]}" -At -c "set search_path to $search_path" \
      -c "explain create materialized view plan_only_$name as $(mv_query "$name")" \
      >"$dir/$name.txt" 2>&1 || fail "explain of $name: $(head -3 "$dir/$name.txt")"
  done
}

# A materialized view must hold what a batch query computes now.
check_mvs() {
  local label=$1 name
  if ! kill -0 "$NODE" 2>/dev/null; then
    fail "$label: the node exited"
    exit 1
  fi
  "${PSQL[@]}" -c "flush" >/dev/null || fail "$label: flush"
  for name in $(mv_names); do
    local ok=1
    "${PSQL[@]}" -At -c "select * from $name order by 1, 2" >"$OUT/mv.txt" 2>&1 || ok=0
    "${PSQL[@]}" -At -c "select * from ($(mv_query "$name")) q order by 1, 2" >"$OUT/batch.txt" 2>&1 || ok=0
    if ((ok)) && [[ -s "$OUT/mv.txt" ]] && cmp -s "$OUT/mv.txt" "$OUT/batch.txt"; then
      echo "ok   $label: $name ($(wc -l <"$OUT/mv.txt") rows)"
    else
      fail "$label: $name differs from the batch query"
      diff "$OUT/mv.txt" "$OUT/batch.txt" | head -10
    fi
  done
}

# name, arguments, kind, language and the given columns of the functions of a schema.
list_functions() {
  "${PSQL[@]}" -At -F' ' -c "select f.name, array_length(f.arg_type_ids), f.type, f.language, $2
    from rw_catalog.rw_functions f join rw_catalog.rw_schemas s on s.id = f.schema_id
    where s.name = '$1' order by 1, 2"
}

# The calls of scalar user-defined functions persisted in the stream plans, with their options:
# name, number of arguments, `is_immutable`, `unsafe_skip_materializing_exprs`. The call of a
# table function has no name and no option in a plan.
list_persisted_calls() {
  "${PSQL[@]}" -At -c "select node from rw_catalog.rw_fragment_infos" | python3 -I -c '
import json, sys

calls = set()

def walk(value):
    if isinstance(value, dict):
        udf = value.get("udf")
        if isinstance(udf, dict) and "language" in udf and "name" in udf:
            calls.add((
                udf.get("name", ""),
                len(udf.get("argTypes", [])),
                str(bool(udf.get("isImmutable", False))).lower(),
                str(bool(udf.get("unsafeSkipMaterializingExprs", False))).lower(),
            ))
        for child in value.values():
            walk(child)
    elif isinstance(value, list):
        for child in value:
            walk(child)

for line in sys.stdin:
    if line.strip():
        walk(json.loads(line))
for call in sorted(calls):
    print(*call)
'
}

# How many state tables hold materialized results of expressions, per job.
list_materialized_exprs() {
  "${PSQL[@]}" -At -F' ' -c "
    select r.name, count(it.id)
    from rw_catalog.rw_relations r
    left join rw_catalog.rw_internal_tables it on it.job_id = r.id and it.name like '%materializedexprs%'
    where r.name ~ '$1' and r.relation_type in ('materialized view', 'sink', 'index')
    group by r.name order by r.name"
}

expect() {
  local label=$1 expected=$2 actual=$3
  if [[ "$expected" == "$actual" ]]; then
    echo "ok   $label"
  else
    fail "$label"
    diff <(echo "$expected") <(echo "$actual") | head -40
  fi
}

echo "== old binary: create the objects ($BACKEND meta store)"
start_node "$OLD_BIN" "$OUT/node-old.log" || exit 1

"${PSQL[@]}" >"$OUT/setup.log" 2>&1 <<EOF || { fail "setup with the old binary"; tail -20 "$OUT/setup.log"; exit 1; }
create table t (id int primary key, a int, b int);
insert into t values (1, 12, 18), (2, 25, 15), (3, 7, 3), (4, 9, 6), (5, 11, 22);
$(functions_sql "" "")
create aggregate js_sum(value int) returns int language javascript immutable as \$\$
export function create_state() { return 0; }
export function accumulate(state, value) { return state + value; }
export function retract(state, value) { return state - value; }
export function finish(state) { return state; }
\$\$;
create table tg_feed (id int primary key, a int, b int);
insert into tg_feed values (10, 21, 14);
flush;
EOF
# A generated column: its expression is stored in the catalog of the table. Its checks are
# skipped if the old binary refuses it. (An index on a call of a user-defined function is not
# supported, by the old binary or the new one.)
HAVE_TG=1
"${PSQL[@]}" >>"$OUT/setup.log" 2>&1 <<EOF || { HAVE_TG=0; echo "skipped: the old binary refuses the generated column: $(grep -a -m1 ERROR "$OUT/setup.log")"; }
create table tg (id int primary key, a int, b int, g int as gcd(a, b));
insert into tg values (1, 12, 18), (2, 25, 15);
create materialized view mv_tg as select g, count(*) as n from tg group by g;
EOF
for name in $(mv_names); do
  "${PSQL[@]}" -c "create materialized view $name as $(mv_query "$name")" >>"$OUT/setup.log" 2>&1 \
    || { fail "create $name with the old binary"; tail -5 "$OUT/setup.log"; }
done
"${PSQL[@]}" -c "update t set a = a + 1 where id = 5; delete from t where id = 4; insert into t values (6, 30, 45); flush;" >/dev/null

echo "-- functions as the old binary shows them"
list_functions public "f.volatility" | tee "$OUT/functions-old.txt"
echo "-- state tables of materialized expressions, old binary"
list_materialized_exprs '^(mv_|idx_)' | tee "$OUT/materialized-old.txt"
save_plans "$OUT/plans-old" public
check_mvs "old binary"
stop_node

echo "== new binary: restart on the same data"
start_node "$NEW_BIN" "$OUT/node-new.log" || { fail "start of the new binary"; exit 1; }
echo "-- what the migration logged"
grep -a "old volatility format" "$OUT/node-new.log" | sed 's/\x1b\[[0-9;]*m//g' | cut -c1-300 | tee "$OUT/migration.log"
[[ -s "$OUT/migration.log" ]] || fail "the migration logged nothing"

# IMMUTABLE scalar functions: immutable and not materialized. IMMUTABLE table functions:
# immutable. SQL functions (inlined), aggregates and every other declared volatility: nothing.
EXPECTED_FUNCTIONS="count_char 2 SCALAR wasm f f
gcd 2 SCALAR wasm t t
gcd 3 SCALAR wasm f f
int_42 0 SCALAR wasm f f
js_double 1 SCALAR javascript t t
js_series 1 TABLE javascript t f
js_sum 1 AGGREGATE javascript f f
key_values 1 TABLE wasm f f
py_inc 1 SCALAR python t t
series 1 TABLE wasm t f
sql_plus_one 1 SCALAR sql f f"
ACTUAL=$(list_functions public "f.is_immutable, f.unsafe_skip_materializing_exprs")
echo "$ACTUAL" >"$OUT/functions-new.txt"
expect "function catalog after the upgrade" "$EXPECTED_FUNCTIONS" "$ACTUAL"

# The calls in the stream plans of the jobs created by the old binary.
EXPECTED_CALLS="count_char 2 false false
gcd 2 true true
gcd 3 false false
int_42 0 false false
js_double 1 true true
py_inc 1 true true"
ACTUAL=$(list_persisted_calls)
echo "$ACTUAL" >"$OUT/calls-new.txt"
expect "calls persisted in the stream plans after the upgrade" "$EXPECTED_CALLS" "$ACTUAL"

expect "state tables of materialized expressions are the same" \
  "$(cat "$OUT/materialized-old.txt")" "$(list_materialized_exprs '^(mv_|idx_)')"

check_mvs "after the upgrade"
"${PSQL[@]}" -c "insert into t values (7, 36, 24), (8, 5, 5); update t set b = b + 3 where id in (1, 2); delete from t where id = 3; flush;" >/dev/null \
  || fail "DML after the upgrade"
check_mvs "after the upgrade and new changes"

if ((HAVE_TG)); then
  # The generated column is computed from the expression stored in the catalog.
  "${PSQL[@]}" -c "insert into tg values (3, 14, 21); update tg set a = 27 where id = 1; flush;" >/dev/null \
    || fail "DML on the table with a generated column"
  expect "generated column after the upgrade" "1 27 18 9
2 25 15 5
3 14 21 7" "$("${PSQL[@]}" -At -F' ' -c 'select id, a, b, g from tg order by id')"
  expect "aggregation over the generated column" "5 1
7 1
9 1" "$("${PSQL[@]}" -At -F' ' -c 'select g, n from mv_tg order by g')"
  # A sink into that table plans the stored expression on a retract stream: it must still be
  # pure, and not materialized.
  "${PSQL[@]}" -c "create sink sink_tg into tg as select id, a, b from tg_feed" >"$OUT/sink.log" 2>&1 \
    || fail "sink into the table with a generated column: $(head -3 "$OUT/sink.log")"
  "${PSQL[@]}" -c "insert into tg_feed values (11, 8, 12); flush;" >/dev/null
  expect "sink into the table with a generated column" "10 7
11 4" "$("${PSQL[@]}" -At -F' ' -c 'select id, g from tg where id >= 10 order by id')"
  expect "the sink does not materialize the generated column" "sink_tg 0" "$(list_materialized_exprs '^sink_tg$')"
fi
# The same definitions get the same plans as with the old binary.
save_plans "$OUT/plans-new" public
for name in $(mv_names); do
  if cmp -s "$OUT/plans-old/$name.txt" "$OUT/plans-new/$name.txt"; then
    echo "ok   same plan: $name"
  else
    fail "the plan of $name changed"
    diff "$OUT/plans-old/$name.txt" "$OUT/plans-new/$name.txt" | cut -c1-300 | head -20
  fi
done

# The functions declared again in another schema, as a tool that recreates them would.
#
# With `unsafe_skip_materializing_exprs = true` added to the scalar functions declared IMMUTABLE:
# the same options and the same plans as the migrated ones.
{ echo "create schema again;"; functions_sql "again." " with (unsafe_skip_materializing_exprs = true)"; } \
  | "${PSQL[@]}" >"$OUT/again.log" 2>&1 \
  || fail "declaring the functions again with the option: $(grep -a -m3 ERROR "$OUT/again.log")"
ACTUAL=$(list_functions again "f.is_immutable, f.unsafe_skip_materializing_exprs")
expect "functions declared again with the option" "$(grep -v '^js_sum ' <<<"$EXPECTED_FUNCTIONS")" "$ACTUAL"
save_plans "$OUT/plans-again" "again, public"
for name in $(mv_names); do
  if cmp -s "$OUT/plans-old/$name.txt" "$OUT/plans-again/$name.txt"; then
    echo "ok   same plan with the functions declared again with the option: $name"
  else
    fail "the plan of $name changed with the functions declared again with the option"
    diff "$OUT/plans-old/$name.txt" "$OUT/plans-again/$name.txt" | cut -c1-300 | head -20
  fi
done
"${PSQL[@]}" -c "set search_path to again, public" \
  -c "create materialized view public.mv_new as $(mv_query mv_wasm_nested)" >"$OUT/mv_new.log" 2>&1 \
  || fail "new materialized view: $(head -3 "$OUT/mv_new.log")"
"${PSQL[@]}" -c "flush" >/dev/null
expect "new materialized view" \
  "$("${PSQL[@]}" -At -c "select * from mv_wasm_nested order by 1")" \
  "$("${PSQL[@]}" -At -c "select * from mv_new order by 1")"
expect "the new materialized view materializes nothing" "mv_new 0" "$(list_materialized_exprs '^mv_new$')"

# With the very statements of the old version, without the option: upstream's default applies.
# The scalar functions are pure but their results are materialized by new jobs; nothing fails.
{ echo "create schema plain;"; functions_sql "plain." ""; } | "${PSQL[@]}" >"$OUT/plain.log" 2>&1 \
  || fail "declaring the functions again without the option: $(grep -a -m3 ERROR "$OUT/plain.log")"
ACTUAL=$(list_functions plain "f.is_immutable, f.unsafe_skip_materializing_exprs")
expect "functions declared again without the option" \
  "$(grep -v '^js_sum ' <<<"$EXPECTED_FUNCTIONS" | sed -E 's/^(gcd 2|js_double 1|py_inc 1) (.*) t t$/\1 \2 t f/')" "$ACTUAL"
save_plans "$OUT/plans-plain" "plain, public"
"${PSQL[@]}" -c "set search_path to plain, public" \
  -c "create materialized view public.mv_plain as $(mv_query mv_wasm_nested)" \
  -c "create materialized view public.mv_plain_filter as $(mv_query mv_js)" >"$OUT/mv_plain.log" 2>&1 \
  || fail "new materialized views without the option: $(head -3 "$OUT/mv_plain.log")"
"${PSQL[@]}" -c "flush" >/dev/null
expect "new materialized view without the option" \
  "$("${PSQL[@]}" -At -c "select * from mv_wasm_nested order by 1")" \
  "$("${PSQL[@]}" -At -c "select * from mv_plain order by 1")"
expect "new materialized views without the option materialize the results of the functions" \
  "mv_plain 1
mv_plain_filter 1" "$(list_materialized_exprs '^mv_plain')"
echo "-- plans that change when the functions are declared again without the option"
for name in $(mv_names); do
  cmp -s "$OUT/plans-old/$name.txt" "$OUT/plans-plain/$name.txt" || echo "     $name"
done
# The materialized views of the old version do not depend on the new declarations.
check_mvs "after the functions were declared again"

echo "== new binary: second restart, nothing is translated again"
stop_node
start_node "$NEW_BIN" "$OUT/node-new-2.log" || { fail "second start of the new binary"; exit 1; }
if grep -a -q "old volatility format" "$OUT/node-new-2.log"; then
  fail "the migration ran again"
fi
expect "function catalog after the second restart" "$EXPECTED_FUNCTIONS" \
  "$(list_functions public "f.is_immutable, f.unsafe_skip_materializing_exprs")"
"${PSQL[@]}" -c "insert into t values (9, 48, 36); flush;" >/dev/null || fail "DML after the second restart"
check_mvs "after the second restart"
stop_node

for log in "$OUT"/node-*.log; do
  if grep -a -q "panicked at" "$log"; then
    fail "panic in $log"
    grep -a -A3 "panicked at" "$log" | head -12 | cut -c1-300
  fi
done

if ((FAILURES > 0)); then
  echo "RESULT: $FAILURES check(s) FAILED ($BACKEND meta store)"
  exit 1
fi
echo "RESULT: all checks passed ($BACKEND meta store)"
