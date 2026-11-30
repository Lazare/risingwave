#!/usr/bin/env bash
# State benchmark of `streaming_group_key_star_joins` and of the folding of key self-joins
# (`streaming_unnest_lateral_functions`, `streaming_fold_key_self_join`): the same queries are
# materialized with each setting over synthetic data, and the bytes of the state of each
# materialized view (keys and values of its internal tables, from `rw_table_stats`) are reported.
#
# Run by `plan_reduction_state_bench.slt`; the report goes to `$RUNNER_TEMP/e2e/state_bench.txt`
# (uploaded with the logs of the job) and to the summary of the job. It never fails on the numbers.
set -euo pipefail

# The debug build of the job is slow (200k wide rows took an hour per view through four joins);
# the state is linear in the rows, so the sizes are scaled down.
N=${STATE_BENCH_ROWS:-100000}
NF=${STATE_BENCH_FOLD_ROWS:-50000}
OUT_DIR=${RUNNER_TEMP:-/tmp}/e2e
mkdir -p "$OUT_DIR"
OUT=$OUT_DIR/state_bench.txt
: > "$OUT"

if ! command -v psql >/dev/null; then
  sudo apt-get install -y --no-install-recommends postgresql-client >/dev/null
fi
sql() { psql -h localhost -p 4566 -d dev -U root -v ON_ERROR_STOP=1 -X -q -tA -F ' | ' -c "$1"; }
log() { echo "$*" | tee -a "$OUT"; }

log "# State benchmark: preserved side of $N rows, folding cases of $NF rows"

# Data. The wide preserved side: ten 32-character strings and a jsonb of about 900 bytes.
sql "create table sb_r (id int primary key, c1 varchar, c2 varchar, c3 varchar, c4 varchar, c5 varchar,
  c6 varchar, c7 varchar, c8 varchar, c9 varchar, c10 varchar, arr jsonb, k2 int)"
sql "create table sb_n (id int primary key, v int)"
sql "create table sb_a (aid int primary key, rid int, x varchar)"
sql "create table sb_b (bid int primary key, rid int, y varchar)"
sql "create table sb_c (cid int primary key, rid int, z int)"
sql "create table sb_d (did int primary key, rid int, w int)"
step=25000
for ((lo = 1; lo <= N; lo += step)); do
  hi=$((lo + step - 1)); [ $hi -gt $N ] && hi=$N
  sql "insert into sb_r select i, md5(i::varchar), md5((i + 1)::varchar), md5((i + 2)::varchar),
    md5((i + 3)::varchar), md5((i + 4)::varchar), md5((i + 5)::varchar), md5((i + 6)::varchar),
    md5((i + 7)::varchar), md5((i + 8)::varchar), md5((i + 9)::varchar),
    jsonb_build_object('blob', repeat(md5(i::varchar), 28)), i % 1000 from generate_series($lo, $hi) i"
  sql "insert into sb_n select i, i % 7 from generate_series($lo, $hi) i"
  # 0 to 3 matches per key in `a` and `b`, 0 to 2 in `c`, 0 or 1 in `d`.
  sql "insert into sb_a select i * 4 + j, i, 'x' || j from generate_series($lo, $hi) i, generate_series(1, 3) j where j <= i % 4"
  sql "insert into sb_b select i * 4 + j, i, 'y' || j from generate_series($lo, $hi) i, generate_series(1, 3) j where j <= (i + 1) % 4"
  sql "insert into sb_c select i * 4 + j, i, j from generate_series($lo, $hi) i, generate_series(1, 2) j where j <= i % 3"
  sql "insert into sb_d select i, i, i % 10 from generate_series($lo, $hi) i where i % 2 = 0"
done
sql "create table sb_items (id varchar primary key, name varchar)"
sql "insert into sb_items select 'i' || i, 'name-' || md5(i::varchar) from generate_series(0, 999) i"
sql "create table sb_t (id int primary key, s varchar, doc jsonb, arr1 jsonb, arr3 jsonb)"
sql "insert into sb_t select i, md5(i::varchar), jsonb_build_object('blob', repeat(md5(i::varchar), 28)),
  jsonb_build_array('i' || (i % 1000)),
  jsonb_build_array('i' || (i % 1000), 'i' || ((i + 1) % 1000), 'i' || ((i + 2) % 1000))
  from generate_series(1, $NF) i"
sql "flush"

RIGHTS="left join sb_a a on p.id = a.rid
  left join (select rid, string_agg(y, ',' order by y) as ys, array_agg(y order by y) as ya from sb_b group by rid) bb on p.id = bb.rid
  left join sb_c c on p.id = c.rid
  left join sb_d d on p.id = d.rid"
STAR_WIDE="select p.id, p.c1, p.c2, p.c3, p.c4, p.c5, p.c6, p.c7, p.c8, p.c9, p.c10, p.arr, a.x, bb.ys, bb.ya, c.z, d.w from sb_r p $RIGHTS"
STAR_WIDE_NOARR="select p.id, p.c1, p.c2, p.c3, p.c4, p.c5, p.c6, p.c7, p.c8, p.c9, p.c10, p.arr, a.x, bb.ys, c.z, d.w
  from sb_r p left join sb_a a on p.id = a.rid
  left join (select rid, string_agg(y, ',' order by y) as ys from sb_b group by rid) bb on p.id = bb.rid
  left join sb_c c on p.id = c.rid left join sb_d d on p.id = d.rid"
STAR_NARROW="select p.id, p.v, a.x, bb.ys, bb.ya, c.z, d.w from sb_n p $RIGHTS"
fold() { # $1: array column, $2: carried columns
  echo "with per_t as (select t.id, string_agg(it.name, ',' order by it.name) as names
    from sb_t t cross join jsonb_array_elements_text(t.$1) e(v) left join sb_items it on it.id = e.v group by t.id)
    select t.id, $2, per_t.names from sb_t t left join per_t on per_t.id = t.id"
}

OFF="set streaming_group_key_star_joins = false; set streaming_unnest_lateral_functions = false; set streaming_fold_key_self_join = false"
# One line per materialized view, written as soon as it is measured (a run that hits its time
# limit keeps the lines of the views done before), and the view dropped after.
log "mv | seconds to create | internal tables | internal bytes | mv table bytes | mv rows | joins | full joins"
mv() { # $1: name, $2: settings, $3: query
  sql "$OFF; $2; explain create materialized view $1 as $3" > "$OUT_DIR/plan_$1.txt"
  local start=$(date +%s)
  sql "$OFF; $2; create materialized view $1 as $3"
  local took=$(( $(date +%s) - start ))
  sql "flush"
  # The statistics follow the committed versions: wait until they stop changing.
  local q="select i.n, i.bytes, coalesce(t.total_key_size + t.total_value_size, 0)
    from (select m.id, count(it.id) as n, coalesce(sum(s.total_key_size + s.total_value_size), 0) as bytes
          from rw_materialized_views m left join rw_internal_tables it on it.job_id = m.id
          left join rw_table_stats s on s.id = it.id where m.name = '$1' group by m.id) i
    left join rw_table_stats t on t.id = i.id"
  local prev=x cur
  for _ in $(seq 1 12); do
    sleep 5
    cur=$(sql "$q")
    [ "$cur" = "$prev" ] && break
    prev=$cur
  done
  sql "select it.name, coalesce(s.total_key_count, 0), coalesce(s.total_key_size + s.total_value_size, 0)
    from rw_materialized_views m join rw_internal_tables it on it.job_id = m.id
    left join rw_table_stats s on s.id = it.id where m.name = '$1' order by it.name" > "$OUT_DIR/tables_$1.txt"
  local rows=$(sql "select count(*) from $1")
  local joins=$(grep -c 'Join' "$OUT_DIR/plan_$1.txt" || true)
  local full=$(grep -c 'FullOuter' "$OUT_DIR/plan_$1.txt" || true)
  log "$1 | $took | $cur | $rows | $joins | $full"
  sql "drop materialized view $1"
}

mv sb_star_wide_off "select 1" "$STAR_WIDE"
mv sb_star_wide_on "set streaming_group_key_star_joins = true" "$STAR_WIDE"
mv sb_star_narrow_off "select 1" "$STAR_NARROW"
mv sb_star_narrow_on "set streaming_group_key_star_joins = true" "$STAR_NARROW"
for e in 1 3; do
  mv sb_fold_wide_e${e}_unfolded "select 1" "$(fold arr$e 't.s, t.doc')"
  mv sb_fold_wide_e${e}_first "set streaming_unnest_lateral_functions = true" "$(fold arr$e 't.s, t.doc')"
  mv sb_fold_narrow_e${e}_unfolded "select 1" "$(fold arr$e 't.s')"
  mv sb_fold_narrow_e${e}_extended "set streaming_fold_key_self_join = true" "$(fold arr$e 't.s')"
done
mv sb_star_wide_noarr_off "select 1" "$STAR_WIDE_NOARR"
mv sb_star_wide_noarr_on "set streaming_group_key_star_joins = true" "$STAR_WIDE_NOARR"

if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  { echo '## State benchmark'; echo '```'; cat "$OUT"; echo '```'; } >> "$GITHUB_STEP_SUMMARY"
fi

for t in sb_t sb_items sb_d sb_c sb_b sb_a sb_n sb_r; do sql "drop table $t"; done
echo "state benchmark done"
