"""Generates `e2e_test/batch/topn_followups.slt`, the differential test of
`batch_semi_join_below_group_ops` (rule `JoinBelowGroupOpRule`: a semi join copy of an inner join
below a per-group operator when the other side is not unique), `batch_push_filters_below_group_topn`
(the filters on group columns below a top-n per group or a deduplication) and
`batch_narrow_values_through_filters` (rules `NarrowValueFilterRule`, `NarrowValuePushRule`: the
narrowing functions that a filter above a top-n, a deduplication or a window applies to a value).

Every query runs through `INSERT ... SELECT` (the batch plan) with every variable off, then in each
mode, and every result must hold the same rows with the same multiplicities as the first one, after
each round of changes of the data. The order keys are unique within each group (and across the
branches of the unions), so that every query has one result; the deduplications without order
are only read through their keys.

Usage: python3 e2e_test/batch/topn_followups.gen.py e2e_test/batch/topn_followups.slt
"""
import sys

P = 'tfb'
SEMI = 'batch_semi_join_below_group_ops'
JOIN = 'batch_push_join_below_group_ops'
FILTERS = 'batch_push_filters_below_group_topn'
NARROW = ['batch_narrow_value_aggregates', 'batch_narrow_values_through_filters']
MODES = [
    ('semi', [SEMI]),
    ('semijoin', [SEMI, JOIN]),
    ('filters', [FILTERS]),
    ('narrow', NARROW),
    ('all', [SEMI, JOIN, FILTERS] + NARROW),
]

TABLES = [
    f"create table {P}_ea (id int primary key, k int, ts bigint, doc jsonb, g int)",
    f"create table {P}_eb (id int primary key, k int, ts bigint, doc jsonb, g int)",
    f"create table {P}_ev (id int primary key, k varchar, ts bigint)",
    f"create table {P}_en (id int primary key, k numeric, ts bigint)",
    f"create table {P}_ex (id int primary key, k int, ts bigint, raw varchar)",
    f"create table {P}_tk (tid int primary key, kind varchar, sid int)",
    f"create table {P}_att (rid int primary key, id int, tid int)",
    f"create table {P}_d (u int primary key, state varchar, w int)",
]
VIEWS = [
    (f"{P}_va", f"select k, last_value(doc order by ts) as doc, max(ts) as ts from {P}_ea group by k"),
    (f"{P}_vb", f"select k, last_value(doc order by ts) as doc, max(ts) as ts from {P}_eb group by k"),
    (f"{P}_vab", f"select * from {P}_va union all select * from {P}_vb"),
    (f"{P}_vu", f"select distinct on (k) * from {P}_vab order by k, ts desc"),
    (f"{P}_vt", f"select distinct on (k) k, ts, doc from {P}_ea order by k, ts desc"),
    (f"{P}_vd", f"select distinct on (k) k, ts from {P}_ea"),
    (f"{P}_vg", f"select k, g, last_value(doc order by ts) as doc from {P}_ea group by k, g"),
    (f"{P}_vv", f"select distinct on (k) k, ts from {P}_ev order by k, ts desc"),
    (f"{P}_vn", f"select distinct on (k) k, ts from {P}_en order by k, ts desc"),
    (f"{P}_vx", f"select k, last_value(raw order by ts)::jsonb as body, max(ts) as ts "
                f"from {P}_ex group by k"),
    (f"{P}_vxu", f"select distinct on (k) * from {P}_vx order by k, ts desc"),
    (f"{P}_sel", f"select att.rid, att.id, tk.sid from {P}_att att join {P}_tk tk "
                 f"on att.tid = tk.tid where tk.kind in ('a', 'b')"),
]

# (name, columns of the result, query)
CASES = [
    # Semi join copies below the per-group operators.
    ('semi_topn_union', 'sid int, rid int, ts bigint, b varchar',
     f"select sel.sid, sel.rid, vu.ts, vu.doc->'a'->>'b' as b from {P}_vu vu "
     f"join {P}_sel sel on vu.k = sel.id"),
    ('semi_right_side', 'rid int, ts bigint',
     f"select sel.rid, vt.ts from {P}_sel sel join {P}_vt vt on sel.id = vt.k"),
    ('semi_agg', 'rid int, c varchar',
     f"select att.rid, va.doc->>'c' as c from {P}_va va join {P}_att att on va.k = att.id "
     f"where att.tid in (1, 2)"),
    ('semi_dedup', 'k int, rid int',
     f"select vd.k, sel.rid from {P}_vd vd join {P}_sel sel on vd.k = sel.id"),
    ('semi_window', 'k int, ts bigint, n bigint',
     f"select s.k, s.ts, s.n from (select k, ts, count(*) over (partition by k) as n from {P}_ea) s "
     f"join {P}_att att on s.k = att.id where att.tid = 1"),
    ('semi_key_and_other', 'k int, ts bigint',
     f"select vu.k, vu.ts from {P}_vu vu join {P}_att att on vu.k = att.id and vu.ts = att.rid "
     f"where att.tid = 1"),
    ('semi_non_equi', 'k int, ts bigint, rid int',
     f"select vu.k, vu.ts, att.rid from {P}_vu vu join {P}_att att on vu.k = att.id "
     f"and vu.ts > att.rid where att.tid = 1"),
    ('semi_two_keys', 'k int, g int, c varchar',
     f"select vg.k, vg.g, vg.doc->>'c' as c from {P}_vg vg join {P}_att att "
     f"on vg.k = att.id and vg.g = att.tid where att.rid > 2"),
    ('semi_unique', 'w int, ts bigint',
     f"select d.w, vu.ts from {P}_vu vu join {P}_d d on vu.k = d.u where d.state = 'open'"),
    ('semi_left_join', 'rid int, ts bigint',
     f"select sel.rid, vu.ts from {P}_sel sel left join {P}_vu vu on vu.k = sel.id"),
    # Filters on group columns below the top-n and deduplications.
    ('filter_like', 'k varchar, ts bigint',
     f"select k, ts from {P}_vv where k like 'a%'"),
    ('filter_concat', 'k int, ts bigint, c varchar',
     f"select k, ts, doc->>'c' as c from {P}_vu where 'p:' || k::varchar like 'p:1%'"),
    ('filter_mixed', 'k int, ts bigint',
     f"select k, ts from {P}_vu where k > 2 and ts > 3 and k is not null"),
    ('filter_null_key', 'k int, ts bigint',
     f"select k, ts from {P}_vu where k is null"),
    ('filter_rn', 'k int, ts bigint',
     f"select k, ts from (select k, ts, row_number() over (partition by k order by ts desc) as rn "
     f"from {P}_ea) s where rn <= 2 and k % 2 = 0"),
    ('filter_two_keys', 'k int, g int, ts bigint',
     f"select k, g, ts from (select distinct on (k, g) k, g, ts from {P}_ea order by k, g, ts desc) s "
     f"where k + g > 3"),
    ('filter_dedup', 'k int',
     f"select k from {P}_vd where k <> 4"),
    ('filter_numeric', 'k varchar, ts bigint',
     f"select k::varchar, ts from {P}_vn where k::varchar = '1.00'"),
    ('filter_other_column', 'k int, ts bigint',
     f"select k, ts from {P}_vu where ts > 10"),
    # Narrowing through filters.
    ('narrow_filter', 'k int, ts bigint',
     f"select k, ts from {P}_vu where doc->'a'->>'b' like 'b%'"),
    ('narrow_filter_project', 'k int, c varchar',
     f"select k, doc->>'c' as c from {P}_vu where doc->'a'->>'b' is not null"),
    ('narrow_filter_join', 'rid int, ts bigint',
     f"select att.rid, vu.ts from {P}_vu vu join {P}_att att on vu.k = att.id "
     f"where vu.doc->>'c' like 'c%' and att.tid = 1"),
    ('narrow_filter_join_read_above', 'rid int, n varchar',
     f"select att.rid, vu.doc->>'n' as n from {P}_vu vu join {P}_att att on vu.k = att.id "
     f"where vu.doc->>'c' like 'c%'"),
    ('narrow_filter_dedup', 'k int',
     f"select k from (select distinct on (k) k, doc from {P}_va) s where doc->>'c' like 'c%'"),
    ('narrow_filter_window', 'k int, s numeric',
     f"select k, s from (select k, doc, sum(ts) over (partition by k) as s from {P}_vab) t "
     f"where doc->>'c' like 'd%'"),
    ('narrow_fallible_cast', 'k int, ts bigint',
     f"select k, ts from {P}_vxu where body->'r'->>'s' = 'ok'"),
    ('narrow_whole_value', 'k int, d varchar',
     f"select k, doc::varchar as d from {P}_vu where doc->>'c' like 'c%'"),
]

out = []


def comment(text):
    out.append("\n".join(line.strip() for line in text.strip("\n").split("\n")) + "\n")


def stmt(sql):
    out.append(f"statement ok\n{sql};\n")


def query(types, sql, rows):
    out.append(f"query {types}\n{sql};\n----\n" + "\n".join(rows) + "\n")


def same_rows(a, b, cols):
    """Both relations hold the same rows, each the same number of times."""
    c = ', '.join(col.split()[0] for col in cols.split(', '))
    grouped = lambda t: f"select {c}, count(*) as {P}_rows from {t} group by {c}"
    query('III',
          f"select\n  (select count(*) from ({grouped(a)} except {grouped(b)}) x),\n"
          f"  (select count(*) from ({grouped(b)} except {grouped(a)}) y),\n"
          f"  (select count(*) from {a}) - (select count(*) from {b})",
          ["0 0 0"])


def run_all(title):
    out.append(f"# {title}: every query runs with every variable off, then in each mode.\n")
    for name, _, sql in CASES:
        stmt(f"delete from {P}_{name}_off")
        stmt(f"insert into {P}_{name}_off {sql}")
        for mode, variables in MODES:
            stmt(f"delete from {P}_{name}_{mode}")
            for var in variables:
                stmt(f"set {var} = true")
            stmt(f"insert into {P}_{name}_{mode} {sql}")
            for var in variables:
                stmt(f"set {var} = false")
    out.append(f"# {title}: every mode holds the rows of the plan without the rules.\n")
    for name, cols, _ in CASES:
        for mode, _ in MODES:
            same_rows(f"{P}_{name}_{mode}", f"{P}_{name}_off", cols)


comment("""# Differential test of `batch_semi_join_below_group_ops`, `batch_push_filters_below_group_topn`
# and `batch_narrow_values_through_filters`: every query runs through `INSERT ... SELECT` with every
# variable off, then in each mode, and every result must hold the same rows with the same
# multiplicities, after each round of changes of the data.
#
# Generated by `python3 e2e_test/batch/topn_followups.gen.py <this file>`: edit the queries there
# and regenerate rather than editing by hand.
""")
stmt("SET RW_IMPLICIT_FLUSH TO true")
for sql in TABLES:
    stmt(sql)
for name, sql in VIEWS:
    stmt(f"create view {name} as {sql}")
for name, cols, _ in CASES:
    for mode in ['off'] + [m for m, _ in MODES]:
        stmt(f"create table {P}_{name}_{mode} ({cols})")

comment("""# The first rows: several rows per key, a NULL key, keys only in one of the event tables,
# a NULL value. The order keys `ts` are unique over both event tables. The attempts are not unique
# on `id` (several attempts per key, a NULL key), and the text values of `ex` that are not JSON
# are never the last ones of their key.
""")
stmt(f"""insert into {P}_ea values
  (1, 1, 1, '{{"a": {{"b": "b1"}}, "c": "c1", "n": "x"}}', 1),
  (2, 1, 5, '{{"a": {{"b": "b2"}}, "c": "c2", "n": "2"}}', 1),
  (3, 2, 2, '{{"c": "c3", "n": "3"}}', 2),
  (4, 2, 7, null, 3),
  (5, 3, 3, '{{"a": {{"b": "b5"}}, "c": "c5", "n": "5"}}', 1),
  (6, 4, 4, '{{"a": "flat", "c": "d6", "n": "6"}}', 1),
  (7, 4, 9, '{{"a": {{"b": "b7"}}, "c": "c7", "n": "7"}}', 2),
  (8, null, 6, '{{"c": "cnull", "n": "8"}}', 1),
  (9, 6, 8, '{{"a": {{"b": "x9"}}, "c": "c9", "n": "9"}}', 1),
  (10, 12, 10, '{{"a": {{"b": "b10"}}, "c": "c10"}}', 2)""")
stmt(f"""insert into {P}_eb values
  (1, 1, 11, '{{"a": {{"b": "e1"}}, "c": "d1", "n": "11"}}', 1),
  (2, 2, 0, '{{"a": {{"b": "e2"}}, "c": "d2", "n": "bad"}}', 1),
  (3, 5, 12, '{{"a": {{"b": "b3"}}, "c": "c3", "n": "13"}}', 1),
  (4, 5, 13, '{{"c": "d4", "n": "14"}}', 2),
  (5, null, 14, '{{"c": "dnull"}}', 1),
  (6, 13, 15, '{{"a": {{"b": "b6"}}, "c": "c6"}}', 1)""")
stmt(f"""insert into {P}_ev values
  (1, 'ab', 1), (2, 'ab', 3), (3, 'b', 2), (4, 'a', 4), (5, null, 5), (6, 'ac', 0)""")
stmt(f"""insert into {P}_en values
  (1, 1.0, 5), (2, 1.00, 3), (3, 2.5, 1), (4, 2.50, 2), (5, null, 4)""")
stmt(f"""insert into {P}_ex values
  (1, 1, 1, 'not json'), (2, 1, 2, '{{"r": {{"s": "ok"}}}}'),
  (3, 2, 3, '{{"r": {{"s": "no"}}}}'), (4, 3, 4, '{{"r": "flat"}}'),
  (5, 3, 0, '{{'), (6, null, 5, '{{"r": {{"s": "ok"}}}}')""")
stmt(f"insert into {P}_tk values (1, 'a', 10), (2, 'b', 20), (3, 'c', 30), (4, 'a', 40)")
stmt(f"""insert into {P}_att values
  (1, 1, 1), (2, 1, 2), (3, 2, 3), (4, 4, 1), (5, 4, 4), (6, 5, 2), (7, null, 1), (8, 12, 1),
  (9, 9, 1), (10, 13, 2), (11, 1, 1)""")
stmt(f"""insert into {P}_d values
  (1, 'open', 10), (2, 'open', 1), (3, 'closed', 30), (4, 'open', 40), (5, 'open', 50)""")
comment("""# Many more keys that the other side does not hold, so that the joins are selective.
""")
stmt(f"""insert into {P}_ea select 100 + i, 100 + i / 3, 1000 + i,
  jsonb_build_object('a', jsonb_build_object('b', 'fb' || i), 'c', 'fc' || i, 'n', i::varchar), i % 3
  from generate_series(0, 599) as s(i)""")
stmt(f"""insert into {P}_eb select 100 + i, 100 + i / 2, 5000 + i,
  jsonb_build_object('c', 'gc' || i), 2
  from generate_series(0, 399) as s(i)""")

run_all("With the first rows")

comment("""# First round of changes: new last rows, a new key in both event tables, attempts added and
# moved, kinds changed.
""")
stmt(f"""insert into {P}_ea values
  (11, 1, 16, '{{"a": {{"b": "b11"}}, "c": "c11", "n": "10"}}', 2),
  (12, 7, 17, '{{"c": "c12", "n": "11"}}', 1)""")
stmt(f"insert into {P}_eb values (7, 7, 18, '{{\"a\": {{\"b\": \"b7\"}}, \"c\": \"d7\"}}', 1)")
stmt(f"insert into {P}_ev values (7, 'b', 6), (8, 'ab', 7)")
stmt(f"insert into {P}_ex values (7, 2, 6, '{{\"r\": {{\"s\": \"ok\"}}}}')")
stmt(f"insert into {P}_att values (12, 7, 1), (13, 3, 2), (14, 3, 4)")
stmt(f"update {P}_att set id = 6 where rid = 9")
stmt(f"update {P}_tk set kind = 'a' where tid = 3")
stmt(f"update {P}_d set state = 'closed' where u = 1")
run_all("After the inserts and updates")

comment("""# Second round of changes: last rows deleted (the previous row becomes the result again), a
# value updated to NULL, attempts deleted.
""")
stmt(f"delete from {P}_ea where id in (11, 7)")
stmt(f"update {P}_eb set doc = null where id = 3")
stmt(f"delete from {P}_ev where id = 8")
stmt(f"delete from {P}_att where rid in (1, 2, 11)")
stmt(f"delete from {P}_tk where tid = 4")
run_all("After the deletes")

out.append("# Third round of changes: one event table and the attempts emptied.\n")
stmt(f"delete from {P}_eb")
stmt(f"delete from {P}_att")
run_all("After the tables are emptied")

out.append("# Cleanup.\n")
for name, _, _ in reversed(CASES):
    for mode in reversed(['off'] + [m for m, _ in MODES]):
        stmt(f"drop table {P}_{name}_{mode}")
for name, _ in reversed(VIEWS):
    stmt(f"drop view {name}")
for sql in reversed(TABLES):
    stmt(f"drop table {sql.split()[2]}")

open(sys.argv[1], 'w').write("\n".join(out))
print(len(CASES), 'cases,', sum(1 for o in out if o.startswith(('statement', 'query'))), 'records')
