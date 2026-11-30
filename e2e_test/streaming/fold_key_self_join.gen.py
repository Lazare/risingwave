"""Generates `e2e_test/streaming/fold_key_self_join.slt`, the differential test of
`streaming_fold_key_self_join` (the extended form of `SelfAggregateJoinRule`): every query is
materialized with and without the variable, and both materialized views must hold the same rows,
and the rows of the batch query, after the backfill and after each round of changes of the
relation and of the joined tables.

Usage: python3 e2e_test/streaming/fold_key_self_join.gen.py e2e_test/streaming/fold_key_self_join.slt
"""
import sys

T, ITEMS, A, B, C, RAW = 'fks_t', 'fks_items', 'fks_a', 'fks_b', 'fks_c', 'fks_raw'
TV, TG, TK2 = 'fks_tv', 'fks_tg', 'fks_tk2'
VARIABLE = 'streaming_fold_key_self_join'

# The aggregation per row of `t`, in the shapes of the planner tests.
PER_T = (f"select t.id, string_agg(i.name, ',' order by i.name) as names, count(i.id) as cnt, sum(i.x) as sx "
         f"from {T} t cross join jsonb_array_elements_text(t.arr) e(v) left join {ITEMS} i on i.id = e.v group by t.id")

CASES = [
    ('base', 'aggregation per row joined back on the key, under left joins that duplicate the rows',
     f"with per_t as ({PER_T}) "
     f"select t.id, t.s, a.v, bb.sv, c.w, per_t.names, per_t.cnt, per_t.sx from {T} t "
     f"left join {A} a on t.aid = a.id left join (select tid, sum(v) as sv from {B} group by tid) bb on bb.tid = t.id "
     f"left join {C} c on c.tid = t.id left join per_t on per_t.id = t.id"),
    ('subquery', 'correlated subquery that reads the table again by its key',
     f"select t.id, t.s, c.w, (select count(i.id) from {T} t2 cross join jsonb_array_elements_text(t2.arr) e(v) "
     f"left join {ITEMS} i on i.id = e.v where t2.id = t.id) as cnt from {T} t left join {C} c on c.tid = t.id"),
    ('dedup_view', 'shared relation: a deduplicated view keyed by a nullable partition column',
     f"with per_t as (select tv.id, string_agg(i.name, ',' order by i.name) as names, count(*) as cnt "
     f"from {TV} tv cross join jsonb_array_elements_text(tv.arr) e(v) left join {ITEMS} i on i.id = e.v group by tv.id) "
     f"select tv.id, tv.s, c.w, per_t.names, per_t.cnt from {TV} tv left join {C} c on c.tid = tv.id "
     f"left join per_t on per_t.id = tv.id"),
    ('grouped_view', 'shared relation: a grouped view keyed by its group key',
     f"with per_t as (select tg.id, max(i.x) as mx, count(i.id) as cnt from {TG} tg "
     f"cross join jsonb_array_elements_text(tg.arr) e(v) left join {ITEMS} i on i.id = e.v group by tg.id) "
     f"select tg.id, tg.s, c.w, per_t.mx, per_t.cnt from {TG} tg left join {C} c on c.tid = tg.id "
     f"left join per_t on per_t.id = tg.id"),
    ('stacked', 'two stacked aggregations, the first grouped by the key and the element',
     f"with per_e as (select t.id, e.v, max(i.x) as mx, count(*) as k from {T} t cross join jsonb_array_elements_text(t.arr) e(v) "
     f"left join {ITEMS} i on i.id = e.v group by t.id, e.v), "
     f"per_t as (select id, sum(mx) as total, sum(k) as k, string_agg(v, ',' order by v) as vs from per_e group by id) "
     f"select t.id, t.s, c.w, per_t.total, per_t.k, per_t.vs from {T} t left join {C} c on c.tid = t.id "
     f"left join per_t on per_t.id = t.id"),
    ('distinct', 'count of distinct values',
     f"with per_t as (select t.id, count(distinct i.name) as names, count(distinct e.v) as vals from {T} t "
     f"cross join jsonb_array_elements_text(t.arr) e(v) left join {ITEMS} i on i.id = e.v group by t.id) "
     f"select t.id, t.s, c.w, per_t.names, per_t.vals from {T} t left join {C} c on c.tid = t.id "
     f"left join per_t on per_t.id = t.id"),
    ('filters', 'filters on both sides over columns of the table',
     f"with per_t as (select t.id, count(*) as cnt from {T} t cross join jsonb_array_elements_text(t.arr) e(v) "
     f"where t.n > 0 and e.v <> 'z' group by t.id) "
     f"select t.id, t.s, per_t.cnt from {T} t left join per_t on per_t.id = t.id where t.s <> 'x'"),
    ('inner', 'inner join back, the aggregation on the left side',
     f"with per_t as (select t.id, count(i.id) as cnt, sum(i.x) as sx from {T} t cross join jsonb_array_elements_text(t.arr) e(v) "
     f"left join {ITEMS} i on i.id = e.v group by t.id) "
     f"select t.id, t.s, per_t.cnt, per_t.sx from per_t join {T} t on per_t.id = t.id"),
    ('inner_items', 'inner join with the other table inside the aggregation',
     f"with per_t as (select t.id, count(*) as cnt, min(i.name) as mn from {T} t cross join jsonb_array_elements_text(t.arr) e(v) "
     f"join {ITEMS} i on i.id = e.v group by t.id) "
     f"select t.id, t.n, per_t.cnt, per_t.mn from {T} t left join per_t on per_t.id = t.id"),
    ('two_columns', 'condition on the key and another column of the table in the group key',
     f"with per_t as (select t.id, t.s, count(*) as cnt from {T} t cross join jsonb_array_elements_text(t.arr) e(v) group by t.id, t.s) "
     f"select t.id, t.n, per_t.cnt from {T} t left join per_t on per_t.id = t.id and per_t.s = t.s"),
    # Kept: the same rows with and without the variable.
    ('kept_not_unique', 'kept: shared relation joined on a column that is not a unique key of it',
     f"with per_t as (select tk2.id, count(*) as cnt from {TK2} tk2 cross join jsonb_array_elements_text(tk2.arr) e(v) group by tk2.id) "
     f"select tk2.id, tk2.aid, tk2.s, per_t.cnt from {TK2} tk2 left join per_t on per_t.id = tk2.id"),
    ('kept_not_key', 'kept: aggregation grouped by a column that is not a key',
     f"with per_n as (select t.n, count(*) as cnt from {T} t cross join jsonb_array_elements_text(t.arr) e(v) group by t.n) "
     f"select t.id, per_n.cnt from {T} t left join per_n on per_n.n = t.n"),
]

out = []


def stmt(sql):
    out.append(f"statement ok\n{sql};\n")


def query(types, sql, rows):
    out.append(f"query {types}\n{sql};\n----\n" + "\n".join(rows) + "\n")


def compare(name):
    columns = '*'
    a, b = f"fks_{name}_on", f"fks_{name}_off"
    query('III',
          f"select\n  (select count(*) from (select {columns} from {a} except select {columns} from {b}) x),\n"
          f"  (select count(*) from (select {columns} from {b} except select {columns} from {a}) y),\n"
          f"  (select count(*) from {a}) - (select count(*) from {b})",
          ["0 0 0"])


def compare_batch(name, sql):
    columns = '*'
    a = f"fks_{name}_on"
    query('III',
          f"select\n  (select count(*) from (select {columns} from {a} except select {columns} from ({sql}) q) x),\n"
          f"  (select count(*) from (select {columns} from ({sql}) q except select {columns} from {a}) y),\n"
          f"  (select count(*) from {a}) - (select count(*) from ({sql}) q)",
          ["0 0 0"])


def compare_all(title):
    out.append(f"# {title}: with and without the variable, every materialized view holds the same rows.\n")
    for name, _, _ in CASES:
        compare(name)
    out.append(f"# {title}: with the variable, every materialized view holds the rows of its query.\n")
    for name, _, sql in CASES:
        compare_batch(name, sql)


out.append("""# Differential test of `streaming_fold_key_self_join`: every query is materialized twice, with
# and without the folding of the join back on the key, and both materialized views must hold the
# same rows, and the rows of the batch query, after the backfill and after each round of changes.
#
# Generated by `python3 e2e_test/streaming/fold_key_self_join.gen.py <this file>`: edit the list of
# queries there and regenerate rather than editing by hand.
""")
stmt("SET RW_IMPLICIT_FLUSH TO true")
# A subquery that reads the table again by its key becomes a join back (in both settings).
stmt("set streaming_simplify_subquery_unnesting = true")
stmt(f"create table {T} (id int primary key, s varchar, arr jsonb, aid int, n int)")
stmt(f"create table {ITEMS} (id varchar primary key, x int, name varchar)")
stmt(f"create table {A} (id int primary key, v int)")
stmt(f"create table {B} (tid int, v int)")
stmt(f"create table {C} (tid int, w int)")
stmt(f"create table {RAW} (id int, ts int, s varchar, arr jsonb, aid int)")
stmt(f"create view {TV} as select id, s, arr, aid from (select *, row_number() over (partition by id order by ts desc) as rn from {RAW}) x where rn = 1")
stmt(f"create view {TG} as select id, max(s) as s, max(arr::varchar)::jsonb as arr from {RAW} group by id")
stmt(f"create view {TK2} as select id, s, arr, aid from (select *, row_number() over (partition by id, aid order by ts desc) as rn from {RAW}) x where rn = 1")

out.append("# Rows present before the materialized views are created: they go through the backfill.\n")
stmt(f"""insert into {T} values
  (1, 'a', '["i1", "i2", "i1"]', 1, 1),
  (2, 'b', '[]', 2, 0),
  (3, null, null, null, null),
  (4, 'x', '["i3", "zz", null]', 1, 2),
  (5, 'c', '["z", "i2"]', 9, -1),
  (6, 'd', '["i4"]', 2, 3)""")
stmt(f"insert into {ITEMS} values ('i1', 10, 'one'), ('i2', null, 'two'), ('i3', 3, null), ('z', 7, 'zed')")
stmt(f"insert into {A} values (1, 100), (2, 200)")
stmt(f"insert into {B} values (1, 1), (1, 2), (4, null), (null, 5)")
stmt(f"insert into {C} values (1, 10), (1, 11), (2, 20), (5, 50), (5, 50), (null, 0)")
stmt(f"""insert into {RAW} values
  (1, 1, 'r1', '["i1"]', 1),
  (1, 2, 'r1b', '["i1", "i2"]', 1),
  (2, 1, 'r2', '[]', 2),
  (null, 1, 'rn', '["i3"]', 1),
  (3, 1, 'r3', null, 3),
  (3, 2, 'r3x', '["z"]', 4)""")

for sfx in ('off', 'on'):
    stmt(f"set {VARIABLE} = {'true' if sfx == 'on' else 'false'}")
    for name, comment, sql in CASES:
        out.append(f"# {comment}\n")
        stmt(f"create materialized view fks_{name}_{sfx} as {sql}")
stmt(f"set {VARIABLE} = false")

compare_all("After the backfill")

out.append("# Spot checks of the rows themselves: no group gives NULL, not 0.\n")
query('III', f"select id, cnt, count(*) from fks_base_on group by id, cnt order by id",
      ['1 3 2', '2 NULL 1', '3 NULL 1', '4 1 1', '5 2 2', '6 0 1'])
query('II', f"select id, cnt from fks_filters_on order by id",
      ['1 3', '2 NULL', '5 NULL', '6 1'])

out.append("# First round of changes: new rows, rows written again with an existing primary key.\n")
stmt(f"""insert into {T} values (7, 'e', '["i1", "i9"]', 1, 1), (8, 'f', '[null]', null, 5)""")
stmt(f"""insert into {T} values (2, 'b2', '["i2", "i3"]', 1, 4)""")
stmt(f"insert into {ITEMS} values ('i9', 9, 'nine'), ('zz', 1, 'zz')")
stmt(f"insert into {C} values (7, 70), (2, 21)")
stmt(f"insert into {B} values (7, 3)")
stmt(f"""insert into {RAW} values (1, 3, 'r1c', '["i9"]', 1), (4, 1, 'r4', '["i1", "i1"]', 2), (null, 2, 'rn2', '[]', 1)""")
compare_all("After the inserts")

out.append("# Second round of changes: the relation is updated (arrays, filtered columns, keys of the lookups), the joined tables too.\n")
stmt(f"""update {T} set arr = '["i4"]' where id = 1""")
stmt(f"update {T} set n = 0, s = 'x' where id = 6")
stmt(f"update {T} set n = 7 where id = 2")
stmt(f"""update {T} set arr = '["z", "z"]', aid = 2 where id = 3""")
stmt(f"update {T} set arr = null where id = 4")
stmt(f"delete from {T} where id = 8")
stmt(f"update {ITEMS} set name = 'uno', x = null where id = 'i1'")
stmt(f"update {ITEMS} set x = 4 where id = 'i2'")
stmt(f"insert into {ITEMS} values ('i4', 44, 'four')")
stmt(f"delete from {ITEMS} where id = 'z'")
stmt(f"delete from {C} where tid = 1 and w = 11")
stmt(f"update {C} set tid = 3 where tid = 5")
stmt(f"update {A} set v = 101 where id = 1")
stmt(f"delete from {B} where tid = 1 and v = 1")
stmt(f"""update {RAW} set arr = '["i4", "i9"]' where id = 1 and ts = 3""")
stmt(f"delete from {RAW} where id = 3 and aid = 4")
stmt(f"update {RAW} set s = 'rnn' where id is null")
compare_all("After the updates and deletes")

out.append("# Third round of changes: the relation is emptied, then filled again.\n")
stmt(f"delete from {T}")
stmt(f"delete from {RAW}")
compare_all("After the relation is emptied")
stmt(f"""insert into {T} values (1, 'a', '["i4", "i2"]', 2, 2), (9, 'g', '[]', 1, 1), (10, 'h', '["i9", null, "i9"]', null, 0)""")
stmt(f"""insert into {RAW} values (1, 5, 'q1', '["i2"]', 1), (null, 5, 'qn', '["i9"]', 2), (5, 1, 'q5', '[]', 1)""")
stmt(f"delete from {ITEMS} where id = 'i2'")
compare_all("After the relation is filled again")

out.append("# Cleanup.\n")
for sfx in ('on', 'off'):
    for name, _, _ in reversed(CASES):
        stmt(f"drop materialized view fks_{name}_{sfx}")
for view in (TK2, TG, TV):
    stmt(f"drop view {view}")
for table in (RAW, C, B, A, ITEMS, T):
    stmt(f"drop table {table}")
stmt(f"set {VARIABLE} = false")
stmt("set streaming_simplify_subquery_unnesting = false")

open(sys.argv[1], 'w').write("\n".join(out))
print(len(CASES), 'cases,', sum(1 for o in out if o.startswith(('statement', 'query'))), 'records')
