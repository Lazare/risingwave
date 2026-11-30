"""Generates `e2e_test/batch/fold_key_self_join.slt`, the differential test of
`batch_fold_key_self_join` (the extended form of `SelfAggregateJoinRule` in batch plans): every
query is run as a batch `INSERT ... SELECT` with and without the variable, and both results must
hold the same rows (as multisets), after each round of changes of the relation and of the joined
tables.

Usage: python3 e2e_test/batch/fold_key_self_join.gen.py e2e_test/batch/fold_key_self_join.slt
"""
import sys

T, ITEMS, A, B, C, RAW = 'bfk_t', 'bfk_items', 'bfk_a', 'bfk_b', 'bfk_c', 'bfk_raw'
TV, TG = 'bfk_tv', 'bfk_tg'
VARIABLE = 'batch_fold_key_self_join'

PER_T = (f"select t.id, string_agg(i.name, ',' order by i.name) as names, count(i.id) as cnt, sum(i.x) as sx "
         f"from {T} t cross join jsonb_array_elements_text(t.arr) e(v) left join {ITEMS} i on i.id = e.v group by t.id")

# (name, comment, columns compared, query).
CASES = [
    ('base', 'aggregation per row joined back on the key, under left joins that duplicate the rows',
     ['id', 's', 'v', 'sv', 'w', 'names', 'cnt', 'sx'],
     f"with per_t as ({PER_T}) "
     f"select t.id, t.s, a.v, bb.sv, c.w, per_t.names, per_t.cnt, per_t.sx from {T} t "
     f"left join {A} a on t.aid = a.id left join (select tid, sum(v) as sv from {B} group by tid) bb on bb.tid = t.id "
     f"left join {C} c on c.tid = t.id left join per_t on per_t.id = t.id"),
    ('stacked', 'two stacked aggregations, the first grouped by the key and the element',
     ['id', 's', 'w', 'total', 'k', 'vs'],
     f"with per_e as (select t.id, e.v, max(i.x) as mx, count(*) as k from {T} t cross join jsonb_array_elements_text(t.arr) e(v) "
     f"left join {ITEMS} i on i.id = e.v group by t.id, e.v), "
     f"per_t as (select id, sum(mx) as total, sum(k) as k, string_agg(v, ',' order by v) as vs from per_e group by id) "
     f"select t.id, t.s, c.w, per_t.total, per_t.k, per_t.vs from {T} t left join {C} c on c.tid = t.id "
     f"left join per_t on per_t.id = t.id"),
    ('distinct', 'count of distinct values', ['id', 's', 'w', 'names', 'vals'],
     f"with per_t as (select t.id, count(distinct i.name) as names, count(distinct e.v) as vals from {T} t "
     f"cross join jsonb_array_elements_text(t.arr) e(v) left join {ITEMS} i on i.id = e.v group by t.id) "
     f"select t.id, t.s, c.w, per_t.names, per_t.vals from {T} t left join {C} c on c.tid = t.id "
     f"left join per_t on per_t.id = t.id"),
    ('filters', 'filters on both sides over columns of the table', ['id', 's', 'cnt'],
     f"with per_t as (select t.id, count(*) as cnt from {T} t cross join jsonb_array_elements_text(t.arr) e(v) "
     f"where t.n > 0 and e.v <> 'z' group by t.id) "
     f"select t.id, t.s, per_t.cnt from {T} t left join per_t on per_t.id = t.id where t.s <> 'x'"),
    ('inner', 'inner join back, the aggregation on the left side', ['id', 's', 'cnt', 'sx'],
     f"with per_t as (select t.id, count(i.id) as cnt, sum(i.x) as sx from {T} t cross join jsonb_array_elements_text(t.arr) e(v) "
     f"left join {ITEMS} i on i.id = e.v group by t.id) "
     f"select t.id, t.s, per_t.cnt, per_t.sx from per_t join {T} t on per_t.id = t.id"),
    ('inner_items', 'inner join with the other table inside the aggregation', ['id', 'n', 'cnt', 'mn'],
     f"with per_t as (select t.id, count(*) as cnt, min(i.name) as mn from {T} t cross join jsonb_array_elements_text(t.arr) e(v) "
     f"join {ITEMS} i on i.id = e.v group by t.id) "
     f"select t.id, t.n, per_t.cnt, per_t.mn from {T} t left join per_t on per_t.id = t.id"),
    ('subquery', 'correlated subquery that reads the table again by its key', ['id', 's', 'w', 'cnt'],
     f"select t.id, t.s, c.w, (select count(i.id) from {T} t2 cross join jsonb_array_elements_text(t2.arr) e(v) "
     f"left join {ITEMS} i on i.id = e.v where t2.id = t.id) as cnt from {T} t left join {C} c on c.tid = t.id"),
    # Kept: the same rows with and without the variable.
    ('kept_dedup_view', 'kept: a deduplicated view, read twice by a batch plan', ['id', 's', 'w', 'names', 'cnt'],
     f"with per_t as (select tv.id, string_agg(i.name, ',' order by i.name) as names, count(*) as cnt "
     f"from {TV} tv cross join jsonb_array_elements_text(tv.arr) e(v) left join {ITEMS} i on i.id = e.v group by tv.id) "
     f"select tv.id, tv.s, c.w, per_t.names, per_t.cnt from {TV} tv left join {C} c on c.tid = tv.id "
     f"left join per_t on per_t.id = tv.id"),
    ('kept_grouped_view', 'kept: a grouped view, read twice by a batch plan', ['id', 's', 'mx', 'cnt'],
     f"with per_t as (select tg.id, max(i.x) as mx, count(i.id) as cnt from {TG} tg "
     f"cross join jsonb_array_elements_text(tg.arr) e(v) left join {ITEMS} i on i.id = e.v group by tg.id) "
     f"select tg.id, tg.s, per_t.mx, per_t.cnt from {TG} tg left join per_t on per_t.id = tg.id"),
    ('kept_impure', 'kept: an impure expression in the derived rows', ['id', 's', 'cnt'],
     f"with per_t as (select t.id, count(*) as cnt from {T} t cross join jsonb_array_elements_text(t.arr) e(v) "
     f"where random() < 2 group by t.id) "
     f"select t.id, t.s, per_t.cnt from {T} t left join per_t on per_t.id = t.id"),
    ('kept_not_key', 'kept: aggregation grouped by a column that is not a key', ['id', 'cnt'],
     f"with per_n as (select t.n, count(*) as cnt from {T} t cross join jsonb_array_elements_text(t.arr) e(v) group by t.n) "
     f"select t.id, per_n.cnt from {T} t left join per_n on per_n.n = t.n"),
]

out = []


def result(name, sfx):
    return f"bfk_{name}_{sfx}"


def stmt(sql):
    out.append(f"statement ok\n{sql};\n")


def query(types, sql, rows):
    out.append(f"query {types}\n{sql};\n----\n" + "\n".join(rows) + "\n")


def grouped(table, columns):
    exprs = ", ".join(f"{c} as c{i}" for i, c in enumerate(columns))
    keys = ", ".join(f"c{i}" for i in range(len(columns)))
    return f"select {keys}, count(*) as n from (select {exprs} from {table}) z group by {keys}"


def run_all(title):
    out.append(f"# {title}: every query with and without the variable.\n")
    for name, comment, columns, sql in CASES:
        on, off = result(name, 'on'), result(name, 'off')
        out.append(f"# {comment}\n")
        stmt(f"delete from {off}")
        stmt(f"delete from {on}")
        stmt(f"set {VARIABLE} = false")
        stmt(f"insert into {off} {sql}")
        stmt(f"set {VARIABLE} = true")
        stmt(f"insert into {on} {sql}")
        stmt(f"set {VARIABLE} = false")
        query('III',
              f"select\n  (select count(*) from ({grouped(on, columns)} except {grouped(off, columns)}) x),\n"
              f"  (select count(*) from ({grouped(off, columns)} except {grouped(on, columns)}) y),\n"
              f"  (select count(*) from {on}) - (select count(*) from {off})",
              ["0 0 0"])


out.append("""# Differential test of `batch_fold_key_self_join`: every query is run as a batch `INSERT ...
# SELECT` with and without the variable, and both results must hold the same rows, after each round
# of changes of the data.
#
# Generated by `python3 e2e_test/batch/fold_key_self_join.gen.py <this file>`: edit the list of
# queries there and regenerate rather than editing by hand.
""")
stmt("SET RW_IMPLICIT_FLUSH TO true")
stmt(f"set {VARIABLE} = false")
# A subquery that reads the table again by its key becomes a join back (in both settings).
stmt("set batch_simplify_subquery_unnesting = true")
stmt(f"create table {T} (id int primary key, s varchar, arr jsonb, aid int, n int)")
stmt(f"create table {ITEMS} (id varchar primary key, x int, name varchar)")
stmt(f"create table {A} (id int primary key, v int)")
stmt(f"create table {B} (tid int, v int)")
stmt(f"create table {C} (tid int, w int)")
stmt(f"create table {RAW} (id int, ts int, s varchar, arr jsonb, aid int)")
stmt(f"create view {TV} as select id, s, arr, aid from (select *, row_number() over (partition by id order by ts desc) as rn from {RAW}) x where rn = 1")
stmt(f"create view {TG} as select id, max(s) as s, max(arr::varchar)::jsonb as arr from {RAW} group by id")

out.append("# The result tables: one per query and setting, with the columns of the query.\n")
for name, _, _, sql in CASES:
    for sfx in ('off', 'on'):
        stmt(f"create table {result(name, sfx)} as {sql} limit 0")

out.append("# First data: NULLs, empty arrays, duplicated elements, elements without an item, rows duplicated by the joins.\n")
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
run_all("First data")

out.append("# Spot checks of the rows themselves: no group gives NULL, not 0.\n")
query('III', f"select id, cnt, count(*) from {result('base', 'on')} group by id, cnt order by id",
      ['1 3 2', '2 NULL 1', '3 NULL 1', '4 1 1', '5 2 2', '6 0 1'])
query('II', f"select id, cnt from {result('filters', 'on')} order by id",
      ['1 3', '2 NULL', '5 NULL', '6 1'])

out.append("# Second round: new rows, rows written again with an existing key, updates of every table.\n")
stmt(f"""insert into {T} values (7, 'e', '["i1", "i9"]', 1, 1), (8, 'f', '[null]', null, 5)""")
stmt(f"""insert into {T} values (2, 'b2', '["i2", "i3"]', 1, 4)""")
stmt(f"insert into {ITEMS} values ('i9', 9, 'nine'), ('zz', 1, 'zz')")
stmt(f"insert into {C} values (7, 70), (2, 21)")
stmt(f"""update {T} set arr = '["z", "z"]', aid = 2 where id = 3""")
stmt(f"update {T} set n = 0, s = 'x' where id = 6")
stmt(f"update {ITEMS} set name = 'uno', x = null where id = 'i1'")
stmt(f"""insert into {RAW} values (1, 3, 'r1c', '["i9"]', 1), (4, 1, 'r4', '["i1", "i1"]', 2)""")
run_all("Second round")

out.append("# Third round: deletes, and the items of some elements removed.\n")
stmt(f"delete from {ITEMS} where id in ('z', 'i3')")
stmt(f"delete from {T} where id = 8")
stmt(f"update {T} set arr = null where id = 4")
stmt(f"delete from {C} where tid = 1 and w = 11")
stmt(f"delete from {RAW} where id = 3 and aid = 4")
run_all("Third round")

out.append("# Fourth round: the joined tables are emptied.\n")
stmt(f"delete from {ITEMS}")
stmt(f"delete from {C}")
run_all("Fourth round")

out.append("# Cleanup.\n")
for name, _, _, _ in reversed(CASES):
    for sfx in ('on', 'off'):
        stmt(f"drop table {result(name, sfx)}")
for view in (TG, TV):
    stmt(f"drop view {view}")
for table in (RAW, C, B, A, ITEMS, T):
    stmt(f"drop table {table}")
stmt(f"set {VARIABLE} = false")
stmt("set batch_simplify_subquery_unnesting = false")

open(sys.argv[1], 'w').write("\n".join(out))
print(len(CASES), 'cases,', sum(1 for o in out if o.startswith(('statement', 'query'))), 'records')
