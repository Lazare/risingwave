"""Generates `e2e_test/streaming/broadcast_small_join_side.slt`, the differential test of
`streaming_broadcast_small_join_side` (a join on the same constant on both sides runs in every
actor: the large side is spread by a salt computed from its stream key, the small side is copied
once per virtual node): every query is materialized with and without the variable, and both
materialized views must hold the same rows, with the same multiplicities, as the batch query,
after the backfill and after each round of changes, including the small side going from one row
to none and back, and its key changing. Cross joins (`streaming_allow_cross_join`) are compared with
the same joins written on a constant key by hand, for every join type.

Usage: python3 e2e_test/streaming/broadcast_small_join_side.gen.py e2e_test/streaming/broadcast_small_join_side.slt
"""
import sys

F, N, C, G = 'sbsj_f', 'sbsj_n', 'sbsj_c', 'sbsj_g'
VARS_ON = ['streaming_allow_cross_join = true',
           'streaming_broadcast_small_join_side = true',
           'streaming_broadcast_small_join_side_max_estimated_rows = 100']
VARS_OFF = ['streaming_allow_cross_join = true',
            'streaming_broadcast_small_join_side = false',
            'streaming_broadcast_small_join_side_max_estimated_rows = 0']

FK = f"(select k, g, x, 1 as one from {F})"
MAIN = f"(select name, rate, lo, 1 as one from {C} where name = 'main')"

# (name, columns of the result, query). `{sfx}` is replaced by `on` or `off`.
CASES = [
    # A side with at most one row: a primary key fixed by an equality.
    ('left_pk', 'k int, x int, rate int',
     f"select f.k, f.x, c.rate from {FK} f left join {MAIN} c on f.one = c.one"),
    ('inner_pk', 'k int, rate int, lo int',
     f"select f.k, c.rate, c.lo from {FK} f join {MAIN} c on f.one = c.one"),
    ('left_pk_cond', 'k int, rate int',
     f"select f.k, c.rate from {FK} f left join {MAIN} c on f.one = c.one and f.x > c.lo"),
    ('inner_pk_cond', 'k int, rate int',
     f"select f.k, c.rate from {FK} f join {MAIN} c on f.one = c.one and f.x > c.lo"),
    # An aggregation without group key: always one row.
    ('left_agg', 'k int, mr int, cnt bigint',
     f"select f.k, m.mr, m.cnt from {FK} f left join "
     f"(select 1 as one, max(rate) as mr, count(*) as cnt from {C}) m on f.one = m.one"),
    ('inner_agg_cond', 'k int, mr int',
     f"select f.k, m.mr from {FK} f join (select 1 as one, max(rate) as mr from {C}) m "
     f"on f.one = m.one and f.x < m.mr"),
    # Limits: one row, at most 10 rows, or more (threshold of the estimates).
    ('left_limit1', 'k int, rate int',
     f"select f.k, t.rate from {FK} f left join "
     f"(select rate, 1 as one from {C} order by rate desc, name limit 1) t on f.one = t.one"),
    ('inner_limit3', 'k int, rate int',
     f"select f.k, t.rate from {FK} f join "
     f"(select rate, 1 as one from {C} order by rate, name limit 3) t on f.one = t.one"),
    ('inner_limit11', 'k int, rate int',
     f"select f.k, t.rate from {FK} f join "
     f"(select rate, 1 as one from {C} order by rate, name limit 11) t on f.one = t.one"),
    # A primary key restricted to a list of constants, a union of one-row sides.
    ('left_in_list', 'k int, name varchar, rate int',
     f"select f.k, c.name, c.rate from {FK} f left join "
     f"(select name, rate, 1 as one from {C} where name in ('main', 'other', 'none')) c "
     f"on f.one = c.one"),
    ('left_union', 'k int, rate int',
     f"select f.k, u.rate from {FK} f left join "
     f"(select rate, 1 as one from {C} where name = 'main' union all "
     f"select max(rate), 1 from {C}) u on f.one = u.one"),
    # Semi and anti joins.
    ('semi', 'k int',
     f"select f.k from {FK} f where f.one in (select 1 from {C} where name = 'main')"),
    ('anti', 'k int',
     f"select f.k from {FK} f where not exists (select 1 from {MAIN} c where c.one = f.one)"),
    ('anti_cond', 'k int',
     f"select f.k from {FK} f where not exists "
     f"(select 1 from {MAIN} c where c.one = f.one and c.rate > f.x)"),
    ('semi_cond', 'k int',
     f"select f.k from {FK} f where exists "
     f"(select 1 from {MAIN} c where c.one = f.one and c.lo <= f.x)"),
    # The small side on the left.
    ('right_mirror', 'rate int, k int',
     f"select c.rate, f.k from {MAIN} c right join {FK} f on f.one = c.one"),
    ('inner_mirror', 'rate int, k int',
     f"select c.rate, f.k from {MAIN} c join {FK} f on c.one = f.one"),
    # A large side without primary key, with duplicate rows.
    ('dup_left', 'g int, x int, rate int',
     f"select n.g, n.x, c.rate from (select g, x, 1 as one from {N}) n left join {MAIN} c "
     f"on n.one = c.one"),
    # Operators above the join, and a view read by another view.
    ('agg_above', 'rate int, cnt bigint, sx bigint',
     f"select c.rate, count(*) as cnt, sum(f.x) as sx from {FK} f left join {MAIN} c "
     f"on f.one = c.one group by c.rate"),
    ('mv_on_mv', 'rate int, cnt bigint',
     "select rate, count(*) as cnt from sbsj_left_pk_{sfx} group by rate"),
    ('join_on_mv', 'k int, rate int, g int',
     "select v.k, v.rate, f.g from sbsj_left_pk_{sfx} v join " + F + " f on v.k = f.k"),
    # A gate: a view of zero or one row in practice, not provably.
    ('gate', 'k int',
     f"select f.k from {FK} f join (select 1 as one from {G} where is_open order by id limit 1) g "
     f"on f.one = g.one"),
    # Kept by the rule: the small side is the preserved one, or the join is a full join.
    ('kept_right', 'k int, rate int',
     f"select f.k, c.rate from {FK} f right join {MAIN} c on f.one = c.one"),
    ('kept_full', 'k int, rate int',
     f"select f.k, c.rate from {FK} f full join {MAIN} c on f.one = c.one"),
    # rc18: semi and anti joins whose equalities compare a constant of the outer side with a column
    # that the inner side fixes to the same constant (`lo = 1`): a one-row gate. The rows of the
    # table with `lo = 1` go from none to one, to many, and back to none over the rounds.
    ('c1_semi', 'k int',
     f"select f.k from {FK} f where exists (select 1 from {C} c where c.lo = 1 and c.lo = f.one)"),
    ('c1_in', 'k int',
     f"select f.k from {FK} f where f.one in (select lo from {C} where lo = 1)"),
    ('c1_anti', 'k int, x int',
     f"select f.k, f.x from {FK} f where not exists "
     f"(select 1 from {C} c where c.lo = 1 and c.lo = f.one)"),
    ('c1_semi_outer_cond', 'k int',
     f"select f.k from {FK} f where exists "
     f"(select 1 from {C} c where c.lo = 1 and c.lo = f.one and f.x > 3)"),
    ('c1_anti_outer_cond', 'k int',
     f"select f.k from {FK} f where not exists "
     f"(select 1 from {C} c where c.lo = 1 and c.lo = f.one and f.x > 3)"),
    ('c1_semi_filter', 'k int, g int',
     f"select f.k, f.g from {F} f where f.g = 1 and exists "
     f"(select 1 from {C} c where c.lo = 1 and c.lo = f.g)"),
    ('c1_semi_srf', 'k int, e int',
     f"select u.k, u.e from (select k, unnest(array[g, x]) as e, 1 as one from {F}) u "
     f"where exists (select 1 from {C} c where c.lo = 1 and c.lo = u.one)"),
    # Kept: another correlated condition, another constant, a column that nothing fixes.
    ('c1_kept_corr', 'k int',
     f"select f.k from {FK} f where exists "
     f"(select 1 from {C} c where c.lo = 1 and c.lo = f.one and c.rate > f.x)"),
    ('c1_kept_other', 'k int',
     f"select f.k from {FK} f where exists (select 1 from {C} c where c.lo = 2 and c.lo = f.one)"),
    ('c1_kept_null', 'k int',
     f"select f.k from {FK} f where not exists (select 1 from {C} c where c.lo = f.one)"),
    # rc18: column facts through a set-returning function and a grouped aggregation of a constant;
    # an aggregation of a constant without group key is NULL on an empty input (kept).
    ('srf_left_pk', 'k int, e int, rate int',
     f"select u.k, u.e, c.rate from (select k, generate_series(1, 2) as e, 1 as one from {F}) u "
     f"left join {MAIN} c on u.one = c.one"),
    ('agg_const', 'k int, rate int',
     f"select f.k, d.rate from {FK} f join (select rate, max(1) as one from {C} "
     f"where name in ('main', 'other') group by rate) d on f.one = d.one"),
    ('simple_agg_const', 'k int, cnt bigint',
     f"select f.k, m.cnt from {FK} f join (select max(1) as one, count(*) as cnt from {C}) m "
     f"on f.one = m.one"),
]

# Cross joins (`streaming_allow_cross_join`): (name, columns, the cross join, the same join written
# on a constant key by hand). Each is materialized with the broadcast on (`_on`) and off (`_off`),
# and compared with the hand-written view (`_ref`, broadcast off) and the batch query.
CROSS = [
    ('x_inner', 'k int, rate int',
     f"select f.k, c.rate from {F} f cross join (select rate from {C} where name = 'main') c",
     f"select f.k, c.rate from {FK} f join {MAIN} c on f.one = c.one"),
    ('x_comma', 'k int, rate int',
     f"select f.k, c.rate from {F} f, {C} c where c.name = 'main'",
     f"select f.k, c.rate from {FK} f join {MAIN} c on f.one = c.one"),
    ('x_left', 'k int, rate int',
     f"select f.k, c.rate from {F} f left join (select rate from {C} where name = 'main') c on true",
     f"select f.k, c.rate from {FK} f left join {MAIN} c on f.one = c.one"),
    ('x_left_cond', 'k int, rate int',
     f"select f.k, c.rate from {F} f left join (select rate, lo from {C} where name = 'main') c "
     f"on f.x > c.lo",
     f"select f.k, c.rate from {FK} f left join {MAIN} c on f.one = c.one and f.x > c.lo"),
    ('x_right', 'k int, rate int',
     f"select f.k, c.rate from {F} f right join (select rate from {C} where name = 'main') c on true",
     f"select f.k, c.rate from {FK} f right join {MAIN} c on f.one = c.one"),
    ('x_full', 'k int, rate int',
     f"select f.k, c.rate from {F} f full join (select rate from {C} where name = 'main') c on true",
     f"select f.k, c.rate from {FK} f full join {MAIN} c on f.one = c.one"),
    ('x_semi', 'k int',
     f"select f.k from {F} f where exists (select 1 from {C} where name = 'main')",
     f"select f.k from {FK} f where f.one in (select 1 from {C} where name = 'main')"),
    ('x_anti', 'k int',
     f"select f.k from {F} f where not exists (select 1 from {C} where name = 'main')",
     f"select f.k from {FK} f where not exists (select 1 from {MAIN} c where c.one = f.one)"),
    # Uncorrelated semi and anti joins: a one-row gate on the emptiness of the whole table.
    ('x_exists', 'k int',
     f"select f.k from {F} f where exists (select 1 from {C})",
     f"select f.k from {FK} f where f.one in (select 1 from {C})"),
    ('x_not_exists', 'k int, x int',
     f"select f.k, f.x from {F} f where not exists (select 1 from {C} where rate > 4)",
     f"select f.k, f.x from {FK} f where not exists "
     f"(select 1 from (select 1 as one from {C} where rate > 4) c where c.one = f.one)"),
    ('x_exists_cond', 'k int',
     f"select f.k from {F} f where f.x > 3 and exists (select 1 from {C} where lo is not null)",
     f"select f.k from {FK} f where f.x > 3 and f.one in "
     f"(select 1 from {C} where lo is not null)"),
    ('x_distinct_one', 'k int',
     f"select f.k from {F} f join (select distinct 1 as one from {C}) g on 1 = 1",
     f"select f.k from {FK} f join (select distinct 1 as one from {C}) g on f.one = g.one"),
    ('x_large', 'g int, x int, name varchar',
     f"select n.g, n.x, c.name from {N} n cross join {C} c",
     f"select n.g, n.x, c.name from (select g, x, 1 as one from {N}) n join "
     f"(select name, 1 as one from {C}) c on n.one = c.one"),
]

# Joins without equality in the branches of a union whose scans are shared
# (`streaming_share_union_scans`): (name, columns, the query, the same query written on a constant
# key by hand). A comparison with a one-column side of at most one row looks like a dynamic filter
# before the stream rewrite of its inputs, but not after it when another branch of the union reads
# the same table (its shared scan keeps the key of the table): such a join was refused as a
# nested-loop join. Materialized with the shared scans (`_sh`), with the shared scans and the small
# sides copied (`_shb`), and compared with the hand-written view (`_ref`) and the batch query.
SHARED = [
    ('sh_dyn_on', 'k int, x int',
     f"select f.k, f.x from {F} f join (select lo - 1 as v from {C} where name = 'main') c on f.x > c.v "
     f"union all select f.k, f.g from {F} f join (select rate from {C} where name = 'other') o "
     f"on true where o.rate > 4",
     f"select f.k, f.x from {FK} f join (select lo - 1 as v, 1 as one from {C} where name = 'main') c "
     f"on f.one = c.one and f.x > c.v "
     f"union all select f.k, f.g from {FK} f join (select rate, 1 as one from {C} where name = 'other') o "
     f"on f.one = o.one where o.rate > 4"),
    ('sh_dyn_where', 'k int, x int',
     f"select f.k, f.x from {F} f join (select lo - 1 as v from {C} where name = 'main') c on true "
     f"where f.x > c.v "
     f"union all select f.k, f.g from {F} f join (select rate from {C} where name = 'other') o "
     f"on true where o.rate > 4",
     f"select f.k, f.x from {FK} f join (select lo - 1 as v, 1 as one from {C} where name = 'main') c "
     f"on f.one = c.one where f.x > c.v "
     f"union all select f.k, f.g from {FK} f join (select rate, 1 as one from {C} where name = 'other') o "
     f"on f.one = o.one where o.rate > 4"),
    ('sh_union_left', 'k int, x int',
     f"select u.k, u.x from (select k, x from {F} where g = 1 union all select k, x from {F} where g = 2) u "
     f"join (select lo - 1 as v from {C} where name = 'main') c on u.x > c.v "
     f"union all select n.g, n.x from {N} n join (select rate from {C} where name = 'other') o on true",
     f"select u.k, u.x from (select k, x, 1 as one from {F} where g = 1 union all "
     f"select k, x, 1 as one from {F} where g = 2) u "
     f"join (select lo - 1 as v, 1 as one from {C} where name = 'main') c on u.one = c.one and u.x > c.v "
     f"union all select n.g, n.x from (select g, x, 1 as one from {N}) n "
     f"join (select rate, 1 as one from {C} where name = 'other') o on n.one = o.one"),
]

out = []


def stmt(sql):
    out.append(f"statement ok\n{sql};\n")


def query(types, sql, rows):
    out.append(f"query {types}\n{sql};\n----\n" + "\n".join(rows) + "\n")


def columns(cols):
    return ', '.join(col.split()[0] for col in cols.split(', '))


def same_rows(a, b, cols):
    """Both relations hold the same rows, each the same number of times."""
    grouped = lambda t: f"select {cols}, count(*) as sbsj_rows from {t} group by {cols}"
    query('III',
          f"select\n  (select count(*) from ({grouped(a)} except {grouped(b)}) x),\n"
          f"  (select count(*) from ({grouped(b)} except {grouped(a)}) y),\n"
          f"  (select count(*) from {a}) - (select count(*) from {b})",
          ["0 0 0"])


def batch_sql(sql):
    return sql.replace('{sfx}', 'off')


def compare_all(title):
    out.append(f"# {title}: with and without the rule, every materialized view holds the rows of "
               f"the batch query.\n")
    for name, cols, sql in CASES:
        c = columns(cols)
        same_rows(f"sbsj_{name}_on", f"sbsj_{name}_off", c)
        same_rows(f"sbsj_{name}_on", f"({batch_sql(sql)}) q", c)
    for name, cols, sql, _ in CROSS:
        c = columns(cols)
        same_rows(f"sbsj_{name}_on", f"sbsj_{name}_ref", c)
        same_rows(f"sbsj_{name}_off", f"sbsj_{name}_ref", c)
        same_rows(f"sbsj_{name}_on", f"({sql}) q", c)
    for name, cols, sql, _ in SHARED:
        c = columns(cols)
        same_rows(f"sbsj_{name}_sh", f"sbsj_{name}_ref", c)
        same_rows(f"sbsj_{name}_shb", f"sbsj_{name}_ref", c)
        same_rows(f"sbsj_{name}_sh", f"({sql}) q", c)


out.append("""# Differential test of `streaming_broadcast_small_join_side`: every query is materialized twice,
# with and without the variable, and both materialized views must hold the rows of the batch query,
# with the same multiplicities, after the backfill and after each round of changes.
#
# Generated by `python3 e2e_test/streaming/broadcast_small_join_side.gen.py <this file>`: edit the
# list of queries there and regenerate rather than editing by hand.
""")
stmt("SET RW_IMPLICIT_FLUSH TO true")
stmt(f"create table {F} (k int primary key, g int, x int)")
stmt(f"create table {N} (g int, x int)")
stmt(f"create table {C} (name varchar primary key, rate int, lo int)")
stmt(f"create table {G} (id int primary key, is_open boolean)")
out.append("# Rows present before the materialized views are created: they go through the backfill.\n")
stmt(f"insert into {F} values " + ", ".join(
    f"({k}, {k % 3}, {(k * 7) % 11 if k % 5 else 'null'})" for k in range(1, 41)))
stmt(f"insert into {N} values (1, 1), (1, 1), (2, 5), (null, 3), (2, null), (3, 8)")
stmt(f"insert into {C} values ('main', 5, 2), ('other', 9, 0), ('third', 1, 7)")
stmt(f"insert into {G} values (1, false), (2, false)")

for sfx, variables in (('off', VARS_OFF), ('on', VARS_ON)):
    for variable in variables:
        stmt(f"set {variable}")
    for name, _, sql in CASES:
        stmt(f"create materialized view sbsj_{name}_{sfx} as {sql.replace('{sfx}', sfx)}")
    for name, _, sql, _ in CROSS:
        stmt(f"create materialized view sbsj_{name}_{sfx} as {sql}")
for variable in VARS_OFF:
    stmt(f"set {variable}")
for name, _, _, reference in CROSS:
    stmt(f"create materialized view sbsj_{name}_ref as {reference}")
for name, _, _, reference in SHARED:
    stmt(f"create materialized view sbsj_{name}_ref as {reference}")
stmt("set streaming_share_union_scans = true")
for name, _, sql, _ in SHARED:
    stmt(f"create materialized view sbsj_{name}_sh as {sql}")
stmt("set streaming_broadcast_small_join_side = true")
for name, _, sql, _ in SHARED:
    stmt(f"create materialized view sbsj_{name}_shb as {sql}")
stmt("set streaming_broadcast_small_join_side = false")
stmt("set streaming_share_union_scans = false")
stmt("set streaming_allow_cross_join = false")

compare_all("After the backfill")

out.append("# Spot checks of the rows themselves.\n")
query('I', "select count(*) from sbsj_left_pk_on where rate = 5", ["40"])
query('I', "select count(*) from sbsj_semi_on", ["40"])
query('I', "select count(*) from sbsj_anti_on", ["0"])
query('I', "select count(*) from sbsj_gate_on", ["0"])

out.append("# First round: the large side changes (new rows, rows written again, deletes).\n")
stmt(f"insert into {F} values (41, 1, 3), (42, 2, null), (1, 2, 9)")
stmt(f"update {F} set x = x + 1 where k % 4 = 0")
stmt(f"delete from {F} where k in (5, 6, 7)")
stmt(f"insert into {N} values (1, 1), (4, 4)")
stmt(f"delete from {N} where g = 2")
compare_all("After the changes of the large side")

out.append("# Second round: the one row of the small side changes (an update, then an insert that overwrites\n"
           "# it), the gate opens.\n")
stmt(f"update {C} set rate = 6, lo = 4 where name = 'main'")
stmt(f"insert into {C} values ('main', 7, 3)")
stmt(f"update {C} set rate = 10 where name = 'other'")
stmt(f"update {G} set is_open = true where id = 2")
compare_all("After the update of the small side")

out.append("# Third round: the small side goes from one row to none.\n")
stmt(f"delete from {C} where name = 'main'")
stmt(f"update {G} set is_open = false")
compare_all("After the small side is emptied")
query('I', "select count(*) from sbsj_anti_on", ["39"])

out.append("# Fourth round: changes of the large side while the small side is empty.\n")
stmt(f"insert into {F} values (43, 0, 0), (44, 1, 1)")
stmt(f"delete from {F} where k in (8, 9)")
compare_all("After the changes of the large side")

out.append("# Fifth round: the small side comes back, under another key and then under its key.\n")
stmt(f"delete from {C} where name = 'third'")
stmt(f"insert into {C} values ('main', 1, 7)")
stmt(f"update {G} set is_open = true where id = 1")
compare_all("After the small side comes back")
stmt(f"delete from {C} where name = 'main'")
stmt(f"insert into {C} values ('fourth', 1, 7), ('main', 2, 1)")
compare_all("After the key of the small side changes")

out.append("# Sixth round: everything emptied and filled again.\n")
stmt(f"delete from {F}")
stmt(f"delete from {N}")
compare_all("After the large side is emptied")
stmt(f"delete from {C}")
stmt(f"delete from {G}")
stmt(f"insert into {F} values (1, 0, 1), (2, 1, 2), (3, 2, null)")
stmt(f"insert into {N} values (1, 1), (1, 1)")
compare_all("After the large side is filled again")
stmt(f"insert into {C} values ('main', 3, 1), ('other', 4, 2)")
stmt(f"insert into {G} values (1, true)")
compare_all("After the small side is filled again")

out.append("# Seventh round: the table of the uncorrelated subqueries goes from no row to one, to many\n"
           "# (many inserts while it has rows), and back to none, the other side changing meanwhile.\n")
stmt(f"delete from {C}")
stmt(f"update {F} set x = coalesce(x, 0) + 2")
compare_all("After the table is emptied")
stmt(f"insert into {C} values ('main', 6, 1)")
stmt(f"insert into {F} values (50, 1, 1), (51, 2, 9)")
compare_all("After one row")
for i in range(20):
    stmt(f"insert into {C} values ('n{i}', {i}, {i % 3})")
stmt(f"delete from {F} where k = 2")
compare_all("After many rows")
stmt(f"update {C} set rate = 0")
compare_all("After no row passes the filter of the subquery")
stmt(f"delete from {C} where name <> 'main'")
stmt(f"delete from {C}")
stmt(f"update {F} set x = 5 where k = 50")
compare_all("After the table is emptied again")

out.append("# Cleanup.\n")
for sfx in ('sh', 'shb', 'ref'):
    for name, _, _, _ in SHARED:
        stmt(f"drop materialized view sbsj_{name}_{sfx}")
for sfx in ('on', 'off', 'ref'):
    for name, _, _, _ in CROSS:
        stmt(f"drop materialized view sbsj_{name}_{sfx}")
for sfx in ('on', 'off'):
    for name, _, _ in reversed(CASES):
        stmt(f"drop materialized view sbsj_{name}_{sfx}")
for table in (G, C, N, F):
    stmt(f"drop table {table}")

open(sys.argv[1], 'w').write("\n".join(out))
print(len(CASES), 'cases,', sum(1 for o in out if o.startswith(('statement', 'query'))), 'records')
