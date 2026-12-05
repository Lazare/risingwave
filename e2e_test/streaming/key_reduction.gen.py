"""Generates `e2e_test/streaming/key_reduction.slt`, the differential test of the unique keys and
functional dependencies derived by `streaming_expand_branch_keys` (the branches of a `UNION ALL`
that `streaming_merge_union_scans` reads once through an `Expand`),
`streaming_full_outer_join_keys` (a full outer join whose sides are unique on the compared
columns) and `streaming_mv_functional_dependencies` (the dependencies of a materialized view,
recorded in its catalog and used by the jobs that read it), with
`streaming_extended_unique_keys`, `streaming_simplify_on_unique_key` and
`streaming_reduce_group_keys` on in both modes.

Every query is materialized with and without the three variables, and both materialized views
must hold the same rows, with the same multiplicities, as the batch query (planned with the batch
counterparts of the variables), after the backfill and after each round of changes. The changes
move rows between the branches of the unions, change the join columns on both sides of the joins
(rows with and without a match, `NULL` join columns), and change the columns that determine
other ones.

Usage: python3 e2e_test/streaming/key_reduction.gen.py e2e_test/streaming/key_reduction.slt
"""
import sys

P = 'kr_'
VARS = ['streaming_expand_branch_keys', 'streaming_full_outer_join_keys',
        'streaming_mv_functional_dependencies']
BATCH_VARS = ['batch_extended_unique_keys', 'batch_simplify_on_unique_key', 'batch_reduce_group_keys',
              'batch_expand_branch_keys', 'batch_full_outer_join_keys',
              'batch_mv_functional_dependencies', 'batch_merge_union_scans']
# In both modes. The aggregation at the top of a view is not kept for its key, and the branches of
# a union over one input are merged into an expand.
COMMON = [('streaming_simplify_on_unique_key', 'true'), ('streaming_reduce_group_keys', 'true'),
          ('streaming_preserve_mv_key', 'false'), ('streaming_merge_union_scans', 'true'),
          ('streaming_extended_unique_keys', 'true')]

FUNCTIONS = [
    ('hid_inner', f"create function {P}hid_inner(p_prefix varchar, p_key varchar, p_extra varchar[], p_disc bigint) returns varchar language sql as $$ select substr(md5(p_prefix || array_to_string(array[p_key] || p_extra, ',') || ',' || p_disc), 1, 24) $$ with (unsafe_assume_injective = true)"),
    ('hid', f"create function {P}hid(p_prefix varchar, p_key varchar, p_extra varchar[]) returns varchar language sql as $$ select {P}hid_inner(p_prefix, p_key, p_extra, 0::bigint) $$"),
]

TABLES = [
    ('a', 'id varchar primary key, amount int, c1 int, c2 int, tag varchar'),
    ('s', 'sid int primary key, a_id varchar, x int'),
    ('l', 'k int not null primary key, v int'),
    ('r', 'k int primary key, v int'),
    ('ln', 'k int, v int'),
    ('rn', 'k int, v int'),
    ('d', 'g int primary key, label varchar'),
]

# Materialized views read by the cases, created in each mode before them: `{sfx}` is `on` or `off`.
BASES = [
    ('base', 'select a.id, a.amount, a.c1, a.c2, s1.x from {p}a a join (select a_id, max(x) as x from {p}s group by a_id) s1 on a.id = s1.a_id'),
    ('td', 'select a.id, a.c1 as g, d.label, a.amount from {p}a a left join {p}d d on a.c1 = d.g'),
    ('th', "select {p}hid('ns', id, array[case when amount > 25 then 'p' else 'n' end]) as hid, id, c1, amount from {p}a"),
    ('tu', "select 'k1' as kind, id, tag, amount from {p}a where c1 > 0 union all select 'k2' as kind, id, tag, amount from {p}a where c2 > 0"),
    ('tj', 'select coalesce(l.k, r.k) as k, l.v as lv, r.v as rv from {p}l l full join {p}r r on l.k = r.k'),
]

UNION = ("select {p}hid('ns', id, array['k1']) as bid, id, amount, x from {p}base_{sfx} where c1 is not null "
         "union all select {p}hid('ns', id, array['k2']) as bid, id, amount, x from {p}base_{sfx} where c2 is not null")
KINDS = ("select 'k1' as kind, id, tag, amount from {p}a where c1 > 0 union all "
         "select 'k2' as kind, id, tag, amount from {p}a where c2 > 0")
LAGG = "(select k, sum(v) as s, count(*) as n from {p}ln where k is not null group by k)"
RAGG = "(select k, sum(v) as s, count(*) as n from {p}rn group by k)"
LAGGN = "(select k, sum(v) as s, count(*) as n from {p}ln group by k)"

# (name, columns of the result, query)
CASES = [
    # Branches read once through an expand.
    ('x_hid', 'bid, amount, x, n, ids',
     "select bid, max(amount) as amount, max(x) as x, count(*) as n, string_agg(id, ',') as ids from ("
     + UNION + ") u group by bid"),
    ('x_kind', 'kind, id, amount, n, s, av, aa',
     "select kind, id, max(amount) as amount, count(amount) as n, sum(amount) as s, avg(amount) as av, array_agg(amount) as aa from ("
     + KINDS + ") u group by kind, id"),
    ('x_call', 'bid, amount, n',
     "select {p}hid('ns', id, array[kind]) as bid, max(amount) as amount, count(*) as n from ("
     + KINDS + ") u group by {p}hid('ns', id, array[kind])"),
    ('x_three', 'kind, id, v, n',
     "select kind, id, max(v) as v, count(*) as n from ("
     "select 1 as kind, id, c1 as v from {p}a where c1 > 0 union all "
     "select 2 as kind, id, c2 as v from {p}a where c2 > 0 union all "
     "select 3 as kind, id, amount as v from {p}a) u group by kind, id"),
    ('x_deps', 'kind, id, tag, n, s',
     "select kind, id, tag, count(*) as n, sum(amount) as s from (" + KINDS + ") u group by kind, id, tag"),
    ('x_nested', 'amount, n',
     "select amount, count(*) as n from (select bid, max(amount) as amount from (" + UNION
     + ") u group by bid) g group by amount"),
    ('x_dedup', 'kind, id, tag, amount',
     "select distinct kind, id, tag, amount from (" + KINDS + ") u"),
    # An expand made by grouping sets: every set holds the key, then one of them does not.
    ('x_gsets', 'id, tag, amount, n',
     'select id, tag, sum(amount) as amount, count(*) as n from {p}a group by grouping sets ((id), (id, tag))'),
    ('x_gsets_kept', 'id, tag, amount, n',
     'select id, tag, sum(amount) as amount, count(*) as n from {p}a group by grouping sets ((tag), (id, tag))'),
    # Left as they are.
    ('x_same', 'bid, amount, n',
     "select bid, max(amount) as amount, count(*) as n from ("
     "select {p}hid('ns', id, array['k1']) as bid, amount from {p}a where c1 is not null union all "
     "select {p}hid('ns', id, array['k1']) as bid, amount from {p}a where c2 is not null) u group by bid"),
    ('x_notkey', 'kind, id, amount, n',
     "select kind, id, max(amount) as amount, count(*) as n from ("
     "select 'k1' as kind, id, amount from {p}a where c1 > 0 union all "
     "select 'k2' as kind, tag as id, amount from {p}a where c2 > 0) u group by kind, id"),
    ('x_nokind', 'id, amount, n',
     "select id, max(amount) as amount, count(*) as n from (" + KINDS + ") u group by id"),
    # Full outer joins.
    ('f_coalesce', 'k, lv, rv, n',
     'select coalesce(l.k, r.k) as k, max(l.v) as lv, max(r.v) as rv, count(*) as n '
     'from {p}l l full join {p}r r on l.k = r.k group by coalesce(l.k, r.k)'),
    ('f_pair', 'lk, rk, lv, rv, n',
     'select l.k as lk, r.k as rk, sum(l.v) as lv, sum(r.v) as rv, count(*) as n '
     'from {p}l l full join {p}r r on l.k = r.k group by l.k, r.k'),
    ('f_aggs', 'k, ls, rs, n',
     'select coalesce(a.k, b.k) as k, sum(a.s) as ls, sum(b.s) as rs, count(*) as n from '
     + LAGG + ' a full join ' + RAGG + ' b on a.k = b.k group by coalesce(a.k, b.k)'),
    ('f_nullsafe', 'k, ls, rs, n',
     'select coalesce(a.k, b.k) as k, sum(a.s) as ls, sum(b.s) as rs, count(*) as n from '
     + LAGGN + ' a full join ' + RAGG + ' b on a.k is not distinct from b.k group by coalesce(a.k, b.k)'),
    ('f_second', 'k, lv, s, n',
     'select coalesce(j.k, b.k) as k, max(j.lv) as lv, max(b.s) as s, count(*) as n from '
     '(select coalesce(l.k, r.k) as k, l.v as lv, r.v as rv from {p}l l full join {p}r r on l.k = r.k) j '
     'full join ' + LAGG + ' b on j.k = b.k group by coalesce(j.k, b.k)'),
    ('f_distinct', 'k, lv, rv',
     'select distinct coalesce(l.k, r.k) as k, l.v as lv, r.v as rv from {p}l l full join {p}r r on l.k = r.k'),
    ('f_pair_residual', 'lk, rk, lv, rv, n',
     'select l.k as lk, r.k as rk, sum(l.v) as lv, sum(r.v) as rv, count(*) as n '
     'from {p}l l full join {p}r r on l.k = r.k and l.v > r.v group by l.k, r.k'),
    # Left as they are.
    ('f_nullable', 'k, ls, rs, n',
     'select coalesce(a.k, b.k) as k, sum(a.s) as ls, sum(b.s) as rs, count(*) as n from '
     + LAGGN + ' a full join ' + RAGG + ' b on a.k = b.k group by coalesce(a.k, b.k)'),
    ('f_residual', 'k, lv, rv, n',
     'select coalesce(l.k, r.k) as k, max(l.v) as lv, max(r.v) as rv, count(*) as n '
     'from {p}l l full join {p}r r on l.k = r.k and l.v > r.v group by coalesce(l.k, r.k)'),
    ('f_notunique', 'k, lv, n',
     'select coalesce(l.k, r.v) as k, max(l.v) as lv, count(*) as n '
     'from {p}l l full join {p}r r on l.k = r.v group by coalesce(l.k, r.v)'),
    # The dependencies and keys of a materialized view, used by the jobs that read it.
    ('m_label', 'g, label, n, s',
     'select g, label, count(*) as n, sum(amount) as s from {p}td_{sfx} group by g, label'),
    ('m_hid', 'hid, amount, n',
     'select hid, max(amount) as amount, count(*) as n from {p}th_{sfx} group by hid'),
    ('m_union', 'kind, id, tag, n',
     'select kind, id, tag, count(*) as n from {p}tu_{sfx} group by kind, id, tag'),
    ('m_join', 'k, lv, rv, n',
     'select k, max(lv) as lv, max(rv) as rv, count(*) as n from {p}tj_{sfx} group by k'),
    ('m_nodep', 'label, n',
     'select label, count(*) as n from {p}td_{sfx} group by label'),
]

# A streaming full outer join does not output the rows whose stream key columns are all `NULL`
# (a filter above the join, with or without the variables), which a batch query outputs: a row
# without match whose join column is `NULL`. For these cases, where a join column of both sides may
# be `NULL`, the materialized view is compared with the rows of the batch query whose `k` is set.
NULL_KEY_CASES = {'f_aggs', 'f_nullsafe', 'f_nullable'}

ROUNDS = [
    ('First data: rows in one branch, in both, in none, NULLs, join rows with and without a match', [
        "insert into {p}a values ('a1', 10, 1, null, 't1'), ('a2', 20, null, 2, 't2'), ('a3', 30, 3, 3, null), ('a4', null, null, null, 't4'), ('a5', 50, 5, -5, 't5')",
        "insert into {p}s values (1, 'a1', 100), (2, 'a2', 200), (3, 'a2', 201), (4, 'a9', 900), (5, null, 0), (6, 'a3', null)",
        "insert into {p}l values (1, 10), (2, 20), (3, null), (5, 50)",
        "insert into {p}r values (2, 200), (3, 300), (4, 400), (5, 5)",
        "insert into {p}ln values (1, 1), (1, 2), (2, 3), (null, 4), (null, 5), (7, null)",
        "insert into {p}rn values (2, 10), (3, 20), (3, 30), (null, 40), (7, 70)",
        "insert into {p}d values (1, 'one'), (3, 'three'), (9, 'nine')",
    ]),
    ('Second data: more rows, rows written again with an existing primary key', [
        "insert into {p}a values ('a6', 60, 6, 6, 't6'), ('a1', 11, 1, 1, 't1b')",
        "insert into {p}s values (7, 'a6', 600), (1, 'a1', 101)",
        "insert into {p}l values (4, 40), (2, 21), (6, 60)",
        "insert into {p}r values (1, 100), (4, 401), (8, 800)",
        "insert into {p}ln values (3, 6), (8, 8)",
        "insert into {p}rn values (1, 50), (null, 41)",
        "insert into {p}d values (5, 'five'), (6, 'six'), (1, 'uno')",
    ]),
    ('Third data: rows moved between the branches, join columns changed on both sides, deletes', [
        "update {p}a set c1 = null, c2 = 7 where id = 'a1'",
        "update {p}a set c1 = 8, c2 = null where id = 'a2'",
        "update {p}a set c1 = null where id = 'a3'",
        "update {p}a set amount = 41, c1 = 4 where id = 'a4'",
        "update {p}a set amount = 5, tag = 't5b' where id = 'a5'",
        "update {p}s set a_id = 'a5' where sid = 3",
        "update {p}s set x = 202 where sid = 2",
        "delete from {p}s where sid = 6",
        "delete from {p}a where id = 'a6'",
        "delete from {p}l where k = 2",
        "insert into {p}l values (7, 70)",
        "delete from {p}r where k = 3",
        "insert into {p}r values (6, 600)",
        "update {p}l set v = 500 where k = 5",
        "update {p}r set v = 1000 where k = 1",
        "update {p}ln set k = 3 where k = 1 and v = 2",
        "update {p}ln set k = null where k = 2",
        "update {p}rn set k = 2 where k is null and v = 40",
        "delete from {p}rn where k = 7",
        "update {p}d set label = 'THREE' where g = 3",
        "delete from {p}d where g = 5",
        "insert into {p}d values (8, 'eight'), (4, 'four')",
    ]),
    ('Fourth data: one side of the joins emptied, then half of the other side', [
        'delete from {p}s',
        "delete from {p}a where id in ('a1', 'a3')",
        'delete from {p}r',
        'delete from {p}l where k < 4',
        'delete from {p}rn',
        'delete from {p}ln where v < 4',
        'delete from {p}d',
    ]),
    ('Fifth data: filled again', [
        "insert into {p}a values ('a1', 1, 1, 1, 'x'), ('a7', null, null, 7, null), ('a8', 80, 8, 8, 't8')",
        "insert into {p}s values (1, 'a1', 1), (2, 'a7', 7), (3, 'a7', 8)",
        "insert into {p}l values (1, 1), (9, 9)",
        "insert into {p}r values (1, 2), (5, 55), (9, null)",
        "insert into {p}ln values (1, 1), (9, 9), (null, 0)",
        "insert into {p}rn values (1, 1), (9, 90), (9, 91), (null, 0)",
        "insert into {p}d values (1, 'one'), (8, 'eight')",
    ]),
]

out = []


def stmt(sql):
    out.append(f"statement ok\n{sql};\n")


def query(types, sql, rows):
    out.append(f"query {types}\n{sql};\n----\n" + "\n".join(rows) + "\n")


def same_rows(a, b, cols):
    """Both relations hold the same rows, each the same number of times."""
    grouped = lambda t: f"select {cols}, count(*) as {P}rows from {t} group by {cols}"
    query('III',
          f"select\n  (select count(*) from ({grouped(a)} except {grouped(b)}) x),\n"
          f"  (select count(*) from ({grouped(b)} except {grouped(a)}) y),\n"
          f"  (select count(*) from {a}) - (select count(*) from {b})",
          ["0 0 0"])


def sql_of(sql, sfx):
    return sql.replace('{sfx}', sfx).replace('{p}', P)


def compare_all(title):
    out.append(f"# {title}: with and without the variables, every materialized view holds the rows "
               f"of the batch query.\n")
    for name, cols, _ in [(n, 'id, g, label, amount', None) for n in ['td']] + \
            [('th', 'hid, id, c1, amount', None), ('tu', 'kind, id, tag, amount', None),
             ('tj', 'k, lv, rv', None)]:
        same_rows(f"{P}{name}_on", f"{P}{name}_off", cols)
    for name, cols, sql in CASES:
        same_rows(f"{P}{name}_on", f"{P}{name}_off", cols)
        if name in NULL_KEY_CASES:
            same_rows(f"(select * from {P}{name}_on where k is not null) m",
                      f"(select * from ({sql_of(sql, 'off')}) q0 where k is not null) q", cols)
        else:
            same_rows(f"{P}{name}_on", f"({sql_of(sql, 'off')}) q", cols)


out.append(f"""# Differential test of {', '.join('`' + v + '`' for v in VARS)}: every query is
# materialized twice, with and without the variables, and both materialized views must hold the
# rows of the batch query, with the same multiplicities, after the backfill and after each round of
# changes.
#
# Generated by `python3 e2e_test/streaming/key_reduction.gen.py <this file>`: edit the list of
# queries there and regenerate rather than editing by hand.
""")
stmt("SET RW_IMPLICIT_FLUSH TO true")
for variable, value in COMMON:
    stmt(f"set {variable} = {value}")
for _, sql in FUNCTIONS:
    stmt(sql)
for name, columns in TABLES:
    stmt(f"create table {P}{name} ({columns})")
title, statements = ROUNDS[0]
out.append(f"# {title}: before the materialized views are created, through the backfill.\n")
for sql in statements:
    stmt(sql.replace('{p}', P))

for sfx in ('off', 'on'):
    for variable in VARS:
        stmt(f"set {variable} = {'true' if sfx == 'on' else 'false'}")
    for name, sql in BASES:
        stmt(f"create materialized view {P}{name}_{sfx} as {sql_of(sql, sfx)}")
    for name, _, sql in CASES:
        stmt(f"create materialized view {P}{name}_{sfx} as {sql_of(sql, sfx)}")
for variable in VARS:
    stmt(f"set {variable} = false")
for variable in BATCH_VARS:
    stmt(f"set {variable} = true")
compare_all("After the backfill")

for title, statements in ROUNDS[1:]:
    out.append(f"# {title}.\n")
    for sql in statements:
        stmt(sql.replace('{p}', P))
    compare_all(f"After: {title}")

out.append("# Cleanup.\n")
for sfx in ('on', 'off'):
    for name, _, _ in reversed(CASES):
        stmt(f"drop materialized view {P}{name}_{sfx}")
    for name, _ in reversed(BASES):
        stmt(f"drop materialized view {P}{name}_{sfx}")
for name, _ in reversed(TABLES):
    stmt(f"drop table {P}{name}")
for name, _ in reversed(FUNCTIONS):
    stmt(f"drop function {P}{name}")
for v in VARS + BATCH_VARS + [variable for variable, _ in COMMON]:
    stmt(f"set {v} = default")

open(sys.argv[1], 'w').write("\n".join(out))
print(len(CASES), 'cases,', sum(1 for o in out if o.startswith(('statement', 'query'))), 'records')
