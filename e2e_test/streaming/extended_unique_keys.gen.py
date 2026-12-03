"""Generates `e2e_test/streaming/extended_unique_keys.slt`, the differential test of
`streaming_extended_unique_keys` (unique keys through unions whose branches a column tells apart,
through calls of functions declared `unsafe_assume_injective`, functional dependencies of outer
joins on a unique side, and the unique keys proven for a materialized view, recorded in its
catalog and used by the jobs that read it), with `streaming_simplify_on_unique_key` and
`streaming_reduce_group_keys` on in both modes.

Every query is materialized with and without the variable, and both materialized views must hold
the same rows, with the same multiplicities, as the batch query (planned with
`batch_extended_unique_keys`), after the backfill and after each round of changes. The changes move
rows between the branches of the unions and change the side of the joins that is unique.

Usage: python3 e2e_test/streaming/extended_unique_keys.gen.py e2e_test/streaming/extended_unique_keys.slt
"""
import sys

P = 'euk_'
VAR = 'streaming_extended_unique_keys'

FUNCTIONS = [
    f"create function {P}hid_inner(p_prefix varchar, p_key varchar, p_extra varchar[], p_disc bigint) returns varchar language sql as $$ select substr(md5(p_prefix || array_to_string(array[p_key] || p_extra, ',') || ',' || p_disc), 1, 24) $$ with (unsafe_assume_injective = true)",
    f"create function {P}hid(p_prefix varchar, p_key varchar, p_extra varchar[]) returns varchar language sql as $$ select {P}hid_inner(p_prefix, p_key, p_extra, 0::bigint) $$",
]

TABLES = [
    ('a', 'id varchar primary key, amount int, c1 int, c2 int, tag varchar'),
    ('s', 'sid int primary key, a_id varchar, x int'),
]

# Materialized views read by the cases, created in each mode before them: `{sfx}` is `on` or `off`.
BASES = [
    ('s1', 'select a_id, max(x) as x, count(*) as n from {p}s group by a_id'),
    ('b', "select {p}hid('ns', id, array['k1']) as bid, id, amount, tag from {p}a"),
]

UNION = ("select {p}hid('ns', id, array['k1']) as bid, id, amount, x from {p}base_{sfx} where c1 is not null "
         "union all select {p}hid('ns', id, array['k2']) as bid, id, amount, x from {p}base_{sfx} where c2 is not null")

# (name, columns of the result, query)
CASES = [
    # The motivating shape: an aggregation grouped by an injective call over a union.
    ('union_hid', 'bid, amount, x, n, ids',
     "select bid, max(amount) as amount, max(x) as x, count(*) as n, string_agg(id, ',') as ids from ("
     + UNION + ") u group by bid"),
    ('union_kind', 'kind, id, amount, n, s, av, aa',
     "select kind, id, max(amount) as amount, count(amount) as n, sum(amount) as s, avg(amount) as av, array_agg(amount) as aa from ("
     "select 'k1' as kind, id, amount from {p}a where c1 > 0 union all "
     "select 'k2' as kind, id, amount from {p}a where c2 > 0) u group by kind, id"),
    ('union_filter', 'kind, id, cf, sf, ja',
     "select kind, id, count(*) filter (where amount > 1) as cf, sum(amount) filter (where amount > 1) as sf, jsonb_agg(amount) as ja from ("
     "select 'k1' as kind, id, amount from {p}a where c1 > 0 union all "
     "select 'k2' as kind, id, amount from {p}a where c2 > 0) u group by kind, id"),
    # Left join on a side unique on the join column.
    ('left_unique', 'id, x, amount',
     'select a.id, s1.x, sum(a.amount) as amount from {p}a a left join {p}s1_{sfx} s1 on a.id = s1.a_id group by a.id, s1.x'),
    # The proven unique key of a materialized view used downstream.
    ('down_b', 'bid, amount, tag',
     'select bid, max(amount) as amount, max(tag) as tag from {p}b_{sfx} group by bid'),
    # Left as they are.
    ('same_const', 'bid, amount, n',
     "select bid, max(amount) as amount, count(*) as n from ("
     "select {p}hid('ns', id, array['k1']) as bid, amount from {p}a where c1 is not null union all "
     "select {p}hid('ns', id, array['k1']) as bid, amount from {p}a where c2 is not null) u group by bid"),
    ('left_not_unique', 'id, x, amount',
     'select a.id, s.x, sum(a.amount) as amount from {p}a a left join {p}s s on a.id = s.a_id group by a.id, s.x'),
]

ROUNDS = [
    ('First data: rows in one branch, in both, in none, NULLs, right side rows with and without a match', [
        "insert into {p}a values ('a1', 10, 1, null, 't1'), ('a2', 20, null, 2, 't2'), ('a3', 30, 3, 3, null), ('a4', null, null, null, 't4'), ('a5', 50, 5, -5, 't5')",
        "insert into {p}s values (1, 'a1', 100), (2, 'a2', 200), (3, 'a2', 201), (4, 'a9', 900), (5, null, 0), (6, 'a3', null)",
    ]),
    ('Second data: more rows, rows written again with an existing primary key', [
        "insert into {p}a values ('a6', 60, 6, 6, 't6'), ('a1', 11, 1, 1, 't1b')",
        "insert into {p}s values (7, 'a6', 600), (1, 'a1', 101)",
    ]),
    ('Third data: rows moved between the branches, right side changed, deletes', [
        "update {p}a set c1 = null, c2 = 7 where id = 'a1'",
        "update {p}a set c1 = 8, c2 = null where id = 'a2'",
        "update {p}a set c1 = null where id = 'a3'",
        "update {p}a set amount = 41, c1 = 4 where id = 'a4'",
        "update {p}s set a_id = 'a5' where sid = 3",
        "update {p}s set x = 202 where sid = 2",
        "delete from {p}s where sid = 6",
        "delete from {p}a where id = 'a6'",
    ]),
    ('Fourth data: the right side emptied, then half of the left side', [
        'delete from {p}s',
        "delete from {p}a where id in ('a1', 'a3')",
    ]),
    ('Fifth data: filled again', [
        "insert into {p}a values ('a1', 1, 1, 1, 'x'), ('a7', null, null, 7, null)",
        "insert into {p}s values (1, 'a1', 1), (2, 'a7', 7), (3, 'a7', 8)",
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
    out.append(f"# {title}: with and without the variable, every materialized view holds the rows "
               f"of the batch query.\n")
    for name, cols, sql in CASES:
        same_rows(f"{P}{name}_on", f"{P}{name}_off", cols)
        same_rows(f"{P}{name}_on", f"({sql_of(sql, 'off')}) q", cols)


out.append(f"""# Differential test of `{VAR}`: every query is materialized twice, with and without the
# variable, and both materialized views must hold the rows of the batch query, with the same
# multiplicities, after the backfill and after each round of changes.
#
# Generated by `python3 e2e_test/streaming/extended_unique_keys.gen.py <this file>`: edit the list of
# queries there and regenerate rather than editing by hand.
""")
stmt("SET RW_IMPLICIT_FLUSH TO true")
stmt("set streaming_simplify_on_unique_key = true")
stmt("set streaming_reduce_group_keys = true")
# On by default since rc16, these would keep the aggregation that gives a view its key, and merge
# the branches of a union over one input into an expand, before the extended keys are used.
stmt("set streaming_preserve_mv_key = false")
stmt("set streaming_merge_union_scans = false")
for sql in FUNCTIONS:
    stmt(sql)
for name, columns in TABLES:
    stmt(f"create table {P}{name} ({columns})")
title, statements = ROUNDS[0]
out.append(f"# {title}: before the materialized views are created, through the backfill.\n")
for sql in statements:
    stmt(sql.replace('{p}', P))

for sfx in ('off', 'on'):
    stmt(f"set {VAR} = {'true' if sfx == 'on' else 'false'}")
    stmt(f"create materialized view {P}base_{sfx} as select a.id, a.amount, a.c1, a.c2, s1.x "
         f"from {P}a a join (select a_id, max(x) as x from {P}s group by a_id) s1 on a.id = s1.a_id")
    for name, sql in BASES:
        stmt(f"create materialized view {P}{name}_{sfx} as {sql_of(sql, sfx)}")
    for name, _, sql in CASES:
        stmt(f"create materialized view {P}{name}_{sfx} as {sql_of(sql, sfx)}")
stmt(f"set {VAR} = false")
stmt("set batch_extended_unique_keys = true")
stmt("set batch_simplify_on_unique_key = true")
stmt("set batch_reduce_group_keys = true")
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
    stmt(f"drop materialized view {P}base_{sfx}")
for name, _ in reversed(TABLES):
    stmt(f"drop table {P}{name}")
stmt(f"drop function {P}hid")
stmt(f"drop function {P}hid_inner")
for v in (VAR, 'batch_extended_unique_keys', 'batch_simplify_on_unique_key', 'batch_reduce_group_keys',
          'streaming_simplify_on_unique_key', 'streaming_reduce_group_keys',
          'streaming_preserve_mv_key', 'streaming_merge_union_scans'):
    stmt(f"set {v} = default")

open(sys.argv[1], 'w').write("\n".join(out))
print(len(CASES), 'cases,', sum(1 for o in out if o.startswith(('statement', 'query'))), 'records')
