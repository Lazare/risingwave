"""Generates `e2e_test/streaming/reduce_join_stream_key.slt`, the differential test of
`streaming_reduce_join_stream_key` (a side of a join keyed by its join columns when the rest of
its stream key is fixed to a constant), alone in the materialized views `j_*` and with
`streaming_reduce_stream_key` in the other ones (a view keyed by its natural key, read by views
that are keyed by theirs).

Every query is materialized with and without the variables, under four actors per fragment, and
both materialized views must hold the same rows, with the same multiplicities, as the batch query,
after the backfill and after each round of changes. The changes are the ones that a wrong key
would lose or duplicate: updates of the row of the side read by a constant key while the other
side changes (an update is a delete and an insert of the same join key), that row deleted and
written again, rows of the same table with other keys (which the join must not see), updates of
the join column of the other side (a delete and an insert through two actors), rows that enter
and leave the constant part of a table, many rows at once.

Usage: python3 e2e_test/streaming/reduce_join_stream_key.gen.py e2e_test/streaming/reduce_join_stream_key.slt
"""
import sys

P = 'rjk_'
VARS = ['streaming_reduce_join_stream_key', 'streaming_reduce_stream_key']
BATCH_VARS = ['batch_extended_unique_keys', 'batch_simplify_on_unique_key']
COMMON = [('streaming_parallelism', '4'), ('streaming_simplify_on_unique_key', 'true'),
          ('streaming_preserve_mv_key', 'true'), ('streaming_merge_union_scans', 'true'),
          ('streaming_extended_unique_keys', 'true'), ('streaming_expand_branch_keys', 'true')]

FUNCTIONS = [
    ('hid_inner', f"create function {P}hid_inner(p_prefix varchar, p_key varchar, p_extra varchar[], p_disc bigint) returns varchar language sql as $$ select substr(md5(p_prefix || array_to_string(array[p_key] || p_extra, ',') || ',' || p_disc), 1, 24) $$ with (unsafe_assume_injective = true)"),
    ('hid', f"create function {P}hid(p_prefix varchar, p_key varchar, p_extra varchar[]) returns varchar language sql as $$ select {P}hid_inner(p_prefix, p_key, p_extra, 0::bigint) $$"),
]

TABLES = [
    ('t', 'id varchar primary key, d_id int, v int, c1 int, c2 int'),
    ('cfg', 'configuration_id varchar primary key, cval varchar'),
    ('d', 'part varchar, id int, label varchar, primary key (part, id)'),
]

ONE_ROW = ("select t.id, t.d_id, t.v, t.c1, t.c2, c.cval from (select *, 1 as one from {p}t) t "
           "left join (select cval, 1 as one from {p}cfg where configuration_id = 'x') c on t.one = c.one")

# Materialized views read by the cases, created in each mode before them: `{sfx}` is `on` or `off`.
BASES = [
    ('ts', ONE_ROW),
]

BRANCHES = ("select {p}hid('ns', id, array['k1']) as bid, v, cval from {p}ts_{sfx} where c1 is not null "
            "union all select {p}hid('ns', id, array['k2']) as bid, v, cval from {p}ts_{sfx} where c2 is not null")

# (name, columns of the result, query)
CASES = [
    ('j_one_row', 'id, d_id, v, c1, c2, cval', ONE_ROW),
    ('j_one_row_inner', 'id, v, cval',
     "select t.id, t.v, c.cval from (select *, 1 as one from {p}t) t "
     "join (select cval, 1 as one from {p}cfg where configuration_id = 'x') c on t.one = c.one"),
    ('j_part', 'id, v, label',
     "select t.id, t.v, d.label from {p}t t join (select id, label from {p}d where part = 'p') d on t.d_id = d.id"),
    ('j_part_left', 'id, v, label',
     "select t.id, t.v, d.label from {p}t t left join (select id, label from {p}d where part = 'p') d on t.d_id = d.id"),
    ('j_part_agg', 'label, n, s',
     "select d.label, count(*) as n, sum(t.v) as s from {p}t t join (select id, label from {p}d where part = 'p') d on t.d_id = d.id group by d.label"),
    ('j_both', 'id, label, cval',
     "select t.id, d.label, c.cval from (select *, 1 as one from {p}t) t "
     "left join (select id, label from {p}d where part = 'p') d on t.d_id = d.id "
     "left join (select cval, 1 as one from {p}cfg where configuration_id = 'x') c on t.one = c.one"),
    # Views that read the view keyed by its natural key.
    ('top', 'bid, v, cval, n',
     "select bid, max(v) as v, max(cval) as cval, count(*) as n from (" + BRANCHES + ") u group by bid"),
    ('down_join', 'id, v, label, cval',
     "select s.id, s.v, d.label, s.cval from {p}ts_{sfx} s left join (select id, label from {p}d where part = 'p') d on s.d_id = d.id"),
    ('down_agg', 'cval, n, s',
     "select cval, count(*) as n, sum(v) as s from {p}ts_{sfx} group by cval"),
    # Left as they are.
    ('kept_filter', 'id, v, cval',
     "select t.id, t.v, c.cval from (select *, 1 as one from {p}t) t "
     "left join (select cval, 1 as one from {p}cfg where cval = 'cx') c on t.one = c.one"),
    ('kept_range', 'id, v, label',
     "select t.id, t.v, d.label from {p}t t join (select id, label from {p}d where part > 'o') d on t.d_id = d.id"),
]

NULL_KEY_CASES = set()

ROUNDS = [
    ('First data', [
        "insert into {p}t select 't' || i::varchar, i % 20, i, case when i % 3 = 0 then null else i end, case when i % 2 = 0 then null else i end from generate_series(1, 300) as s(i)",
        "insert into {p}cfg values ('x', 'cx'), ('y', 'cy'), ('w', 'cx')",
        "insert into {p}d select 'p', i, 'lp' || i::varchar from generate_series(0, 14) as s(i)",
        "insert into {p}d select 'q', i, 'lq' || i::varchar from generate_series(0, 19) as s(i)",
    ]),
    ('Second data: the row read by its key is updated, then both sides in turn', [
        "update {p}cfg set cval = 'cx2' where configuration_id = 'x'",
        "update {p}t set v = v + 1000 where d_id < 5",
        "update {p}cfg set cval = 'cx3' where configuration_id = 'x'",
        "update {p}cfg set cval = 'cy2' where configuration_id = 'y'",
        "update {p}d set label = label || '!' where part = 'p' and id < 7",
        "update {p}d set label = label || '?' where part = 'q'",
    ]),
    ('Third data: join columns changed, the row deleted and written again', [
        "update {p}t set d_id = (d_id + 7) % 20 where v % 2 = 0",
        "delete from {p}cfg where configuration_id = 'x'",
        "update {p}t set c1 = c2, c2 = c1",
        "insert into {p}cfg values ('x', 'cx4')",
        "delete from {p}d where part = 'p' and id in (1, 2, 3)",
        "insert into {p}d values ('p', 2, 'again'), ('p', 17, 'new')",
        "update {p}t set d_id = 17 where d_id = 3",
    ]),
    ('Fourth data: rows that enter and leave the part, rows written again with the same key', [
        "delete from {p}d where part = 'q' and id = 16",
        "insert into {p}d values ('p', 16, 'moved')",
        "delete from {p}d where part = 'p' and id = 5",
        "insert into {p}d values ('q', 5, 'left')",
        "insert into {p}cfg values ('x', 'cx5'), ('z', 'cz')",
        "delete from {p}t where v % 5 = 0",
        "insert into {p}t select 't' || i::varchar, i % 20, -i, i, i from generate_series(1, 300) as s(i) where i % 5 = 0",
        "delete from {p}cfg where configuration_id = 'y'",
        "insert into {p}cfg values ('x2', 'cy3')",
    ]),
    ('Fifth data: emptied, then filled again', [
        'delete from {p}cfg',
        'delete from {p}d',
        "delete from {p}t where d_id > 3",
        "insert into {p}cfg values ('x', 'last')",
        "insert into {p}d values ('p', 0, 'zero'), ('p', 1, 'one')",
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
    for name, cols in [('ts', 'id, d_id, v, c1, c2, cval')]:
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
# Generated by `python3 e2e_test/streaming/reduce_join_stream_key.gen.py <this file>`: edit the list of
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
