"""Generates `e2e_test/streaming/topn_followups.slt`, the differential test of
`streaming_push_filters_below_group_topn` (the filters on group columns below a top-n per group or
a deduplication) and `streaming_narrow_values_through_filters` (rules `NarrowValueFilterRule`,
`NarrowValuePushRule`, with `streaming_narrow_value_aggregates`: the narrowing functions that a
filter above a top-n, a deduplication or a window applies to a value): every query is materialized
with and without the variables, and both materialized views must hold the same rows, with the same
multiplicities, as the batch query, after the backfill and after each round of changes (inserts,
updates, deletes). The order keys are unique within each group (and across the branches of the
union), so that every query has one result; the deduplications without order are only read through
their keys.

Usage: python3 e2e_test/streaming/topn_followups.gen.py e2e_test/streaming/topn_followups.slt
"""
import sys

VARS = [
    'streaming_push_filters_below_group_topn',
    'streaming_narrow_value_aggregates',
    'streaming_narrow_values_through_filters',
]
P = 'tfs'

TABLES = [
    f"create table {P}_ea (id int primary key, k int, ts bigint, doc jsonb, g int)",
    f"create table {P}_eb (id int primary key, k int, ts bigint, doc jsonb, g int)",
    f"create table {P}_ev (id int primary key, k varchar, ts bigint)",
    f"create table {P}_att (rid int primary key, id int, tid int)",
]
VIEWS = [
    (f"{P}_va", f"select k, last_value(doc order by ts) as doc, max(ts) as ts from {P}_ea group by k"),
    (f"{P}_vb", f"select k, last_value(doc order by ts) as doc, max(ts) as ts from {P}_eb group by k"),
    (f"{P}_vab", f"select * from {P}_va union all select * from {P}_vb"),
    (f"{P}_vu", f"select distinct on (k) * from {P}_vab order by k, ts desc"),
    (f"{P}_vd", f"select distinct on (k) k, ts from {P}_ea"),
    (f"{P}_vv", f"select distinct on (k) k, ts from {P}_ev order by k, ts desc"),
]

# (name, columns of the result, query)
CASES = [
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


def compare_all(title):
    out.append(f"# {title}: with and without the rules, every materialized view holds the rows of "
               f"the batch query.\n")
    for name, cols, sql in CASES:
        same_rows(f"{P}_{name}_on", f"{P}_{name}_off", cols)
        same_rows(f"{P}_{name}_on", f"({sql}) q", cols)


comment("""# Differential test of `streaming_push_filters_below_group_topn` and
# `streaming_narrow_values_through_filters`: every query is materialized twice, with and without the
# variables, and both materialized views must hold the rows of the batch query, with the same
# multiplicities, after the backfill and after each round of changes.
#
# Generated by `python3 e2e_test/streaming/topn_followups.gen.py <this file>`: edit the queries
# there and regenerate rather than editing by hand.
""")
stmt("SET RW_IMPLICIT_FLUSH TO true")
for sql in TABLES:
    stmt(sql)
for name, sql in VIEWS:
    stmt(f"create view {name} as {sql}")

comment("""# The first rows, present before the queries run (the backfill): several rows per key, a NULL
# key, keys only in one of the event tables, a NULL value. The order keys `ts` are unique over both
# event tables.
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
stmt(f"""insert into {P}_att values
  (1, 1, 1), (2, 1, 2), (3, 2, 3), (4, 4, 1), (5, 4, 4), (6, 5, 2), (7, null, 1), (8, 12, 1),
  (9, 9, 1), (10, 13, 2), (11, 1, 1)""")

for sfx in ('off', 'on'):
    for var in VARS:
        stmt(f"set {var} = {'true' if sfx == 'on' else 'false'}")
    for name, _, sql in CASES:
        stmt(f"create materialized view {P}_{name}_{sfx} as {sql}")
for var in VARS:
    stmt(f"set {var} = false")

compare_all("After the backfill")

out.append("# Spot checks of the rows themselves.\n")
query('TI', f"select k, ts from {P}_filter_like_on order by k", ["a 4", "ab 3", "ac 0"])
query('II', f"select k, ts from {P}_narrow_filter_on order by k", ["3 3", "4 9", "12 10", "13 15"])

comment("""# First round of changes: new last rows (a new value of a top-n row), a new key in both
# event tables, attempts added and moved.
""")
stmt(f"""insert into {P}_ea values
  (11, 1, 16, '{{"a": {{"b": "b11"}}, "c": "c11", "n": "10"}}', 2),
  (12, 7, 17, '{{"c": "c12", "n": "11"}}', 1)""")
stmt(f"insert into {P}_eb values (7, 7, 18, '{{\"a\": {{\"b\": \"b7\"}}, \"c\": \"d7\"}}', 1)")
stmt(f"insert into {P}_ev values (7, 'b', 6), (8, 'ab', 7)")
stmt(f"insert into {P}_att values (12, 7, 1), (13, 3, 2), (14, 3, 4)")
stmt(f"update {P}_att set id = 6 where rid = 9")
compare_all("After the inserts and updates")

comment("""# Second round of changes: last rows deleted (the previous row becomes the result again),
# values updated (also to NULL) without a change of the order keys, a key moved, attempts deleted.
""")
stmt(f"delete from {P}_ea where id in (11, 7)")
stmt(f"update {P}_eb set doc = null where id = 3")
stmt(f"update {P}_ea set doc = '{{\"a\": {{\"b\": \"b5u\"}}, \"c\": \"c5u\", \"n\": \"55\"}}' where id = 5")
stmt(f"update {P}_ea set k = 3 where id = 9")
stmt(f"update {P}_ev set k = 'ad' where id = 6")
stmt(f"delete from {P}_ev where id = 8")
stmt(f"delete from {P}_att where rid in (1, 2, 11)")
compare_all("After the updates and deletes")

out.append("# Third round of changes: one event table emptied, then filled again.\n")
stmt(f"delete from {P}_eb")
compare_all("After a table is emptied")
stmt(f"""insert into {P}_eb values
  (8, 1, 20, '{{"a": {{"b": "b8"}}, "c": "c8", "n": "20"}}', 1), (9, 3, 21, '{{"c": "d9"}}', 2)""")
compare_all("After the table is filled again")

out.append("# Cleanup.\n")
for sfx in ('on', 'off'):
    for name, _, _ in reversed(CASES):
        stmt(f"drop materialized view {P}_{name}_{sfx}")
for name, _ in reversed(VIEWS):
    stmt(f"drop view {name}")
for sql in reversed(TABLES):
    stmt(f"drop table {sql.split()[2]}")

open(sys.argv[1], 'w').write("\n".join(out))
print(len(CASES), 'cases,', sum(1 for o in out if o.startswith(('statement', 'query'))), 'records')
