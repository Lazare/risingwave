# Unique keys through the branches of an `Expand`

| | |
|---|---|
| Kind | optimizer (keys and functional dependencies) |
| Branch | `work/keys-expand-discriminator` |
| Status | prototype in rc18 |
| Variables | `streaming_expand_branch_keys`, `batch_expand_branch_keys` (false); need `*_extended_unique_keys` |

## Summary

`streaming_merge_union_scans` reads once the input that several branches of a `UNION ALL` read:
an `Expand` makes one copy of each row per branch, numbered by its `flag` column, and a
projection computes the columns of each branch under a `CASE` on the flag. The
[extended unique keys](injective-functions-and-extended-unique-keys.md) tell the branches of a
`UNION ALL` apart (a column that holds a different constant in each branch, a call of an
injective function with a different constant argument), but saw nothing through the `Expand`.

In a streaming plan the rules that remove an aggregation on a unique key run before the branches
are merged, so the aggregation directly above the union was already removed. What was lost is
everything derived from the merged plan: the unique keys recorded in the catalog of a
materialized view built over merged branches (the jobs that read the view no longer knew that it
is unique on the column that tells its branches apart and the key of a branch), and, in a batch
plan, where the branches are merged first (`batch_merge_union_scans`), the removal itself.

With the variable:

1. An `Expand` is unique on a key of its input (on the input columns that every copy holds) with
   its flag: each input row gives exactly one copy per column subset, numbered by the flag.
2. A projection over an `Expand` (through other projections and filters) is analysed as the
   `UNION ALL` it is. The copies of the subset `i` are the rows of the projection computed over
   the input of the `Expand` with `flag` replaced by the constant `i` (and the columns that the
   subset leaves out by `NULL`); a `CASE` whose conditions are then constants is replaced by the
   arm it picks. These branches are only built to derive keys and dependencies with the rules of
   a `UNION ALL`; the plan is unchanged. The projection gets the keys and the functional
   dependencies of that union.

```text
select bid, max(amount) from (
  select f(id, 'k1') as bid, amount from t where c1 is not null     -- f declared injective
  union all
  select f(id, 'k2') as bid, amount from t where c2 is not null
) u group by bid

Agg(group: bid)                                        Project(bid, amount)
└─Project(CASE WHEN flag = 0 THEN f(id, 'k1')     =>   └─Project(CASE ..)
               ELSE f(id, 'k2') END, amount)             └─Filter(CASE ..)
  └─Filter(CASE ..)                                        └─Expand
    └─Expand                                                 └─Scan(t)
      └─Scan(t)
```

The shape is also recognised when the constant of the branch is an ordinary column and the
injective call is made above the union (`f(id, kind)`: after the merge, a call of a `CASE` of the
flag).

## Correctness

The rows of `Project (Project | Filter)* Expand` are exactly the `UNION ALL`, over the subsets, of
the rows computed from the copies of each subset: the copies of a subset all hold the same flag,
a non-`NULL` constant, so replacing the flag by that constant and evaluating the `CASE` on
constant conditions gives the same value for every row of the branch (an arm whose condition is
`FALSE` or `NULL` is never taken, the first arm whose condition is `TRUE` after such arms always
is; a condition whose evaluation fails is left as it is). What is derived is then what
`streaming_extended_unique_keys` derives for a `UNION ALL` of these branches, with the same
argument. Like every key of that family, these hold at every barrier; they only justify rewrites
that are equal at every barrier (see the note on the extended unique keys).

## Interaction with `streaming_preserve_mv_key`

`streaming_preserve_mv_key` keeps the aggregation, top-1 or dedup at the top of a view when the
stream key of its input is not within its group key: without it the primary key of the view would
become the stream key of the input (here the key of the table and the flag, as hidden columns)
instead of the group key. This is unchanged: with the variable on, the top aggregation of the
shape above is kept when `streaming_preserve_mv_key` is on, and the aggregations below it are
removed. A group key that is *proven unique* is deliberately not treated as "already the key":
the proof holds at barriers, while the primary key of the view must be a stream key, whose
changes arrive in order (a row that moves from one branch to the other is deleted and inserted
with the same group key only if both changes pass through the same actor). Keeping the group key
as the primary key without the aggregation needs a stream key derived from facts that hold for
every message (here: the injective call determines the key of the table and the flag for every
row), which is the object of the design note on physical stream keys.

## Tests

- Planner: `expand_branch_keys.yaml` (the union kept, the variable off, on; views over merged
  branches read by another job; batch plans; the constant used by a call above the union; three
  branches; `streaming_preserve_mv_key`; negative cases; grouping sets).
- Differential: `e2e_test/streaming/key_reduction.slt` (cases `x_*`: rows moved between the
  branches, in both, in none).

## Limits

- The discriminating column must be a non-`NULL` constant per branch or a call of one injective
  function with disjoint constant arguments, as for a `UNION ALL`.
- A `CASE` on the flag that was rewritten into another form (a lookup table of constants) is not
  resolved: nothing is derived, which is safe.
