-- q1: uniqueness test over the deep view stack (top-1 per key, unions, outer and anti joins).
select count(*) as failures, count(*) <> 0 as should_warn from (
  select k from v_joined where k is not null
  group by k having count(*) > 1 limit 10) x;
-- q2: uniqueness test on a derived key of a large join.
select count(*) as failures, count(*) <> 0 as should_warn from (
  select dk from v_keyed where dk is not null
  group by dk having count(*) > 1) x;
-- q3: not null test over the same stack.
select count(*) as failures, count(*) <> 0 as should_warn from (
  select k from v_joined where side_k is null) x;
-- q4: uniqueness test of the deduplicated events.
select count(*) as failures, count(*) <> 0 as should_warn from (
  select k from v_latest group by k having count(*) > 1) x;
