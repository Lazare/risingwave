#!/usr/bin/env bash
# merge_group.sh <group> <table>: merges <group> into the group holding the closest lower tables.
g=$1 tid=$2
PSQL="psql -h ${SLT_HOST:-localhost} -p ${SLT_PORT:-4577} -U root -d dev -Atc"
mine=$($PSQL "SELECT min(t::bigint) FROM rw_catalog.rw_hummock_compaction_group_configs, jsonb_array_elements_text(member_tables) t WHERE id = $g")
left=$($PSQL "SELECT g.id FROM rw_catalog.rw_hummock_compaction_group_configs g, jsonb_array_elements_text(g.member_tables) t WHERE g.id <> $g GROUP BY g.id HAVING max(t::bigint) < $mine ORDER BY max(t::bigint) DESC LIMIT 1")
echo "merge group $g (min table $mine) into group $left" >&2
./risedev ctl hummock merge-compaction-group --left-group-id "$left" --right-group-id "$g" 2>&1 | grep -a -i -E "error|panic" | tail -3 >&2
echo "group of table $tid now: $($PSQL "SELECT id FROM rw_catalog.rw_hummock_compaction_group_configs WHERE member_tables @> '[$tid]'::jsonb")" >&2
