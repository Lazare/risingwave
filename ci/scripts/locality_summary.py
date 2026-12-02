"""One line of figures for a run of `lru_stall.sh` with the epoch probes of the scratch branch.

Usage: locality_summary.py <label> <output dir of lru_stall.sh>

Figures (times in seconds after the start of the creation of the job):
- created: the job is created (NA if not within the run);
- snap_end: first progress sample of the job that is no longer in its snapshot phase;
- agg_rows: rows received by the aggregation actors; max_ep_rows, max_ep_s: largest epoch of an
  aggregation actor (rows, and time from its previous barrier to this one); max_flush_s: longest
  barrier flush of an aggregation;
- lat_max, lat_p90, lat_p50: latency of the barriers of the job being created, at meta;
- lp_waits, lp_wait_s: epochs in which a locality provider stopped its snapshot to wait for the
  barrier, and the time it waited in all;
- top_lp_max_rows: largest number of snapshot rows emitted in one epoch by a locality provider
  in front of an aggregation;
- mem_max_mb: largest memory of the control group of the node; rss_max_mb.
"""
import re
import sys
from datetime import datetime, timezone

label, out = sys.argv[1], sys.argv[2]
field = re.compile(r'(\w+)=("[^"]*"|\S+)')


def day_seconds(hms):
    h, m, s = (int(x) for x in hms.split(':'))
    return h * 3600 + m * 60 + s


def read(path):
    try:
        return open(path, errors='replace').read().splitlines()
    except OSError:
        return []


timeline = read(f'{out}/timeline.log')
start = None
created = 'NA'
for line in timeline:
    m = re.match(r'(\d\d:\d\d:\d\d) create start', line)
    if m:
        start = day_seconds(m.group(1))
    m = re.search(r'created \S+ rc=(\d+) seconds=([\d.]+)', line)
    if m:
        created = '%.0f' % float(m.group(2)) if m.group(1) == '0' else 'rc' + m.group(1)


def rel(t):
    # Seconds of the day, wrapped around midnight, relative to the start of the creation.
    if start is None:
        return None
    d = t - start
    return d + 86400 if d < -3600 else d


snap_end = 'NA'
sample = None
for line in read(f'{out}/progress.log'):
    m = re.match(r'== (\d\d:\d\d:\d\d)', line)
    if m:
        sample = day_seconds(m.group(1))
        continue
    if sample is not None and 'CREATE MATERIALIZED VIEW' in line and 'Snapshot' not in line \
            and ('LogStore' in line or 'Finishing' in line):
        snap_end = '%.0f' % rel(sample)
        break

events = []
for line in read(f'{out}/probe.log'):
    i = line.find('epoch_probe: probe ')
    if i < 0:
        continue
    try:
        t = datetime.strptime(line.split('Z', 1)[0][:26], '%Y-%m-%dT%H:%M:%S.%f')
    except ValueError:
        continue
    t = t.replace(tzinfo=timezone.utc)
    secs = t.hour * 3600 + t.minute * 60 + t.second + t.microsecond / 1e6
    f = {k: v.strip('"') for k, v in field.findall(line[i + len('epoch_probe: probe '):])}
    events.append((secs, f))

aggs = [f for _, f in events if f.get('point') == 'agg_barrier']
agg_actors = {f['actor_id'] for f in aggs}
agg_rows = sum(int(f['rows']) for f in aggs)
max_rows = max((int(f['rows']) for f in aggs), default=0)
max_ep = max((int(f['epoch_ms']) for f in aggs if int(f['rows']) > 0), default=0) / 1000
max_flush = max((int(f['barrier_flush_ms']) for f in aggs), default=0) / 1000
lat = sorted(int(f['latency_ms']) for t, f in events
             if f.get('point') == 'meta_collected' and start is not None and rel(t) is not None and rel(t) > 0)


def pct(xs, p):
    return xs[min(len(xs) - 1, int(len(xs) * p))] / 1000 if xs else 0


lps = [f for _, f in events if f.get('point') == 'lp_barrier']
waits = [f for f in lps if f.get('waited') == 'true']
wait_s = sum(int(f.get('waited_ms', 0)) for f in waits) / 1000
top_lp_rows = max((int(f['snapshot_rows']) for _, f in events
                   if f.get('point') == 'lp_yield_barrier' and f['actor_id'] in agg_actors), default=0)

mem_max = rss_max = 0
for line in read(f'{out}/lag.log'):
    p = line.split()
    if len(p) >= 5:
        if p[2].isdigit():
            rss_max = max(rss_max, int(p[2]))
        if p[4].isdigit():
            mem_max = max(mem_max, int(p[4]))

print(f'{label} created={created} snap_end={snap_end} agg_rows={agg_rows} max_ep_rows={max_rows} '
      f'max_ep_s={max_ep:.1f} max_flush_s={max_flush:.1f} lat_max={pct(lat, 1):.1f} '
      f'lat_p90={pct(lat, 0.9):.1f} lat_p50={pct(lat, 0.5):.1f} barriers={len(lat)} '
      f'lp_waits={len(waits)} lp_wait_s={wait_s:.0f} top_lp_max_rows={top_lp_rows} '
      f'mem_max_mb={mem_max} rss_max_mb={rss_max}')
