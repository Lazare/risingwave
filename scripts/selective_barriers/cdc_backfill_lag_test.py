#!/usr/bin/env python3
# Copyright 2026 RisingWave Labs
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""CDC backfills on a compute node that lags, with selective barriers.

A CDC backfill rings at every barrier it handles, so that meta keeps releasing its fragment
while the snapshot is read. When the compute node lags by more than a barrier interval, the
rings reach meta late: meta plans barriers that do not release the fragment, leaves it out
after the next checkpoint, and wakes it up later with a barrier that skips epochs. At such a
barrier the executor must emit nothing and leave its state as it is, otherwise its state table
refuses the barrier ("state table .. cannot jump from epoch ..") and the node panics.

The test creates, on one shared Postgres CDC source:
- busy tables, whose backfill is slowed down by a rate limit and whose upstream tables are
  written all along (updates of rows that the snapshot already read, inserts and deletes of
  rows that it has not reached yet), each with a view,
- idle tables, which sleep.
Meanwhile the compute node is stopped (SIGSTOP) for a few seconds again and again: it then
handles a backlog of barriers, as a node that lags. The cluster must not panic, and every
table must converge to its upstream table.

Requires a Postgres with `wal_level = logical`, reachable with the PG* environment variables
(PGHOST, PGPORT, PGUSER, PGDATABASE), and a cluster with selective barriers enabled whose meta
and compute nodes are separate processes.

Usage (from the repository root, with the cluster started by risedev):
    PGHOST=localhost PGPORT=5433 PGUSER=postgres \\
    scripts/selective_barriers/cdc_backfill_lag_test.py --port 4577
"""

import argparse
import os
import random
import signal
import subprocess
import sys
import threading
import time

SLOT = "sbl_slot"
# The compute node itself, not the script of risedev that runs it (its command line starts with
# the interpreter): tmux sends SIGCONT to the processes of a window whose command is stopped.
COMPUTE_PATTERN = r"^[^ ]*bin/risingwave/compute-node"
LOG_DIR = ".risingwave/log"
# Logged by the backfill executor at a barrier that wakes its fragment up, at debug level
# (RUST_LOG target `risingwave_stream::executor::backfill::cdc::cdc_backfill`).
WAKE_UP_LOG = "woken up by a barrier that skips epochs"
# Logged by the scheduler for every periodic barrier, at debug level (RUST_LOG target
# `risingwave_meta::barrier::checkpoint::selective`).
PLAN_LOG = "selective barrier plan full="


class SqlError(Exception):
    pass


def run(cmd, timeout):
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired as e:
        raise SqlError(f"timeout: {cmd[-1][:80]}") from e
    if res.returncode != 0:
        raise SqlError(res.stderr.strip()[:500])
    return res.stdout.strip()


def pg(sql, timeout=120):
    """Run SQL on the upstream Postgres (connection from the PG* environment variables)."""
    return run(["psql", "-X", "-A", "-t", "-q", "-v", "ON_ERROR_STOP=1", "-c", sql], timeout)


def grep_logs(needle):
    lines = []
    for name in sorted(os.listdir(LOG_DIR)):
        path = os.path.join(LOG_DIR, name)
        with open(path, errors="replace") as f:
            for line in f:
                if needle in line:
                    lines.append(f"{name}: {line.strip()[:400]}")
    return lines


def wake_up_plans(since):
    """Barriers planned since the given time (UTC, ISO format) that wake fragments up without
    being delivered to every fragment, i.e. because fragments rang. None if the scheduler does
    not log its plans."""
    logged, count = False, 0
    for name in sorted(os.listdir(LOG_DIR)):
        with open(os.path.join(LOG_DIR, name), errors="replace") as f:
            for line in f:
                if PLAN_LOG not in line:
                    continue
                logged = True
                if line[:19] >= since and "full=false" in line and " waking=0 " not in line:
                    count += 1
    return count if logged else None


def compute_pids():
    out = subprocess.run(["pgrep", "-f", COMPUTE_PATTERN], capture_output=True, text=True).stdout
    return [int(pid) for pid in out.split()]


class Test:
    def __init__(self, args):
        self.args = args
        self.rnd = random.Random(args.seed)
        self.busy = [f"sbl_busy_{i}" for i in range(args.busy_tables)]
        self.idle = [f"sbl_idle_{i}" for i in range(args.idle_tables)]
        self.stop_writes = threading.Event()
        self.failure = None
        self.stalls = 0
        self.changes = 0

    def psql(self, sql, timeout=120):
        return run(["psql", "-h", self.args.host, "-p", str(self.args.port), "-d", "dev", "-U", "root",
                    "-X", "-A", "-t", "-q", "-v", "ON_ERROR_STOP=1", "-c", sql], timeout)

    def setup(self):
        args = self.args
        for t in self.busy:
            self.psql(f"drop materialized view if exists {t}_agg")
        for t in self.busy + self.idle:
            self.psql(f"drop table if exists {t}")
        self.psql("drop source if exists sbl_src")
        pg(f"""SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots
               WHERE slot_name = '{SLOT}' AND active_pid IS NOT NULL""")
        time.sleep(1)
        pg(f"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '{SLOT}'")
        for t in self.busy:
            pg(f"DROP TABLE IF EXISTS {t}; CREATE TABLE {t} (k int PRIMARY KEY, v int)")
            pg(f"INSERT INTO {t} SELECT i, i FROM generate_series(1, {args.rows}) i")
        for t in self.idle:
            pg(f"DROP TABLE IF EXISTS {t}; CREATE TABLE {t} (k int PRIMARY KEY, v int)")
            pg(f"INSERT INTO {t} SELECT i, i FROM generate_series(1, 20) i")

        self.psql(f"alter system set barrier_interval_ms = {args.barrier_interval_ms}")
        self.psql(f"alter system set checkpoint_frequency = {args.checkpoint_frequency}")
        env = os.environ
        self.psql(f"""create source sbl_src with (
            connector = 'postgres-cdc',
            hostname = '{env.get("PGHOST", "localhost")}',
            port = '{env.get("PGPORT", "5432")}',
            username = '{env.get("PGUSER", env.get("USER", ""))}',
            password = '{env.get("PGPASSWORD", "")}',
            database.name = '{env.get("PGDATABASE", "postgres")}',
            schema.name = 'public',
            slot.name = '{SLOT}')""")
        for t in self.idle:
            self.psql(f"create table {t} (k int primary key, v int) from sbl_src table 'public.{t}'")
        for t in self.busy:
            # The rate limit keeps the backfill running while the node lags.
            self.psql(f"""set backfill_rate_limit = {args.rate_limit};
                create table {t} (k int primary key, v int) from sbl_src table 'public.{t}'""")
            self.psql(f"""create materialized view {t}_agg as
                select k % 7 as g, count(*) as c, sum(v::bigint) as s from {t} group by k % 7""")

    def write_loop(self):
        """Changes the upstream busy tables until told to stop."""
        rnd = random.Random(self.args.seed + 1)
        next_key = 10 * self.args.rows
        inserted = {t: [] for t in self.busy}
        while not self.stop_writes.is_set():
            statements = []
            for t in rnd.sample(self.busy, max(1, len(self.busy) // 2)):
                # Rows at the start of the table, that the snapshot already read.
                for _ in range(2):
                    statements.append(f"UPDATE {t} SET v = {rnd.randint(-1000, 1000)} "
                                      f"WHERE k = {rnd.randint(1, 100)}")
                # Rows beyond the end of the table, that the snapshot has not reached yet.
                statements.append(f"INSERT INTO {t} VALUES ({next_key}, {rnd.randint(-1000, 1000)})")
                inserted[t].append(next_key)
                next_key += 1
                if len(inserted[t]) > 20 and rnd.random() < 0.3:
                    k = inserted[t].pop(rnd.randrange(len(inserted[t])))
                    statements.append(f"DELETE FROM {t} WHERE k = {k}")
            try:
                pg("BEGIN; " + "; ".join(statements) + "; COMMIT")
                self.changes += len(statements)
            except SqlError as e:
                self.failure = f"upstream write failed: {e}"
                return
            time.sleep(self.args.write_pause)

    def stall_loop(self):
        """Stops the compute node again and again, so that it handles barriers late."""
        args = self.args
        deadline = time.time() + args.duration
        while time.time() < deadline and self.failure is None:
            time.sleep(self.rnd.uniform(args.run_min, args.run_max))
            pids = compute_pids()
            if not pids:
                self.failure = "the compute node is gone"
                return
            stall = self.rnd.uniform(args.stall_min, args.stall_max)
            print(f"{time.strftime('%H:%M:%S', time.gmtime())} stop the compute node for {stall:.1f}s", flush=True)
            for pid in pids:
                os.kill(pid, signal.SIGSTOP)
            try:
                time.sleep(stall)
            finally:
                for pid in pids:
                    try:
                        os.kill(pid, signal.SIGCONT)
                    except ProcessLookupError:
                        pass
            self.stalls += 1
            panics = grep_logs("panicked at")
            if panics:
                self.failure = "panic: " + panics[0]
                return

    def digest(self, query_fn, table):
        return query_fn(f"select count(*), coalesce(sum(k::bigint * 7 + v::bigint), 0) from {table}")

    def wait_converged(self, timeout):
        deadline = time.time() + timeout
        while True:
            diffs = {}
            for t in self.busy + self.idle:
                expected = self.digest(pg, t)
                try:
                    actual = self.digest(self.psql, t)
                except SqlError as e:
                    actual = f"error: {e}"
                if expected != actual:
                    diffs[t] = (expected, actual)
            if not diffs or time.time() > deadline:
                return diffs
            if grep_logs("panicked at"):
                return diffs
            time.sleep(3)

    def check_views(self):
        for t in self.busy:
            n = int(self.psql(f"""select count(*) from (
                (select g, c, s from {t}_agg
                 except select k % 7, count(*), sum(v::bigint) from {t} group by k % 7)
                union all
                (select k % 7, count(*), sum(v::bigint) from {t} group by k % 7
                 except select g, c, s from {t}_agg)) d"""))
            if n != 0:
                sys.exit(f"FAILED: view {t}_agg has {n} mismatching rows")

    def report_panics(self):
        panics = grep_logs("panicked at")
        if panics:
            for line in panics[:5] + grep_logs("cannot jump from epoch")[:5]:
                print(line)
            sys.exit(f"FAILED: panic after {self.stalls} stalls and {self.changes} upstream changes")

    def main(self):
        args = self.args
        print(f"seed={args.seed} busy={len(self.busy)} idle={len(self.idle)} rows={args.rows} "
              f"rate_limit={args.rate_limit} barrier_interval_ms={args.barrier_interval_ms} "
              f"checkpoint_frequency={args.checkpoint_frequency}", flush=True)
        self.setup()
        writer = threading.Thread(target=self.write_loop, daemon=True)
        writer.start()
        started = time.time()
        started_utc = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime())
        self.stall_loop()
        # How far the backfills are when the node stops lagging: they must still be running
        # for the test to mean anything.
        try:
            behind = [t for t in self.busy
                      if int(self.psql(f"select count(*) from {t}", timeout=60)) < args.rows]
        except SqlError as e:
            behind = f"unknown ({e})"
        print(f"stalls={self.stalls} in {time.time() - started:.0f}s, upstream changes={self.changes}, "
              f"backfills still running at the end of the stalls: {behind}", flush=True)
        self.stop_writes.set()
        writer.join(timeout=60)
        self.report_panics()
        if self.failure:
            sys.exit(f"FAILED: {self.failure}")

        # Let the backfills finish.
        for t in self.busy:
            try:
                self.psql(f"alter table {t} set backfill_rate_limit = 100000")
            except SqlError as e:
                print(f"could not raise the rate limit of {t}: {e}")
        diffs = self.wait_converged(args.converge_timeout)
        self.report_panics()
        if diffs:
            sys.exit(f"FAILED: tables did not converge (upstream, RisingWave): {diffs}")
        self.check_views()
        self.report_panics()
        # Whether fragments slept and woke up while the node lagged, as far as the debug logs
        # tell: barriers that woke fragments up (scheduler), and how many times a backfill
        # executor handled one. "not logged" when the debug level is off for the target.
        plans = wake_up_plans(started_utc)
        wake_ups = len(grep_logs(WAKE_UP_LOG))
        if plans == 0:
            print("WARNING: no fragment woke up during the stops, the test checked nothing")
        print(f"PASSED stalls={self.stalls} upstream_changes={self.changes} "
              f"wake_up_barriers={'not logged' if plans is None else plans} "
              f"backfill_wake_ups={wake_ups if wake_ups else 'not logged'}")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--host", default="localhost")
    p.add_argument("--port", default=4577, type=int)
    p.add_argument("--seed", default=int(time.time()), type=int)
    p.add_argument("--busy-tables", default=6, type=int)
    p.add_argument("--idle-tables", default=3, type=int)
    p.add_argument("--rows", default=50000, type=int, help="rows of an upstream busy table")
    p.add_argument("--rate-limit", default=150, type=int, help="backfill rate limit, in rows per second")
    p.add_argument("--barrier-interval-ms", default=500, type=int)
    p.add_argument("--checkpoint-frequency", default=20, type=int)
    p.add_argument("--duration", default=300, type=int, help="seconds during which the node lags")
    p.add_argument("--stall-min", default=3.0, type=float, help="seconds of a stop of the compute node")
    p.add_argument("--stall-max", default=7.0, type=float)
    p.add_argument("--run-min", default=4.0, type=float, help="seconds between two stops")
    p.add_argument("--run-max", default=9.0, type=float)
    p.add_argument("--write-pause", default=0.05, type=float, help="seconds between two upstream transactions")
    p.add_argument("--converge-timeout", default=900, type=int)
    Test(p.parse_args()).main()


if __name__ == "__main__":
    main()
