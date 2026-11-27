"""Drive independent database processes through psycopg and kill a leader during order entry."""
import json
import math
import os
from order_mix import mix
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack

from wire import ROOT, VENDOR, psycopg


def free_ports(n):
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(n)]
        for s in sockets:
            s.bind(("127.0.0.1", 0))
        return [s.getsockname()[1] for s in sockets]


class Cluster:
    def __init__(self, root, n, log_reads):
        self.root = root
        self.peers = free_ports(n)
        self.procs = {}
        self.ports = {}
        self.log_reads = log_reads

    def start(self, i):
        peer_list = ",".join(map(str,self.peers))
        env = {**os.environ, "SQLDB_MEASURE_SYNCS":"1"}
        if self.log_reads:
            env["SQLDB_LOG_READ_BARRIERS"] = "1"
        else:
            env.pop("SQLDB_LOG_READ_BARRIERS", None)
        p = subprocess.Popen([ROOT/"target/release/pg.exe","0",self.root/str(i),"--raft",str(i),peer_list],
                             stdout=subprocess.PIPE,text=True,env=env)
        self.procs[i] = p
        self.ports[i] = int(p.stdout.readline())

    def stop(self, i):
        p = self.procs.pop(i)
        p.kill()
        p.wait(timeout=10)
        p.stdout.close()

    def connect(self, i):
        return psycopg.connect(host="127.0.0.1",port=self.ports[i],user="local",dbname="local",
                               sslmode="disable",connect_timeout=2,autocommit=True)

    def leader(self):
        until = time.monotonic()+25
        while time.monotonic()<until:
            for i in self.procs:
                conn = self.connect(i)
                try:
                    conn.execute("select 1").fetchone()
                    return i,conn
                except psycopg.Error as e:
                    conn.close()
                    if e.sqlstate not in ("57P03","08007"):
                        raise
            time.sleep(0.08)
        raise RuntimeError("no leader served a quorum read")


def exercise(root,n,log_reads=False):
    cluster = Cluster(root,n,log_reads)
    conn = None
    try:
        for i in range(n):
            cluster.start(i)
        leader,conn = cluster.leader()
        conn.execute("begin")
        for sql in ("create table district(next_id integer)", "insert into district values(1)",
                    "create table stock(item integer primary key, quantity integer)",
                    "insert into stock values(1,500),(2,500)",
                    "create table orders(id integer primary key,customer integer)",
                    "create table order_line(order_id integer,item integer,qty integer)"):
            conn.execute(sql)
        conn.execute("commit")
        timings = []
        start = time.perf_counter_ns()
        for order in range(1,31):
            call = time.perf_counter_ns()
            if order==16:
                old = leader
                # The leader dies after the first write of an uncommitted transaction.
                conn.execute("begin")
                conn.execute("insert into orders values(16,3)")
                cluster.stop(old)
                conn.close()
                leader,conn = cluster.leader()
                assert conn.execute("select id from orders where id=16").fetchall() == []
                cluster.start(old)
            for attempt in range(5):
                try:
                    if attempt and conn.execute("select id from orders where id=%s",(order,)).fetchone():
                        break
                    conn.execute("begin")
                    assert conn.execute("select next_id from district").fetchone()==(order,)
                    conn.execute("insert into orders values(%s,%s)",(order,order%7))
                    for item,qty in ((1,1),(2,2)):
                        conn.execute("insert into order_line values(%s,%s,%s)",(order,item,qty))
                        conn.execute("update stock set quantity=quantity-%s where item=%s",(qty,item))
                    conn.execute("update district set next_id=next_id+1")
                    conn.execute("commit")
                    break
                except psycopg.Error as e:
                    if e.sqlstate not in ("40001","57P03","08007") or attempt==4:
                        raise
                    conn.close()
                    leader,conn=cluster.leader()
            timings.append((time.perf_counter_ns()-call)/1e6)
        seconds = (time.perf_counter_ns()-start)/1e9
        for i in list(cluster.procs):
            if i!=leader:
                cluster.stop(i)
        try:
            conn.execute("select next_id from district").fetchone()
            raise AssertionError("isolated leader answered a fresh read")
        except psycopg.Error as e:
            assert e.sqlstate in ("57P03","08007"), e
        try:
            conn.execute("insert into orders values(31,0)")
            raise AssertionError("minority acknowledged an insert")
        except psycopg.Error as e:
            assert e.sqlstate in ("57P03","08007"), e
        cluster.stop(leader)
        conn.close()
        for i in range(n):
            cluster.start(i)
        _,conn = cluster.leader()
        rows = conn.execute("select (select count(*) from orders), (select sum(qty) from order_line), "
                            "(select next_id from district), (select sum(quantity) from stock)").fetchone()
        assert rows==(30,90,31,910), rows
        mixed = mix(cluster,n)
        samples = [list(map(int, line.split())) for file in root.glob("*/journal.samples")
                   for line in file.read_text().splitlines()]
        assert samples and all(len(row)==3 for row in samples)
        return {"journal_columns":["log_entries","bytes","sync_microseconds"],"journal_samples":samples,"nodes":n,"transactions":len(timings),"wall_seconds":seconds,"transactions_per_second":len(timings)/seconds,
                "latency_ms":timings,"p50_ms":sorted(timings)[math.ceil(.5*len(timings))-1],
                "p95_ms":sorted(timings)[math.ceil(.95*len(timings))-1],"max_ms":max(timings),
                "faults":["killed leader with uncommitted insert","restarted old leader","removed quorum","cold restarted every node"],
                "isolated_read_rejected":True, "log_read_barriers":log_reads,
                "recovered_totals":list(map(int,rows)), "mix":mixed}
    finally:
        if conn:
            conn.close()
        for i in list(cluster.procs):
            cluster.stop(i)


def main():
    with tempfile.TemporaryDirectory(dir=VENDOR) as directory:
        runs = []
        for n in (3,5):
            base = exercise(Path(directory)/f"logged-{n}",n,True)
            current = exercise(Path(directory)/f"quorum-{n}",n)
            current["logged_barrier_control"] = base
            runs.append(current)
            print(f"{n} nodes: logged vs quorum reads, mixed tx/s {base['mix']['transactions_per_second']:.2f} vs {current['mix']['transactions_per_second']:.2f}", flush=True)
    (ROOT/"results/live-cluster.json").write_text(json.dumps(runs,indent=2)+"\n")
    for r in runs:
        print(f"{r['nodes']} processes: {r['transactions']} committed, {r['transactions_per_second']:.2f} tx/s, p95 {r['p95_ms']:.1f} ms")


if __name__=="__main__":
    main()

