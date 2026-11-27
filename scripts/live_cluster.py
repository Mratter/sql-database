"""Drive independent database processes through psycopg and kill a leader during order entry."""
import json
import concurrent.futures
import hashlib
import math
import os
import random
import select
from order_mix import mix
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import ExitStack

from wire import ROOT, VENDOR, psycopg
from transactions import checkers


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


def isolation_checks(cluster):
    leader, a = cluster.leader()
    checked = []
    with a, cluster.connect(leader) as b:
        a.execute("create table balances(k integer primary key,v integer)")
        a.execute("insert into balances values(1,10),(2,20)")
        a.execute("begin")
        assert a.execute("select v from balances where k=1").fetchone() == (10,)
        b.execute("begin")
        b.execute("update balances set v=11 where k=1")
        b.execute("update balances set v=19 where k=2")
        assert a.execute("select v from balances where k=2").fetchone() == (20,)
        checked.append("dirty read")
        b.execute("commit")
        assert a.execute("select v from balances where k=2").fetchone() == (20,)
        assert a.execute("select v from balances where k=1").fetchone() == (10,)
        a.execute("commit")
        checked.extend(["read skew","nonrepeatable read"])
        a.execute("begin")
        a.execute("update balances set v=40 where k=1")
        b.execute("update balances set v=50 where k=1")
        a.execute("rollback")
        assert b.execute("select v from balances where k=1").fetchone() == (50,)
        checked.append("dirty write rollback")
        for begin,allow_skew in (("begin",False),("begin isolation level snapshot",True)):
            a.execute("update balances set v=1")
            a.execute(begin)
            b.execute(begin)
            for conn,key in ((a,1),(b,2)):
                assert conn.execute("select sum(v) from balances").fetchone() == (2,)
                conn.execute("update balances set v=0 where k=%s",(key,))
            a.execute("commit")
            try:
                b.execute("commit")
                assert allow_skew
            except psycopg.Error as exc:
                assert exc.sqlstate == "40001" and not allow_skew,exc
            assert a.execute("select sum(v) from balances").fetchone() == (0 if allow_skew else 1,)
            checked.append("snapshot write skew admitted" if allow_skew else "serializable write skew rejected")
        a.execute("begin")
        assert a.execute("select v from balances where v>99").fetchall() == []
        b.execute("insert into balances values(3,100)")
        a.execute("update balances set v=7 where k=1")
        try:
            a.execute("commit")
            raise AssertionError("certified a stale predicate")
        except psycopg.Error as exc:
            assert exc.sqlstate == "40001",exc
        checked.append("predicate phantom rejected")
    return checked


def transaction_history(cluster, nodes):
    leader, conn = cluster.leader()
    with conn:
        conn.execute("begin")
        conn.execute("create table history_kv(k integer primary key,v integer)")
        conn.execute("insert into history_kv values "+",".join(f"({key},0)" for key in range(8)))
        conn.execute("commit")

    def client(client_id):
        rng = random.Random(nodes*100+client_id)
        committed, aborted = [], []
        with cluster.connect(leader) as conn:
            for number in range(24):
                keys = rng.sample(range(8), 2)
                for attempt in range(64):
                    call = time.perf_counter_ns()
                    actions = []
                    try:
                        conn.execute("begin")
                        for key in keys:
                            value, = conn.execute("select v from history_kv where k=%s",(key,)).fetchone()
                            actions.append({"key":key,"read":value})
                        # Some transactions write both keys. Others read one and write the other.
                        for offset,key in enumerate(keys[:number%3]):
                            value = 1 + (((client_id*24+number)*64+attempt)*2+offset)
                            conn.execute("update history_kv set v=%s where k=%s",(value,key))
                            actions.append({"key":key,"write":value})
                        for key in reversed(keys):
                            value, = conn.execute("select v from history_kv where k=%s",(key,)).fetchone()
                            actions.append({"key":key,"read":value})
                        conn.execute("commit")
                        committed.append({"client":client_id,"call":call,"ret":time.perf_counter_ns(),
                                          "transaction":actions})
                        break
                    except psycopg.Error as exc:
                        end = time.perf_counter_ns()
                        if exc.sqlstate != "40001": raise
                        conn.execute("rollback")
                        aborted.append({"client":client_id,"call":call,"ret":end,
                                        "transaction":actions,"sqlstate":exc.sqlstate})
                else:
                    raise RuntimeError("live transaction exhausted serialization retries")
        return committed,aborted

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as workers:
        histories = list(workers.map(client,range(4)))
    return {"seed":nodes, "nodes":nodes,
            "operations":sorted((op for ok,_ in histories for op in ok),key=lambda op:op["call"]),
            "aborted":sorted((op for _,failed in histories for op in failed),key=lambda op:op["call"])}


def predicate_history(cluster, nodes):
    leader, conn = cluster.leader()
    with conn:
        conn.execute("create table range_kv(k integer primary key, v integer)")
    gate = threading.Barrier(2)

    def scan(conn, lo, hi):
        rows = conn.execute("select k,v from range_kv where k between %s and %s order by k",
                            (lo, hi)).fetchall()
        return {"range":[lo, hi], "rows":rows}

    def writer(client):
        operations, aborted = [], []
        with cluster.connect(leader) as conn:
            for step in range(3):
                key = 2*step+client
                for attempt in range(20):
                    op = {"client":client,"call":time.perf_counter_ns(),"transaction":[]}
                    actions = op["transaction"]
                    conn.execute("begin")
                    actions.append(scan(conn, 2*step, 2*step+1))
                    if step == attempt == 0:
                        gate.wait(timeout=15)
                    conn.execute("insert into range_kv values(%s,%s)", (key, 10+key))
                    actions.append({"key":key,"write":10+key})
                    actions.append(scan(conn, 0, key))
                    try:
                        conn.execute("commit")
                    except psycopg.Error as exc:
                        if exc.sqlstate != "40001": raise
                        op.update(ret=time.perf_counter_ns(),sqlstate=exc.sqlstate)
                        aborted.append(op)
                        conn.execute("rollback")
                        continue
                    op["ret"] = time.perf_counter_ns()
                    operations.append(op)
                    break
                else:
                    raise RuntimeError("range writer exhausted retries")
        return operations, aborted

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        histories = list(pool.map(writer,range(2)))
    ops = [op for ok,_ in histories for op in ok]
    aborted = [op for _,failed in histories for op in failed]
    assert aborted, "overlapping empty predicates should force a retry"
    conn = cluster.connect(leader)
    try:
        op = {"client":2, "call":time.perf_counter_ns(), "unknown":True,"transaction":[]}
        conn.execute("begin")
        for key in (6,7):
            conn.execute("insert into range_kv values(%s,%s)", (key, 10+key))
            op["transaction"].append({"key":key, "write":10+key})
        # Submit COMMIT, flush the client socket and kill the leader before
        # consuming its reply. Only subsequent SQL observations constrain it.
        conn.pgconn.send_query(b"COMMIT")
        while conn.pgconn.flush(): time.sleep(.001)
        if nodes == 5:
            ready,_,_ = select.select([conn.pgconn.socket],[],[],10)
            if not ready: raise RuntimeError("no unread commit response before failover")
        cluster.stop(leader)
        op["ret"] = time.perf_counter_ns()
        ops.append(op)
    finally:
        conn.close()
    _,conn = cluster.leader()
    with conn:
        call = time.perf_counter_ns()
        observed = scan(conn,0,7)
        ops.append({"client":3,"call":call,"ret":time.perf_counter_ns(),"transaction":[observed]})
    cluster.start(leader)
    return {"seed":100+nodes,"nodes":nodes,"kill_after":"unread socket response" if nodes==5 else "client flush",
            "operations":sorted(ops,key=lambda o:o["call"]),
            "aborted":aborted}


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
                "recovered_totals":list(map(int,rows)), "mix":mixed,
                "predicate_history":predicate_history(cluster,n) if not log_reads else None,
                "history":transaction_history(cluster,n) if not log_reads else None,
                "isolation_checks":isolation_checks(cluster) if not log_reads else []}
    finally:
        if conn:
            conn.close()
        for i in list(cluster.procs):
            cluster.stop(i)


def snapshot_recovery(root):
    cluster = Cluster(root,3,False)
    width = 280 * 1024
    count = 132
    expected = hashlib.sha256()
    try:
        for i in range(3):
            cluster.start(i)
        leader,conn = cluster.leader()
        lagger = (leader + 1) % 3
        cluster.stop(lagger)
        with conn:
            conn.execute("create table large_image(k integer primary key,v text)")
            for k in range(count):
                payload = str(k) + chr(65+k%26)*width
                expected.update(payload.encode())
                conn.execute("begin isolation level snapshot")
                conn.execute("insert into large_image values(%s,%s)", (k,payload))
                conn.execute("commit")
        cluster.start(lagger)
        journal = root/str(lagger)/"raft.log"
        deadline = time.monotonic()+60
        while journal.stat().st_size <= 32*1024**2:
            if time.monotonic() >= deadline: raise RuntimeError("lagging peer did not install the checkpoint")
            time.sleep(.1)
        cluster.stop(lagger)
        with journal.open("rb") as f:
            header = f.read(32)
            assert hashlib.md5(header[:16]).digest() == header[16:]
            image = f.read(int.from_bytes(header[8:16],"little"))
            assert hashlib.md5(image).digest() == f.read(16)
            snap = json.loads(image)["hard"]["snapshot"]
        size = len(snap["state"].encode())
        assert size > 32*1024**2 and snap["index"] >= 128
        cluster.start(lagger)
        cluster.stop(leader)
        _,conn = cluster.leader()
        observed = hashlib.sha256()
        with conn:
            assert conn.execute("select count(*) from large_image").fetchone() == (count,)
            for start in range(0,count,8):
                for value, in conn.execute("select v from large_image where k between %s and %s order by k",
                                           (start,start+7)):
                    observed.update(value.encode())
        assert observed.digest() == expected.digest()
        return {"snapshot_state_bytes":size,"installed_index":snap["index"],"rows_verified":count,
                "expected_sha256":expected.hexdigest(),"recovered_sha256":observed.hexdigest()}
    finally:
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
        runs[0]["snapshot_recovery"] = snapshot_recovery(Path(directory)/"chunked")
    with checkers() as (check, negative):
        # A lost reply permits either complete outcome. Reading only one of
        # its two inserts must still fail the bounded range model.
        control = {"seed":-2,"operations":[
            {"client":0,"call":1,"ret":2,"unknown":True,
             "transaction":[{"key":0,"write":10},{"key":1,"write":11}]},
            {"client":1,"call":3,"ret":4,"transaction":[{"range":[0,1],"rows":[]}]}]}
        controls = []
        for rows, possible in (([], True), ([[0,10],[1,11]],True), ([[0,10]],False)):
            control["operations"][1]["transaction"][0]["rows"] = rows
            verdict = check(json.dumps(control).encode(), control["seed"])
            if verdict["porcupine"] != possible or (not possible and verdict["valid"] is not False):
                raise RuntimeError(f"range/unknown control {rows}: {verdict}")
            controls.append({"observed":rows,"possible":possible,"verdict":verdict})
        control["operations"][0]["unknown"] = False
        verdict = check(json.dumps(control).encode(), control["seed"])
        if verdict["valid"] is not False or verdict["porcupine"]:
            raise RuntimeError(f"checker accepted a missing range row after commit: {verdict}")
        controls.append({"observed":[[0,10]],"possible":False,"known_commit":True,"verdict":verdict})
        for run in runs:
            run["predicate_history"]["checker_controls"] = controls
            for history in (run["history"],run["predicate_history"]):
                verdict = check(json.dumps(history).encode(), history["seed"])
                history.update(verdict=verdict,negative_control=negative)
    (ROOT/"results/live-cluster.json").write_text(json.dumps(runs,indent=2)+"\n")
    if any(h["verdict"]["valid"] is not True or not h["verdict"]["porcupine"] for r in runs for h in (r["history"],r["predicate_history"])):
        raise RuntimeError("independent checker rejected a live SQL history")
    for r in runs:
        print(f"{r['nodes']} processes: {r['transactions']} committed, {r['transactions_per_second']:.2f} tx/s, p95 {r['p95_ms']:.1f} ms")


if __name__=="__main__":
    main()

