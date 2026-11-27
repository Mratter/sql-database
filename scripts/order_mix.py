"""Five order-entry transaction types over concurrent PostgreSQL connections."""
import collections
import concurrent.futures
import ctypes
import math
import random
import time
from ctypes import wintypes

from wire import psycopg


def machine_sample():
    idle, kernel, user = (ctypes.c_uint64() for _ in range(3))
    if not ctypes.windll.kernel32.GetSystemTimes(ctypes.byref(idle),ctypes.byref(kernel),ctypes.byref(user)):
        raise ctypes.WinError()
    class Memory(ctypes.Structure):
        _fields_ = [("length",wintypes.DWORD),("load",wintypes.DWORD)] + [
            (key, ctypes.c_uint64) for key in ("total","available","swap","swap_available","virtual","virtual_available","extended")]
    m = Memory()
    m.length = ctypes.sizeof(m)
    if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(m)): raise ctypes.WinError()
    return {"idle":idle.value,"total":kernel.value+user.value,"available_ram_bytes":m.available,"memory_load_pct":m.load}


def mix(cluster, n, terminals=4):
    leader, conn = cluster.leader()
    with conn:
        conn.execute("begin")
        for ddl in ("district(d integer primary key, next_id integer, ytd integer)",
                    "customer(c integer primary key, balance integer)",
                    "item(i integer primary key, price integer)",
                    "stock(i integer primary key, qty integer)",
                    "orders(id integer primary key,d integer,c integer,delivered integer)",
                    "line(id integer,i integer,q integer,amount integer)",
                    "history(id integer primary key,c integer,amount integer)",
                    ):
            conn.execute("create table mix_"+ddl)
        conn.execute("insert into mix_district values "+",".join(f"({d},1,0)" for d in range(terminals)))
        conn.execute("insert into mix_customer values "+",".join(f"({i},0)" for i in range(8*terminals)))
        conn.execute("insert into mix_item values "+",".join(f"({i},{100+i})" for i in range(32)))
        conn.execute("insert into mix_stock values "+",".join(f"({i},500)" for i in range(32)))
        conn.execute("commit")

    types = ["new_order"]*45 + ["payment"]*43 + ["delivery"]*4 + ["order_status"]*4 + ["stock_level"]*4
    random.Random(7321).shuffle(types)
    def run_terminal(tasks,d,leader_id):
        records = []
        with cluster.connect(leader_id) as conn:
            for ticket,kind in tasks:
                c = (ticket % 8)*terminals+d
                call = time.perf_counter_ns()
                attempts = 0
                while True:
                    attempts += 1
                    try:
                        conn.execute("begin")
                        writes = []
                        if kind == "new_order":
                            number, = conn.execute("select next_id from mix_district where d=%s",(d,)).fetchone()
                            oid = d*100000+number
                            writes.extend([("update mix_district set next_id=next_id+1 where d=%s",(d,)),
                                           ("insert into mix_orders values(%s,%s,%s,0)",(oid,d,c))])
                            for j in range(5):
                                item = (ticket*7+j)%32
                                qty = 1+(ticket+j)%5
                                price, = conn.execute("select price from mix_item where i=%s",(item,)).fetchone()
                                writes.extend([("update mix_stock set qty=qty-%s where i=%s",(qty,item)),
                                               ("insert into mix_line values(%s,%s,%s,%s)",(oid,item,qty,qty*price))])
                        elif kind == "payment":
                            amount = 100+ticket
                            writes.extend([("update mix_district set ytd=ytd+%s where d=%s",(amount,d)),
                                           ("update mix_customer set balance=balance-%s where c=%s",(amount,c)),
                                           ("insert into mix_history values(%s,%s,%s)",(ticket,c,amount))])
                        elif kind == "delivery":
                            order = conn.execute("select id,c from mix_orders where d=%s and delivered=0 order by id limit 1",(d,)).fetchone()
                            if order:
                                oid,customer = order
                                amount, = conn.execute("select sum(amount) from mix_line where id=%s",(oid,)).fetchone()
                                writes.extend([("update mix_orders set delivered=1 where id=%s",(oid,)),
                                               ("update mix_customer set balance=balance+%s where c=%s",(amount,customer))])
                        elif kind == "order_status":
                            conn.execute("select balance from mix_customer where c=%s",(c,)).fetchone()
                            order = conn.execute("select id,delivered from mix_orders where c=%s order by id desc limit 1",(c,)).fetchone()
                            if order: conn.execute("select i,q,amount from mix_line where id=%s",(order[0],)).fetchall()
                        else:
                            number, = conn.execute("select next_id from mix_district where d=%s",(d,)).fetchone()
                            conn.execute("select count(distinct mix_line.i) from mix_line,mix_stock where mix_line.i=mix_stock.i and mix_stock.qty<480 and id between %s and %s",
                                         (d*100000+max(1,number-20),d*100000+number-1)).fetchone()
                        # Sync separates statement errors from COMMIT. A failed pipeline rolls back.
                        with conn.pipeline():
                            for query,params in writes: conn.execute(query,params)
                        conn.execute("commit")
                        break
                    except psycopg.Error as e:
                        conn.execute("rollback")
                        if e.sqlstate != "40001" or attempts >= 60: raise
                        time.sleep(.003*(1+(ticket+attempts)%7))
                records.append({"ticket":ticket,"type":kind,"terminal":d,"attempts":attempts,
                                "ms":(time.perf_counter_ns()-call)/1e6})
        return records

    before = machine_sample()
    start = time.perf_counter()
    records = []
    election_seconds = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=terminals) as pool:
        for phase in (0,50):
            if phase:
                failover = time.perf_counter()
                cluster.stop(leader)
                old = leader
                leader, probe = cluster.leader()
                probe.close()
                cluster.start(old)
                election_seconds = time.perf_counter() - failover
            jobs = [pool.submit(run_terminal,[(i,types[i]) for i in range(phase,phase+50) if i%terminals==d],d,leader)
                    for d in range(terminals)]
            for job in jobs: records.extend(job.result())
    elapsed = time.perf_counter()-start
    after = machine_sample()
    with cluster.connect(leader) as conn:
        queries = ["select count(*) from mix_orders","select count(*) from mix_line","select sum(qty) from mix_stock",
                   "select sum(q) from mix_line","select sum(next_id) from mix_district","select sum(ytd) from mix_district",
                   "select sum(amount) from mix_history","select sum(balance) from mix_customer",
                   "select coalesce(sum(amount),0) from mix_orders,mix_line where mix_orders.id=mix_line.id and delivered=1"]
        totals = [conn.execute(q).fetchone()[0] for q in queries]
        orders,lines,stock,units,next_id,ytd,paid,balance,delivered = totals
        assert (orders,lines,stock+units,next_id)==(45,225,32*500,45+terminals),totals
        assert ytd == paid == sum(100+i for i,t in enumerate(types) if t=='payment') and balance==delivered-paid,totals
    latency = sorted(r["ms"] for r in records)
    return {"nodes":n,"terminals":terminals,"seed":7321,"counts":dict(collections.Counter(types)),
            "transactions_per_second":len(records)/elapsed,"wall_seconds":elapsed,
            "failover_seconds":election_seconds,"active_transactions_per_second":len(records)/(elapsed-election_seconds),
            "p50_ms":latency[math.ceil(len(latency)*.5)-1],"p95_ms":latency[math.ceil(len(latency)*.95)-1],
            "p99_ms":latency[math.ceil(len(latency)*.99)-1],"retries":sum(r["attempts"]-1 for r in records),
            "machine_before":before,"machine_after":after,
            "machine_cpu_busy_pct":100*(1-(after["idle"]-before["idle"])/(after["total"]-before["total"])),
            "checks":list(zip(queries,totals)), "samples":sorted(records,key=lambda r:r["ticket"])}
