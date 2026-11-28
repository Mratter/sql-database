"""Run DuckDB's TPC-H queries unchanged and a faulted order-entry workload."""
import datetime
import decimal
import hashlib
import json
import math
import os
import tempfile
import re
import sqlite3
from pathlib import Path
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
VENDOR = ROOT/"vendor"
sys.path.insert(0, str(VENDOR/"duckdb"))
import duckdb


def literal(v):
    if v is None:
        return "NULL"
    if isinstance(v, (str, datetime.date)):
        return "'" + str(v).replace("'", "''") + "'"
    return str(v)


def equal(a, b):
    if isinstance(b, (decimal.Decimal, float)):
        return isinstance(a, (float, int)) and math.isclose(a, float(b), rel_tol=1e-11, abs_tol=1e-9)
    if isinstance(b, datetime.date):
        return a == b.isoformat()
    return a == b


def sqlite_query(query):
    """Translate the upstream date and SQL-standard syntax that SQLite lacks."""
    query = re.sub(r"CAST\(('[-0-9]+') AS date\)", r"date(\1)", query, flags=re.I)
    query = re.sub(r"date ('[-0-9]+')", r"date(\1)", query, flags=re.I)
    query = re.sub(r"extract\(year FROM (\w+)\)", r"CAST(strftime('%Y',\1) AS integer)", query, flags=re.I)
    query = re.sub(r"substring\((\w+) FROM (\d+) FOR (\d+)\)", r"substr(\1,\2,\3)", query, flags=re.I)
    # SQLite accepts output aliases in the SELECT list of a derived table.
    query = re.sub(r"count\(o_orderkey\)(\s+FROM)", r"count(o_orderkey) AS c_count\1", query, flags=re.I)
    return re.sub(r"AS c_orders\s*\(c_custkey,\s*c_count\)", "AS c_orders", query, flags=re.I)

def tpch(scale=0.1, compare_plans=False, profile_only=False):
    db = duckdb.connect(config={"threads": 2, "extension_directory": str(VENDOR/"extensions")})
    ext=VENDOR/"extensions/v1.4.3/windows_amd64/tpch.duckdb_extension"
    if not ext.is_file():
        db.execute("INSTALL tpch FROM core")
    with ext.open("rb") as src:
        if hashlib.file_digest(src,"sha256").hexdigest()!="44b4097c6ca5ef07556ba81c2b2c9c25b997fa69ba272b837ed83590ade17f1f":
            raise RuntimeError("unexpected TPC-H extension digest")
    db.execute("LOAD tpch")
    db.execute("CALL dbgen(sf=?)", [scale])
    sqlite = sqlite3.connect(":memory:")
    report = {"oracle": "DuckDB " + duckdb.__version__, "scale_factor": scale, "sqlite_version": sqlite3.sqlite_version, "indexes": [], "tables": {}, "queries": []}
    profile = tempfile.TemporaryFile(dir=VENDOR)
    proc = subprocess.Popen([ROOT/"target/release/sql.exe"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            text=True, encoding="utf-8", stderr=profile, env={**os.environ, "SQLDB_PROFILE":"1"})

    def run(sql):
        proc.stdin.write(json.dumps(sql)+"\n")
        proc.stdin.flush()
        return json.loads(proc.stdout.readline())

    try:
        assert run("begin") == {"ok": True}
        for name, in db.execute("show tables").fetchall():
            cols = db.execute(f"describe {name}").fetchall()
            types = {"BIGINT":"INTEGER","INTEGER":"INTEGER","VARCHAR":"TEXT","DATE":"TEXT"}
            decl = ", ".join(f"{c} {types.get(t, 'REAL')}" for c,t,*_ in cols)
            assert run(f"CREATE TABLE {name}({decl})") == {"ok": True}
            sqlite.execute(f"CREATE TABLE {name}({decl})")
            cursor = db.execute(f"select * from {name}")
            report["tables"][name] = 0
            while rows := cursor.fetchmany(2048):
                report["tables"][name] += len(rows)
                values = ",".join("(" + ",".join(map(literal, row)) + ")" for row in rows)
                assert run(f"INSERT INTO {name} VALUES {values}") == {"ok": True}
                sqlite.executemany(f"INSERT INTO {name} VALUES ({','.join('?' for _ in cols)})",
                                   [tuple(str(v) if isinstance(v, (decimal.Decimal, datetime.date)) else v for v in row) for row in rows])
            print(f"Loaded {name} ({report['tables'][name]} rows)", flush=True)
        for name, in db.execute("show tables").fetchall():
            for column, *_ in db.execute(f"describe {name}").fetchall():
                if column.endswith("key") or column in ("r_name", "n_name", "c_mktsegment",
                                                        "o_orderstatus", "p_brand", "l_shipmode"):
                    ddl = f"CREATE INDEX ix_{column} ON {name}({column})"
                    assert run(ddl) == {"ok": True}
                    sqlite.execute(ddl)
                    report["indexes"].append(ddl)
        assert run("commit") == {"ok": True}
        sqlite.commit()
        sqlite.execute("analyze")
        for number, sql in db.execute("select * from tpch_queries() order by query_nr").fetchall():
            if profile_only and number not in (3,5,9,19): continue
            start = time.perf_counter_ns()
            expected = db.execute(sql).fetchall()
            duck_ms = (time.perf_counter_ns() - start) / 1e6
            translated = sqlite_query(sql)
            start = time.perf_counter_ns()
            sqlite_rows = sqlite.execute(translated).fetchall()
            sqlite_ms = (time.perf_counter_ns() - start) / 1e6
            start = time.perf_counter_ns()
            offset = profile.seek(0, 2)
            result = run(sql)
            ms = (time.perf_counter_ns()-start) / 1e6
            profile.seek(offset)
            timers = [line.decode().split() for line in profile.readlines()]
            actual = result.get("rows")
            passed = actual is not None and len(actual) == len(expected) and all(
                len(a)==len(b) and all(equal(x,y) for x,y in zip(a,b)) for a,b in zip(actual,expected))
            sqlite_match = len(sqlite_rows) == len(expected) and all(
                len(a)==len(b) and all(equal(x,y) for x,y in zip(a,b)) for a,b in zip(sqlite_rows,expected))
            plan = run("EXPLAIN " + sql)["rows"]
            record = {"join_profile_us":[[phase,int(us)] for phase,us in timers], "plan":[row[0] for row in plan], "sqlite_sql": translated, "sqlite_ms": round(sqlite_ms,3), "duckdb_ms": round(duck_ms,3),
                      "sqlite_matches_duckdb": sqlite_match, "query":number,"sql_sha256":hashlib.sha256(sql.encode()).hexdigest(),
                      "ms":round(ms,3),"passed":passed,"expected":expected,"actual":result}
            if compare_plans:
                controls = {}
                disabled_plans = {}
                for setting in ("enable_hashjoin", "enable_join_reordering", "enable_indexscan"):
                    assert run(f"set {setting}=off") == {"ok": True}
                    start = time.perf_counter_ns()
                    measured = run(sql)
                    elapsed = (time.perf_counter_ns() - start) / 1e6
                    rows = measured.get("rows")
                    correct = rows is not None and len(rows) == len(expected) and all(
                        len(a) == len(b) and all(equal(x,y) for x,y in zip(a,b)) for a,b in zip(rows,expected))
                    if not correct: raise RuntimeError(f"Q{number}: {setting}=off changed results")
                    controls[setting] = round(elapsed, 3)
                    disabled_plans[setting] = [row[0] for row in run("EXPLAIN " + sql)["rows"]]
                    assert run(f"set {setting}=on") == {"ok": True}
                record["disabled_ms"] = controls
                record["disabled_plans"] = disabled_plans
            report["queries"].append(record)
            print(f"Q{number} {round(ms,1)} ms {len(expected)} rows " +
                  ("passed" if passed else str(result)[:150]), flush=True)
    finally:
        proc.stdin.close()
        proc.wait(timeout=20)
        profile.close()
        db.close()
        sqlite.close()
    report["passed"] = sum(q["passed"] for q in report["queries"])
    return report


def percentile(samples,p):
    return sorted(samples)[math.ceil(len(samples)*p)-1]


def orders():
    reports = []
    for n in (3,5):
        start = time.perf_counter()
        sim = json.loads(subprocess.check_output([ROOT/"target/release/sim.exe","42",str(n),"200","orders"], timeout=120))
        elapsed = time.perf_counter()-start
        latencies = [op["ret"]-op["call"] for op in sim["operations"]]
        reports.append({"nodes":n,"seed":42,"transactions":len(latencies),"wall_seconds":elapsed,
                        "transactions_per_wall_second":len(latencies)/elapsed,
                        "latency_ticks_p50":percentile(latencies,0.5),"latency_ticks_p95":percentile(latencies,0.95),
                        "latency_ticks_p99":percentile(latencies,0.99),"faults":sim["faults"]})
    return reports


def archive_baseline():
    revision = "9712933"
    def original(name):
        return json.loads(subprocess.check_output(["git","show",f"{revision}:results/{name}.json"],cwd=ROOT))
    mix = []
    for run in original("live-cluster"):
        row = {k:run["mix"][k] for k in ("nodes","terminals","transactions_per_second","p50_ms",
                                         "p95_ms","p99_ms","machine_cpu_busy_pct")}
        samples = run["journal_samples"]
        row.update(median_sync_ms=percentile([s[2] for s in samples], .5)/1000,
                   multi_entry_syncs=sum(s[0]>1 for s in samples), total_syncs=len(samples))
        mix.append(row)
    queries = [{k:q[k] for k in ("query","ms","sqlite_ms")} for q in original("workloads")["tpch"]["queries"]]
    (ROOT/"results/performance-baseline.json").write_text(json.dumps({"revision":revision,"mix":mix,"queries":queries},indent=2)+"\n")


def performance_tables(h):
    baseline = json.loads((ROOT/"results/performance-baseline.json").read_text())
    older = json.loads((ROOT/"results/throughput-before.json").read_text())
    current = json.loads((ROOT/"results/throughput.json").read_text())
    doc = ["## Group commit under failover\n",
           "Each terminal owns a district. Wall throughput includes the leader election between waves. Active throughput removes only that pause. Client latency includes serialization retries. CPU busy covers the whole host during the timed workload. The two earlier builds have one run per row. Each group-commit row is the median run of the repeats counted in the last column, which also gives the lowest and highest wall throughput among them.\n",
           "| Build | Nodes | Terminals | Wall tx/s | Active tx/s | p50 ms | p95 ms | p99 ms | CPU busy | Median sync ms | Multi-entry / journal syncs | Wall tx/s range (runs) |",
           "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
    for label, runs in (("Previous report",baseline["mix"]),("Before",older),("Group commit",current)):
        for r in runs:
            rate = f"{r['active_transactions_per_second']:.2f}" if "active_transactions_per_second" in r else "—"
            sync = f"{r['median_sync_ms']:.1f}" if "median_sync_ms" in r else "—"
            groups = f"{r['multi_entry_syncs']} / {len(r['journal_samples']) if 'journal_samples' in r else r['total_syncs']}"
            reps = r.get("repeat_wall_tps")
            spread = f"{min(reps):.2f}–{max(reps):.2f} ({len(reps)})" if reps else "—"
            doc.append(f"| {label} | {r['nodes']} | {r['terminals']} | {r['transactions_per_second']:.2f} | {rate} | "
                       f"{r['p50_ms']:.1f} | {r['p95_ms']:.1f} | {r['p99_ms']:.1f} | {r['machine_cpu_busy_pct']:.1f}% | {sync} | {groups} | {spread} |")
    doc.extend(["", "The leader briefly collects concurrent requests into one log suffix. It sends that suffix to followers while flushing its own journal. The event loop finishes the local sync and readback before processing follower acknowledgements. The sync counts include all replicas, election records and setup. The previous report also sampled its single-terminal order workload. "
                "[Previous report](results/performance-baseline.json) · [Before](results/throughput-before.json) · [Group commit](results/throughput.json) · [Runner](scripts/throughput.py)",
                "", "## Analytical profiles", "",
                "The earlier scale-factor run identified the three slowest queries. Q3 is included for its SQLite comparison. The paired profile sums each query's join-block timers by phase. Total time also includes binding, sorting and fetching. Values are milliseconds.",
                "", "| Query | Previous report | Profile before → current | Candidate scan before → current | Build before → current | Probe and consume before → current | Current SQLite |",
                "| --- | ---: | ---: | ---: | ---: | ---: | ---: |"])
    profiles = json.loads((ROOT/"results/analytical-before.json").read_text())
    for before in profiles:
        number = before["query"]
        now = next(q for q in h["queries"] if q["query"]==number)
        old = next(q for q in baseline["queries"] if q["query"]==number)
        phases=[]
        for phase in ("candidates","build","probe_and_consume"):
            a,b = (sum(us for key,us in q["join_profile_us"] if key==phase)/1000 for q in (before,now))
            phases.append(f"{a:.1f} → {b:.1f}")
        doc.append(f"| Q{number} | {old['ms']:.1f} | {before['ms']:.1f} → {now['ms']:.1f} | " +
                   " | ".join(phases) + f" | {now['sqlite_ms']:.1f} |")
    doc.extend(["", "The executor copies only the columns used by each filter, join or output expression. "
                "For disjunctions it can restrict a source when every branch implies an indexed equality on that source. "
                "The original predicate still checks the joined rows. [Before profile](results/analytical-before.json) · [Current profiles and oracle rows](results/workloads.json)", ""])
    return doc


def main():
    report = {"tpch":tpch(), "planner":tpch(0.001, compare_plans=True), "order_entry":orders()}
    (ROOT/"results/workloads.json").write_text(json.dumps(report, default=str,indent=2)+"\n")
    h = report["tpch"]
    doc = ["# Workloads\n", *performance_tables(h), "## TPC-H\n",
           f"{h['passed']} of {len(h['queries'])} queries matched {h['oracle']} at scale factor {h['scale_factor']}. "
           "The runner loads the same generated rows into both engines and sends each upstream SQL string unchanged. "
           "Dates use ISO text and decimal columns use binary floating point. The comparison checks row order, "
           "NULLs and every value. Numeric tolerances are in the runner. Each time includes fetching the result. Engine time includes local JSON transport. SQLite uses equivalent date and substring syntax. The raw report lists the indexes built on the engine and SQLite. DuckDB uses its generated schema.\n",
           "| Query | Expected rows | Result | Engine ms | SQLite ms | DuckDB ms | SQLite agrees |", "| --- | ---: | --- | ---: | ---: | ---: | --- |"]
    for q in h["queries"]:
        doc.append(f"| Q{q['query']} | {len(q['expected'])} | {'pass' if q['passed'] else 'mismatch'} | {q['ms']:.3f} | {q['sqlite_ms']:.3f} | {q['duckdb_ms']:.3f} | {q['sqlite_matches_duckdb']} |")
    doc.extend(["\n## Planner comparisons\n",
                f"Each column times the same upstream query at scale {report['planner']['scale_factor']}. "
                "The smaller data set lets the nested-loop control finish. Each control disables one option. "
                "The runner checks every variant against DuckDB and records its EXPLAIN output. Each cell is one measurement in milliseconds.\n",
                "| Query | All enabled | Hash join off | Join reordering off | Index scan off |",
                "| --- | ---: | ---: | ---: | ---: |"])
    for q in report["planner"]["queries"]:
        doc.append(f"| Q{q['query']} | {q['ms']:.3f} | " +
                   " | ".join(f"{v:.3f}" for v in q["disabled_ms"].values()) + " |")
    doc.extend(["\n## Order entry under faults\n",
                "Each transaction inserts an order, decrements stock and advances the district order number. "
                "Replicas validate all three totals after the network heals. The run uses simulated nodes in one process. "
                "Wall throughput includes startup, fault injection, recovery and final checks. "
                "Latency counts simulator ticks between a client call and its reply.\n",
                "| Nodes | Transactions | Transactions/wall second | p50 ticks | p95 ticks | p99 ticks |",
                "| ---: | ---: | ---: | ---: | ---: | ---: |"])
    for r in report["order_entry"]:
        doc.append("| {nodes} | {transactions} | {transactions_per_wall_second:.1f} | {latency_ticks_p50} | {latency_ticks_p95} | {latency_ticks_p99} |".format(**r))
    live=json.loads((ROOT/"results/live-cluster.json").read_text())
    doc.extend(["\n## Separate Windows processes\n",
                "A psycopg client submits new orders over the PostgreSQL protocol. Each commit writes two order lines, their stock balances and the district counter. "
                "Latency includes reconnecting after a leader dies mid-transaction. After timing, the runner removes quorum, cold-restarts the cluster and verifies the totals.\n",
                "| Nodes | Transactions | Transactions/second | p50 ms | p95 ms | Maximum ms |","| ---: | ---: | ---: | ---: | ---: | ---: |"])
    for r in live:
        doc.append("| {nodes} | {transactions} | {transactions_per_second:.2f} | {p50_ms:.2f} | {p95_ms:.2f} | {max_ms:.2f} |".format(**r))
    doc.extend(["\n## Concurrent order-entry mix\n",
                "Four terminals submit new orders, payments, delivery, order-status and stock-level transactions. "
                "Each new order has five lines. Writes are pipelined inside an explicit serializable transaction. "
                "The leader is killed between two waves. Timing includes election and retries. "
                "The runner checks order and line counts, stock units, district totals and customer balances. "
                "This local mix omits TPC-C terminal delays, remote warehouses and the audited benchmark procedures.\n",
                "| Nodes | Logged-read control tx/s | Quorum-read tx/s | p50 ms | p95 ms | p99 ms | Retries | Host CPU busy | Median journal sync ms | Multi-entry journal writes |",
                "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"])
    for r in live:
        m = r["mix"]
        samples = r["journal_samples"]
        median = percentile([s[2] for s in samples], .5)/1000
        baseline = r["logged_barrier_control"]["mix"]["transactions_per_second"]
        doc.append(f"| {r['nodes']} | {baseline:.2f} | {m['transactions_per_second']:.2f} | {m['p50_ms']:.1f} | {m['p95_ms']:.1f} | {m['p99_ms']:.1f} | {m['retries']} | {m['machine_cpu_busy_pct']:.1f}% | {median:.3f} | {sum(s[0]>1 for s in samples)} |")
    doc.append("\nThe control commits a durable barrier at BEGIN. The default confirms leadership with fresh quorum replies after committing an entry in the current term. Both paths sync writes at COMMIT. "
               "The raw samples include fsync time from all replicas over both workloads. "
               "The election pause is included in wall throughput.")
    doc.append("\n[Live samples](results/live-cluster.json) · [Cluster runner](scripts/live_cluster.py)")
    doc.append("\n[Raw measurements](results/workloads.json) · [Runner](scripts/workloads.py)")
    (ROOT/"BENCHMARKS.md").write_text("\n".join(doc)+"\n",encoding="utf-8")
    return h["passed"] != len(h["queries"]) or any(not q["expected"] or not q["sqlite_matches_duckdb"] for q in h["queries"])


if __name__ == "__main__":
    if sys.argv[1:] == ["--archive-baseline"]:
        archive_baseline()
    elif len(sys.argv) == 3 and sys.argv[1] == "--profile":
        r = tpch(profile_only=True)
        assert all(q["passed"] and q["sqlite_matches_duckdb"] for q in r["queries"])
        Path(sys.argv[2]).write_text(json.dumps([{k:q[k] for k in ("query","ms","plan","join_profile_us")} for q in r["queries"]], indent=2)+"\n")
    else:
        sys.exit(main())

