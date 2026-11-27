"""Run DuckDB's TPC-H queries unchanged and a faulted order-entry workload."""
import datetime
import decimal
import hashlib
import json
import math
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


def tpch():
    db = duckdb.connect(config={"threads": 2, "extension_directory": str(VENDOR/"extensions")})
    db.execute("INSTALL tpch FROM core")
    ext=VENDOR/"extensions/v1.4.3/windows_amd64/tpch.duckdb_extension"
    with ext.open("rb") as src:
        if hashlib.file_digest(src,"sha256").hexdigest()!="44b4097c6ca5ef07556ba81c2b2c9c25b997fa69ba272b837ed83590ade17f1f":
            raise RuntimeError("unexpected TPC-H extension digest")
    db.execute("LOAD tpch")
    db.execute("CALL dbgen(sf=0.001)")
    report = {"oracle": "DuckDB " + duckdb.__version__, "scale_factor": 0.001, "tables": {}, "queries": []}
    proc = subprocess.Popen([ROOT/"target/release/sql.exe"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            text=True, encoding="utf-8")

    def run(sql):
        proc.stdin.write(json.dumps(sql)+"\n")
        proc.stdin.flush()
        return json.loads(proc.stdout.readline())

    try:
        for name, in db.execute("show tables").fetchall():
            cols = db.execute(f"describe {name}").fetchall()
            types = {"BIGINT":"INTEGER","INTEGER":"INTEGER","VARCHAR":"TEXT","DATE":"TEXT"}
            decl = ", ".join(f"{c} {types.get(t, 'REAL')}" for c,t,*_ in cols)
            assert run(f"CREATE TABLE {name}({decl})") == {"ok": True}
            rows = db.execute(f"select * from {name}").fetchall()
            report["tables"][name] = len(rows)
            for i in range(0, len(rows), 256):
                values = ",".join("(" + ",".join(map(literal, row)) + ")" for row in rows[i:i+256])
                assert run(f"INSERT INTO {name} VALUES {values}") == {"ok": True}
        for number, sql in db.execute("select * from tpch_queries() order by query_nr").fetchall():
            expected = db.execute(sql).fetchall()
            start = time.perf_counter_ns()
            result = run(sql)
            ms = (time.perf_counter_ns()-start) / 1e6
            actual = result.get("rows")
            passed = actual is not None and len(actual) == len(expected) and all(
                len(a)==len(b) and all(equal(x,y) for x,y in zip(a,b)) for a,b in zip(actual,expected))
            record = {"query":number,"sql_sha256":hashlib.sha256(sql.encode()).hexdigest(),
                      "ms":round(ms,3),"passed":passed,"expected":expected,"actual":result}
            report["queries"].append(record)
            print(f"Q{number} {round(ms,1)} ms {len(expected)} rows " +
                  ("passed" if passed else str(result)[:150]), flush=True)
    finally:
        proc.stdin.close()
        proc.wait(timeout=20)
        db.close()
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


def main():
    report = {"tpch":tpch(), "order_entry":orders()}
    (ROOT/"results/workloads.json").write_text(json.dumps(report, default=str,indent=2)+"\n")
    h = report["tpch"]
    doc = [f"# Workloads\n", f"## TPC-H\n",
           f"{h['passed']} of {len(h['queries'])} queries matched {h['oracle']} at scale factor {h['scale_factor']}. "
           "The runner loads the same generated rows into both engines and sends each upstream SQL string unchanged. "
           "Dates use ISO text and decimal columns use binary floating point. The comparison checks row order, "
           "NULLs and every value. Numeric tolerances are in the runner. Each time is one local SQL round trip.\n",
           "| Query | Expected rows | Result | Milliseconds |", "| --- | ---: | --- | ---: |"]
    for q in h["queries"]:
        doc.append(f"| Q{q['query']} | {len(q['expected'])} | {'pass' if q['passed'] else 'mismatch'} | {q['ms']:.3f} |")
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
    doc.append("\n[Live samples](results/live-cluster.json) · [Cluster runner](scripts/live_cluster.py)")
    doc.append("\n[Raw measurements](results/workloads.json) · [Runner](scripts/workloads.py)")
    (ROOT/"BENCHMARKS.md").write_text("\n".join(doc)+"\n",encoding="utf-8")
    return h["passed"] != len(h["queries"])


if __name__ == "__main__":
    sys.exit(main())

