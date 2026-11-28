"""Refresh the README headline table and handoff from the completed judges."""
import json
import hashlib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT/"results"


def read(name):
    return json.loads((RESULTS/f"{name}.json").read_text())


def main():
    slt = read("sqllogictest")
    for field in ("total", "passed", "failed", "skipped"):
        for breakdown in ("families", "dialects"):
            assert sum(row[field] for row in slt[breakdown].values()) == slt["total"][field]
    sql, fuzz, raft, wire, work = (slt["dialects"]["SQLite-applicable"],read("differential"),
                                  read("replication"),read("wire"),read("workloads"))
    total = slt["total"]
    assert sum(raft["faults"].values()) == raft["fault_events"]
    multi = read("transactions")
    storage, replay = read("storage-scale"), read("corpus-oracle")
    assert storage["initial_text_bytes"] > storage["limit_bytes"]
    assert max(storage["load_peak_commit_bytes"],storage["recovery_peak_commit_bytes"]) <= storage["limit_bytes"]
    assert storage["expected"] == storage["recovered"]
    assert sum(r["transactions"] for r in multi["runs"]) == multi["transactions"]
    assert sum(multi["faults"].values()) == multi["fault_events"]
    if "histories_sha256" in multi:
        with (RESULTS/"transactions.jsonl.gz").open("rb") as history:
            assert hashlib.file_digest(history,"sha256").hexdigest() == multi["histories_sha256"]
    reference = replay["upstream_reference_adapter"]
    matched = sum(q["passed"] and q["sqlite_matches_duckdb"] and bool(q["expected"]) for q in work["tpch"]["queries"])
    live = read("live-cluster")
    rates = [r for r in read("throughput") if r["terminals"] == 4]
    baseline = read("performance-baseline")["mix"]
    snapshot = live[0]["snapshot_recovery"]
    assert snapshot["recovered_sha256"] == snapshot["expected_sha256"]
    predicate = [r["predicate_history"] for r in live]
    ops = [op for h in predicate for op in h["operations"]]
    unknown = sum(op.get("unknown",False) for op in ops)
    ranges = sum("range" in m for op in ops for m in op["transaction"])
    assert unknown == len(live) and all(h["verdict"]["porcupine"] and h["verdict"]["valid"] is True for h in predicate)
    assert reference and all(r["exit_code"]==0 for r in reference)
    table = [
        "| Judge or workload | Measured result |",
        "| --- | --- |",
        f"| Pinned sqllogictest | {total['passed']:,}/{total['total']:,} overall. SQLite-applicable {sql['passed']:,}/{sql['total']:,}, {sql['skipped']} skipped. [Families](results/sqllogictest.md) · [SUM replay](results/corpus-discrepancy.md) |",
        f"| SQLite differential | {fuzz['queries']:,} queries, {fuzz['seeds']} seeds, {len(fuzz['discrepancies'])} discrepancies. [Results](results/differential.json) |",
        f"| PostgreSQL clients | {wire['passed']} wire and restart checks with psql, psycopg and node-postgres. [Results](results/wire.json) |",
        f"| Standalone storage | {storage['indexed_text_bytes_at_load']//2**20} MiB of indexed text under a {storage['limit_bytes']//2**20} MiB process limit. Reopened and matched SQLite. [Measurements](results/storage-scale.json) |",
        f"| Raft register histories | {raft['operations']:,} operations, {raft['seeds']:,} seeds, {raft['fault_events']:,} fault events, {raft['violations']} violations. [Porcupine](results/replication.json) |",
        f"| Multi-key transactions | {multi['transactions']:,} transactions, {multi['seeds']:,} seeds, {multi['fault_events']:,} fault events, {len(multi['violations'])} violations and {len(multi['inconclusive'])} inconclusive. [Elle and Porcupine](results/transactions.json) |",
        f"| Live failover | {ranges} bounded range reads and {unknown} unknown COMMIT outcomes checked. A separate follower installed a {snapshot['snapshot_state_bytes']:,}-byte snapshot and recovered the verified payload. [Histories and digest](results/live-cluster.json) |",
        f"| Order-entry mix | Four terminals, leader election included. " +
        " · ".join(f"{r['nodes']} nodes {b['transactions_per_second']:.2f} → {r['transactions_per_second']:.2f} tx/s" +
                   (f" (median of {len(r['repeat_wall_tps'])} runs, {min(r['repeat_wall_tps']):.2f}–{max(r['repeat_wall_tps']):.2f})"
                    if r.get("repeat_wall_tps") else "")
                   for r,b in zip(rates,baseline)) + ". [Load and latency by terminal count](BENCHMARKS.md) |",
        f"| TPC-H | {matched}/{len(work['tpch']['queries'])} queries matched DuckDB and SQLite at scale {work['tpch']['scale_factor']}. [Query profiles and timings](BENCHMARKS.md) |",
    ]
    update("README.md", "\n".join(table))
    update("PROGRESS.md", f"The full check recorded {sql['passed']:,}/{sql['total']:,} SQLite-applicable passes, "
           f"{matched}/{len(work['tpch']['queries'])} analytical matches and {len(multi['violations'])} multi-key violations. "
           "The strict corpus mismatch is documented in [the SQLite replay](results/corpus-discrepancy.md).")
    print("\n".join(table))


def update(filename, text):
    path = ROOT/filename
    start = "<!-- measured:start -->"
    end = "<!-- measured:end -->"
    before, marker, rest = path.read_text(encoding="utf-8").partition(start)
    _, close, after = rest.partition(end)
    if not marker or not close:
        raise ValueError(f"missing measured section in {filename}")
    path.write_text(before+marker+"\n"+text+"\n"+close+after, encoding="utf-8")


if __name__ == "__main__":
    main()
