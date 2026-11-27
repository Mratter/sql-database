"""Refresh the measured paragraph in the handoff after every judge has finished."""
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
    text = (f"The corpus passed {total['passed']:,} of {total['total']:,} records overall and "
            f"{sql['passed']:,} of {sql['total']:,} applicable to SQLite. The applicable records include "
            f"{sql['failed']:,} failed and {sql['skipped']:,} skipped. "
            f"SQLite differential testing found {len(fuzz['discrepancies'])} discrepancies across "
            f"{fuzz['queries']:,} queries and {fuzz['seeds']} seeds. The wire and restart suite passed {wire['passed']} checks.\n\n"
            f"Porcupine checked {raft['operations']:,} operations from {raft['seeds']} seeds. The simulator counted "
            f"{raft['fault_events']:,} fault events and the campaign reported {raft['violations']} violations. "
            f"Elle and Porcupine checked {multi['transactions']:,} multi-key transactions ({multi['micro_operations']:,} reads and writes) "
            f"across {multi['seeds']:,} seeds, with {len(multi['violations'])} violations and {len(multi['inconclusive'])} inconclusive histories. "
            f"These runs recorded {multi['fault_events']:,} fault events, {multi['compactions']:,} compactions, "
            f"{multi['snapshot_installs']:,} snapshot installations and {multi['committed_configurations']:,} committed voter configurations.\n\n"
            f"The capped SQL process loaded {storage['initial_text_bytes']//2**20} MiB of text under a {storage['limit_bytes']//2**20} MiB limit and matched SQLite after restart. "
            f"At scale {work['tpch']['scale_factor']}, {matched} of {len(work['tpch']['queries'])} TPC-H queries returned rows and matched DuckDB and SQLite. "
            "The live latency and throughput samples are in [BENCHMARKS.md](BENCHMARKS.md).")
    if reference:
        text += (f" The unmodified upstream SQLite adapter passed {sum(r['exit_code']==0 for r in reference)} "
                 f"of {len(reference)} files replayed for strict query errors.")
    path = ROOT/"PROGRESS.md"
    start = "<!-- measured:start -->"
    end = "<!-- measured:end -->"
    before, marker, rest = path.read_text(encoding="utf-8").partition(start)
    old, close, after = rest.partition(end)
    if not marker or not close:
        raise ValueError("missing measured section in PROGRESS.md")
    path.write_text(before+marker+"\n"+text+"\n"+close+after, encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()

