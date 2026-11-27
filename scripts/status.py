"""Refresh the measured paragraph in the handoff after every judge has finished."""
import json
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
    text = (f"The corpus passed {total['passed']:,} of {total['total']:,} records overall and "
            f"{sql['passed']:,} of {sql['total']:,} applicable to SQLite. Both had {total['failed']:,} failures. "
            f"SQLite differential testing found {len(fuzz['discrepancies'])} discrepancies across "
            f"{fuzz['queries']:,} queries and {fuzz['seeds']} seeds. The wire and restart suite passed {wire['passed']} checks.\n\n"
            f"Porcupine checked {raft['operations']:,} operations from {raft['seeds']} seeds. The simulator counted "
            f"{raft['fault_events']:,} fault events and the campaign reported {raft['violations']} violations. "
            f"Elle checked {multi['transactions']:,} multi-key transactions ({multi['micro_operations']:,} reads and writes) "
            f"across {multi['seeds']:,} seeds, with {len(multi['violations'])} violations and {len(multi['inconclusive'])} inconclusive histories. "
            f"{work['tpch']['passed']} of {len(work['tpch']['queries'])} TPC-H queries matched DuckDB. "
            "The live latency and throughput samples are in [BENCHMARKS.md](BENCHMARKS.md).")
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

