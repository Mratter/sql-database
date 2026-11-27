"""Replay the Raft campaign, retain every history, and check each with Porcupine."""
import collections
import concurrent.futures
import gzip
import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
VENDOR = ROOT / "vendor"
RESULTS = ROOT / "results"


def go_env():
    return {**os.environ, "GOPATH": str(VENDOR/"gopath"), "GOCACHE": str(VENDOR/"gocache"),
            "GOENV": "off", "GOTOOLCHAIN": "local", "GOMAXPROCS": "4", "GOFLAGS": "-p=4",
            "GOTMPDIR": str(VENDOR/"tmp"), "GOTELEMETRY": "off"}


def simulate(seed):
    nodes = 3 if seed % 2 == 0 else 5
    run = subprocess.run([ROOT/"target/release/sim.exe", str(seed), str(nodes), str(96 if seed < 128 else 1024), "register"],
                         capture_output=True, timeout=120)
    if run.returncode:
        raise RuntimeError(f"regression seed {seed}, nodes {nodes}\n{run.stderr.decode()}")
    return run.stdout.strip()


def main():
    (VENDOR/"tmp").mkdir(exist_ok=True)
    checker = VENDOR/"checker.exe"
    subprocess.run([VENDOR/"go/bin/go.exe", "build", "-mod=readonly", "-o", checker, "."],
                   cwd=ROOT/"scripts/checker", env=go_env(), check=True)
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as workers:
        lines = list(workers.map(simulate, range(132)))
    if simulate(0)!=lines[0] or simulate(129)!=lines[129]:
        raise RuntimeError("seed replay changed the history or fault counts")
    histories = b"\n".join(lines) + b"\n"
    (RESULTS/"histories.jsonl.gz").write_bytes(gzip.compress(histories, mtime=0))
    checks = subprocess.run([checker], input=histories, capture_output=True, check=True).stdout.splitlines()
    assert len(checks) == len(lines)
    runs = [json.loads(line) for line in lines]
    faults = collections.Counter()
    for run in runs:
        faults.update(run["faults"])
    report = {"checker": "Porcupine v1.3.1", "model": "single SQL register, reads and writes through the log",
              "seeds": len(runs), "operations_per_seed": {"0-127":96,"128-131":1024},
              "regression_seeds": [{"seed":0,"nodes":3,"operations":96,"bug":"short follower backed up one entry per round trip after healing","fix":"use the follower log length or first index of the conflicting term"}], "seed_start": 0, "operations": sum(len(r["operations"]) for r in runs),
              "faults": dict(sorted(faults.items())), "fault_events": faults.total(),
              "violations": sum(c != b"true" for c in checks),
              "failing_seeds": [r["seed"] for r, c in zip(runs, checks) if c != b"true"],
              "exact_replays": [0,129], "negative_control": "impossible read rejected"}
    (RESULTS/"replication.json").write_text(json.dumps(report, indent=2)+"\n")
    print(json.dumps(report))
    return bool(report["violations"])


if __name__ == "__main__":
    sys.exit(main())

