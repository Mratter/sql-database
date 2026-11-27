"""Check overlapping multi-key SQL transactions with Elle and retain its evidence."""
from contextlib import contextmanager
import collections
import concurrent.futures
import gzip
import hashlib
import json
from pathlib import Path
import subprocess
import sys
from campaign import go_env

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"
VENDOR = ROOT / "vendor"
JAVA = VENDOR / "jdk-21.0.13.1+2/bin/java.exe"
JAR = VENDOR / "target/elle-cli-0.1.11-standalone.jar"
SHORT_SEEDS = 8192
LONG_SEEDS = 8


def simulate(seed):
    nodes = 3 if seed % 2 == 0 else 5
    count = 256 if seed < SHORT_SEEDS else 8192
    proc = subprocess.run([ROOT/"target/release/sim.exe", str(seed), str(nodes), str(count), "transactions"],
                          capture_output=True, timeout=300)
    if proc.returncode:
        raise RuntimeError(f"seed={seed} nodes={nodes} count={count}: {proc.stderr.decode()}")
    return proc.stdout.strip()


def control():
    # A later read sees the old value of one key and the new value of the other.
    return {"seed": -1, "operations": [
        {"client": 0, "call": 1, "ret": 2, "transaction": [
            {"key": 0, "write": 1}, {"key": 1, "write": 2}]},
        {"client": 1, "call": 3, "ret": 4, "transaction": [
            {"key": 0, "read": 1}, {"key": 1, "read": 0}]}]}


@contextmanager
def checkers():
    directory = VENDOR / "tmp"
    directory.mkdir(exist_ok=True)
    checker = [JAVA, "--add-modules=jdk.random", f"-Djava.io.tmpdir={directory}", "-Dclojure.main.report=stderr", "-XX:ActiveProcessorCount=2", "-Xmx1g", "-Djava.awt.headless=true",
               "-cp", JAR, "clojure.main", ROOT / "scripts/checker/transactions.clj"]
    executable = VENDOR/"checker.exe"
    subprocess.run([VENDOR/"go/bin/go.exe","build","-mod=readonly","-o",executable,"."],
                   cwd=ROOT/"scripts/checker", env=go_env(), check=True)
    with subprocess.Popen([executable], stdin=subprocess.PIPE, stdout=subprocess.PIPE, env=go_env()) as porcupine, subprocess.Popen(checker, cwd=directory, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as elle:
        def check(line, seed):
            porcupine.stdin.write(line + b"\n")
            porcupine.stdin.flush()
            verdict = porcupine.stdout.readline().strip()
            if verdict not in (b"true", b"false"): raise RuntimeError(f"missing Porcupine verdict for {seed}")
            elle.stdin.write(line + b"\n")
            elle.stdin.flush()
            answer = elle.stdout.readline()
            if not answer:
                raise RuntimeError(f"Elle exited at seed {seed}: {elle.poll()}")
            result = json.loads(answer)
            if result["seed"] != seed:
                raise RuntimeError(f"Elle replied out of sequence: {result}")
            result["porcupine"] = verdict == b"true"
            return result

        try:
            negative = check(json.dumps(control()).encode(), -1)
            if negative["valid"] is not False or negative["porcupine"]:
                raise RuntimeError(f"checker accepted the fractured read: {negative}")
            yield check, negative
        finally:
            elle.stdin.close()
            porcupine.stdin.close()
        if elle.wait() != 0 or porcupine.wait() != 0:
            raise RuntimeError("transaction checker exited unsuccessfully")


def main():
    faults = collections.Counter()
    records = []
    archive = RESULTS / "transactions.jsonl.gz"
    verdicts = RESULTS / "transactions.json"
    with checkers() as (check, negative):
        with archive.with_suffix(".tmp").open("wb") as out, gzip.GzipFile(filename="", fileobj=out, mode="wb", mtime=0, compresslevel=3) as histories:
            with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
                # Bound the number of completed histories waiting behind the checker.
                for start in range(0, SHORT_SEEDS + LONG_SEEDS, 16):
                    seeds = range(start, min(start + 16, SHORT_SEEDS + LONG_SEEDS))
                    for seed, line in zip(seeds, pool.map(simulate, seeds)):
                        run = json.loads(line)
                        if run["nodes"] == 5 and run["committed_configurations"] < 4:
                            raise RuntimeError(f"seed {seed} did not finish both voter changes")
                        if seed in (0, 515, SHORT_SEEDS) and simulate(seed) != line:
                            raise RuntimeError(f"non-deterministic transaction history for seed {seed}")
                        histories.write(line + b"\n")
                        result = check(line, seed)
                        faults.update(run["faults"])
                        ops = run["operations"]
                        result.update(nodes=run["nodes"], transactions=len(ops),
                                      compactions=run["compactions"], snapshot_installs=run["installations"],
                                      committed_configurations=run["committed_configurations"],
                                      micro_operations=sum(len(op["transaction"]) for op in ops))
                        records.append(result)
                    if start % 128 == 0:
                        print(f"Elle checked {len(records)} seeds", flush=True)
    failures = [r["seed"] for r in records if r["valid"] is False or not r["porcupine"]]
    unknown = [r["seed"] for r in records if r["valid"] is not True and r["valid"] is not False]
    report = {"tool": "Elle rw-register in elle-cli 0.1.11", "second_checker":"Porcupine v1.3.1, atomic multi-key SQL model", "model": "strict-serializable",
              "negative_control": negative, "byte_replayed_seeds": [0, 515, SHORT_SEEDS], "regression_seeds": [
                  {"seed":515, "nodes":5, "transactions":256, "bug":"follower rejected an append before its compacted prefix; retry kept moving backwards",
                   "fix":"send snapshot boundary index and term, then resume at the verified boundary"}], "seeds": len(records), "transactions": sum(r["transactions"] for r in records),
              "micro_operations": sum(r["micro_operations"] for r in records), "faults": dict(sorted(faults.items())),
              "fault_events": faults.total(), "violations": failures, "inconclusive": unknown, "runs": records}
    for key in ("compactions", "snapshot_installs", "committed_configurations"):
        report[key] = sum(r[key] for r in records)
        if not report[key]: raise RuntimeError(f"campaign never exercised {key}")
    with archive.with_suffix(".tmp").open("rb") as raw:
        report["histories_sha256"] = hashlib.file_digest(raw, "sha256").hexdigest()
    pending_verdicts = verdicts.with_suffix(".pending")
    pending_verdicts.write_text(json.dumps(report, indent=2)+"\n")
    archive.with_suffix(".tmp").replace(archive)
    pending_verdicts.replace(verdicts)
    print(f"Elle: {len(records)} seeds, {report['transactions']} transactions, {len(failures)} violations, {len(unknown)} inconclusive")
    return bool(failures or unknown)


if __name__ == "__main__":
    sys.exit(main())
