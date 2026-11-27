"""Run the same faulted mix in fresh clusters at each concurrency level."""
import argparse
import json
import statistics
import tempfile
from pathlib import Path

from live_cluster import Cluster
from order_mix import mix
from wire import ROOT, VENDOR


def sweep(path):
    runs = []
    for nodes in (3, 5):
        for terminals in (1, 4, 6):
            with tempfile.TemporaryDirectory(dir=VENDOR) as directory:
                root = Path(directory)
                cluster = Cluster(root, nodes, False)
                try:
                    for i in range(nodes):
                        cluster.start(i)
                    run = mix(cluster, nodes, terminals)
                finally:
                    for i in list(cluster.procs):
                        cluster.stop(i)
                samples = [[int(x) for x in line.split()] for p in root.glob("*/journal.samples")
                           for line in p.read_text().splitlines()]
                run["journal_samples"] = samples
                run["multi_entry_syncs"] = sum(count > 1 for count, _, _ in samples)
                run["median_sync_ms"] = statistics.median(row[2] for row in samples) / 1000
                runs.append(run)
                print(nodes, terminals, round(run["transactions_per_second"], 2), flush=True)
    path.write_text(json.dumps(runs, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=ROOT/"results/throughput.json")
    sweep(parser.parse_args().output)
