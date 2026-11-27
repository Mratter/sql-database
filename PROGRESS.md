# Progress

M7 complete. The final check ran every judge. Run `./scripts/check.ps1` from the repository root on Windows. The runner reuses the pinned corpus and tools under `vendor/`. It executes every judge before propagating the strict corpus failure.

<!-- measured:start -->
The full check recorded 5,939,878/5,939,879 SQLite-applicable passes, 22/22 analytical matches and 0 multi-key violations. The strict corpus mismatch is documented in [the SQLite replay](results/corpus-discrepancy.md).
<!-- measured:end -->

[README](README.md) gives the denominators and limits. [BENCHMARKS.md](BENCHMARKS.md) compares group commit with the previous binary and profiles the analytical joins. [The tour](docs/TOUR.md) follows the commit, recovery and query paths.

## Reproduction notes

The historical throughput binary was built at `9712933`. The before sweep used `scripts/throughput.py` against that binary. The before analytical profile was taken with phase timers enabled before join pruning. Retain both before files when regenerating results. Regression seeds and their fixes are in the two replication verdicts under `results/`.

Before the bandwidth amendment, the Elle CLI release archive used 35,244,818 bytes. A Temurin runtime archive used 49,108,427 bytes but lacked `jdk.random`. The full JDK archive is 205,447,663 bytes. Two bootstrap processes fetched that JDK concurrently before installation was serialized. These sizes are archive lengths, not network traffic measurements. All three archives are in the ignored vendor directory. The checker now reuses the installed JDK or its verified local archive.

## Owner decision

Review the pinned SUM fixture and decide whether to report the adapter behavior upstream. The local check deliberately returns failure for that record.
