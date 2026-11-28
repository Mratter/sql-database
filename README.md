# SQL engine

A Rust SQL database with a handwritten parser, executor, page store, transaction manager, PostgreSQL wire endpoint and Raft with joint voter configurations. It runs in memory, on a local database directory, or as separate replicated processes on loopback.

## Measured results

<!-- measured:start -->
| Judge or workload | Measured result |
| --- | --- |
| Pinned sqllogictest | 5,939,878/7,420,713 overall. SQLite-applicable 5,939,878/5,939,879, 0 skipped. [Families](results/sqllogictest.md) · [SUM replay](results/corpus-discrepancy.md) |
| SQLite differential | 4,288 queries, 64 seeds, 0 discrepancies. [Results](results/differential.json) |
| PostgreSQL clients | 17 wire and restart checks with psql, psycopg and node-postgres. [Results](results/wire.json) |
| Standalone storage | 192 MiB of indexed text under a 64 MiB process limit. Reopened and matched SQLite. [Measurements](results/storage-scale.json) |
| Raft register histories | 16,384 operations, 132 seeds, 540,735 fault events, 0 violations. [Porcupine](results/replication.json) |
| Multi-key transactions | 2,162,688 transactions, 8,200 seeds, 70,520,131 fault events, 0 violations and 0 inconclusive. [Elle and Porcupine](results/transactions.json) |
| Live failover | 26 bounded range reads and 2 unknown COMMIT outcomes checked. A separate follower installed a 35,844,793-byte snapshot and recovered the verified payload. [Histories and digest](results/live-cluster.json) |
| Order-entry mix | Four terminals, leader election included. 3 nodes 7.61 → 12.74 tx/s (median of 5 runs, 12.28–17.36) · 5 nodes 4.88 → 18.96 tx/s (median of 5 runs, 13.65–21.71). [Load and latency by terminal count](BENCHMARKS.md) |
| TPC-H | 22/22 queries matched DuckDB and SQLite at scale 0.1. [Query profiles and timings](BENCHMARKS.md) |
<!-- measured:end -->

## Reproduce the measurements

On Windows, install the MSVC build tools, rustup, Python and Node.js with npm. From the repository root run the check.

```powershell
./scripts/check.ps1
```

The check verifies the pinned sqllogictest tree, builds and runs the Rust tests, compares SQL with SQLite, connects actual PostgreSQL clients, runs seeded faults and checks register histories with Porcupine and multi-key histories with both Elle and Porcupine. It also kills a live leader during an order transaction, restarts the cluster and compares analytical queries with DuckDB. The test toolchains, client libraries and datasets live under the ignored vendor directory. The pinned Temurin JDK and EDB archives must already be cached for a fresh install on the metered connection.

The full check exits with status 1 after all suites finish because the pinned SUM expectation disagrees with SQLite. The replay and adapter explanation are in [the discrepancy note](results/corpus-discrepancy.md).

The SQLite-applicable denominator includes unsupported SQL and records whose setup failed. The overall denominator also includes MySQL-only records and other dialect guards. Each family row includes every dialect. Every record belongs to one family and one dialect group.

## Run locally

The SQL command accepts a JSON string per input line. An optional directory stores committed tables across process restarts.

```powershell
@(
    '"CREATE TABLE samples(id INTEGER PRIMARY KEY, value INTEGER)"'
    '"INSERT INTO samples(value) VALUES (4),(7),(NULL)"'
    '"SELECT COUNT(*), SUM(value) FROM samples"'
) | ./target/release/sql.exe ./data/example
```

The PostgreSQL endpoint prints its bound port on startup. Passing zero requests a free port. Connect to the printed port on localhost with psql, psycopg or node-postgres. The directory argument is optional for a standalone server.

```powershell
./target/release/pg.exe 0 ./data/server
```

For replication, run one command per terminal. Use a different data directory for each node. The peer ports and node index are part of the durable cluster identity.

```powershell
./target/release/pg.exe 55430 ./data/node0 --raft 0 56430,56431,56432
./target/release/pg.exe 55431 ./data/node1 --raft 1 56430,56431,56432
./target/release/pg.exe 55432 ./data/node2 --raft 2 56430,56431,56432
```

A leader serves SQL once a majority responds. A follower returns SQLSTATE `57P03`. On lost leadership or a quorum timeout, `08007` means the outcome can be unknown. The live workload reconnects and checks its order ID before retrying. [Client example](scripts/live_cluster.py)

## Limits

Standalone row payloads and sorted secondary-index leaves share a bounded page cache. Row identities, primary-key sets, index page bounds, query intermediates and returned results use process memory. DDL can serialize a full table image. Live replicas keep SQL state in memory and limit the encoded size of each proposed transaction. They transfer a checkpoint in chunks and assemble it in memory before installing it. An interrupted transfer starts again. The simulator changes voter rights among preconfigured peer addresses. The server and peer ports trust local clients and provide neither authentication nor TLS.

The SQL surface includes outer and inner joins, grouped aggregates, HAVING, views, correlated subqueries, set operations and nonrecursive common table expressions. Trigger bodies support SELECT expressions. The corpus report retains strict query errors, including an upstream empty-result expectation for an integer sum that overflows in SQLite. SQLite affinity and PostgreSQL type metadata cover a subset of each dialect. The wire suite exercises a small set of clients and SQLSTATEs.

Elle and Porcupine check multi-key histories produced by overlapping simulator clients. Those transactions execute at log application. Both tools also check histories collected from concurrent psycopg sessions. The predicate model covers ordered integer-key intervals in a fixed domain. Unknown commits can take effect atomically or have no effect. The multi-million-transaction simulator campaign exercises point keys. The loopback benchmarks measure a short local order-entry mix. Cross-host performance, physical power-loss durability and audited TPC results remain unverified. See the [architecture tour](docs/TOUR.md), [dependencies](DEPENDENCIES.md) and [progress record](PROGRESS.md).
