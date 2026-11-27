# SQL engine

A Rust SQL database with a handwritten parser, executor, page store, transaction manager, PostgreSQL wire endpoint and fixed-membership Raft. It runs in memory, on a local database directory, or as separate replicated processes on loopback.

## Reproduce the measurements

On Windows, install the MSVC build tools, rustup, Python and Node.js with npm. From the repository root run the check.

```powershell
./scripts/check.ps1
```

The check verifies the pinned sqllogictest tree, builds and runs the Rust tests, compares SQL with SQLite, connects actual PostgreSQL clients, runs seeded faults and sends the client histories to Porcupine. It also kills a live leader during an order transaction, restarts the cluster and compares analytical queries with DuckDB. The test toolchains, client libraries and datasets live under the ignored vendor directory.

| Question | Evidence |
| --- | --- |
| Which upstream SQL records passed? | [Family and dialect counts](results/sqllogictest.md) and [skip reasons by file](results/sqllogictest.json) |
| Did generated queries agree with SQLite? | [Seeds, query counts and discrepancies](results/differential.json) |
| Which clients connected? | [Client versions and checks](results/wire.json) |
| What happened during partitions and disk faults? | [Campaign and regression seeds](results/replication.json) and [compressed client histories](results/histories.jsonl.gz) |
| What survived an actual process failure? | [Recovered balances and per-transaction latency](results/live-cluster.json) |
| Which analytical queries and order transactions ran? | [Benchmarks](BENCHMARKS.md) and [raw workload results](results/workloads.json) |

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

Tables and indexes must fit in memory. A write copies a table version and persists a whole changed table. Serializable writers can conflict on unrelated updates. The live Raft journal retains its history and replays committed changes after restart. Membership is fixed. The server and peer ports trust local clients and provide neither authentication nor TLS.

The SQL surface includes outer and inner joins, grouped aggregates, HAVING, views, correlated subqueries, set operations and nonrecursive common table expressions. The corpus still skips triggers, temporary views, some aggregate functions and join shapes. SQLite affinity and PostgreSQL type metadata cover a subset of each dialect. The wire suite exercises a small set of clients and SQLSTATEs.

Porcupine checks a single register with overlapping clients. That result applies to the recorded simulator histories. The live process tests separately exercise table-run replication, majority loss, cold recovery and multi-table transactions on one machine. Workload timings depend on its disk and concurrent builds. See the [architecture tour](docs/TOUR.md), [dependencies](DEPENDENCIES.md) and [progress record](PROGRESS.md).
