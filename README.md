# SQL engine

This project has a Rust SQL parser and a single-process, in-memory executor.
Each engine process owns its tables. Closing the process discards the data.

## Run the checks

On Windows, install rustup, the MSVC build tools and Python with its SQLite
module, then run the check from the repository root.

```powershell
./scripts/check.ps1
```

Cargo uses the toolchain in `rust-toolchain.toml`. On the first run the fetch
script downloads the pinned Fossil executable, clones SQLite's sqllogictest
repository and exports the test files. Later runs verify the files against
the same SHA-256 tree hash before starting the engine.

[Corpus results by family](results/sqllogictest.md) ·
[Counts and skip reasons by file](results/sqllogictest.json) ·
[SQLite differential results](results/differential.json)

The corpus denominator includes every statement and query in the pinned test
files. A record can pass, fail or be skipped. Skips include dialect guards and
unsupported SQL. If a setup statement leaves the expected database state
uncertain, the runner skips the remaining records in that file. An unexpected
result fails the check. Each file starts with an empty database.

The differential check creates schemas and data from reproducible seeds,
sends the same SQL to this engine and SQLite, and compares ordered rows and
value types. Its scope is the grammar in `scripts/differential.py`.

## Try a query

The local command accepts a JSON string per input line. Each line holds one
SQL statement. This example creates and queries a table in the same process.

```powershell
@(
    '"CREATE TABLE samples(id INTEGER PRIMARY KEY, value INTEGER)"'
    '"INSERT INTO samples(value) VALUES (4),(7),(NULL)"'
    '"SELECT COUNT(*), SUM(value) FROM samples"'
) | ./target/release/sql.exe
```

The engine can scan a table or use an equality lookup on a secondary index.
It supports filtering, projection, ordering, DISTINCT and ungrouped
aggregates. Inserts and deletes update the rows and indexes together.
Joins, grouped aggregation, transactions, durable storage and client
connections over the PostgreSQL protocol are pending.

See [PROGRESS.md](PROGRESS.md) for the current milestone and the next work.
