# Progress

M0 is complete. M1 has an in-memory table catalog, typed values, column
binding, single-table scans, filtering, projection, ordering and DISTINCT.
A multi-row INSERT validates every row before changing the table. The parser
rejects unsupported trailing clauses before execution.

Run `./scripts/check.ps1`. It verifies the corpus tree, builds and tests
the release binaries and regenerates both JSON reports in `results/`.
The differential generator compares random integer schemas, data and queries
with Python's SQLite library. Use a separate engine process per seed. A
mismatch stops the run and records a reduced setup and query.

SQLite's archive URL returned a browser-verification page. The fetch script
uses an official Fossil clone and export. A shared rustup update raced another
installation. The working toolchain and Cargo cache are isolated in `vendor/`.

Next: correct conditional halts in the corpus reader, extend expression and
table-alias support using the skipped records, then add aggregates. The index
family depends on unimplemented PRIMARY KEY, real values and index DDL. The
project has no persistent storage yet.
