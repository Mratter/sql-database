# Progress

M0 is complete. M1 has an in-memory table catalog, typed values, column
binding, single-table scans, filtering, projection, ordering, DISTINCT, table aliases and list membership. COUNT, SUM, MIN and MAX reduce filtered rows to one output row, including an empty input.
A multi-row INSERT validates every row before changing the table. The parser
rejects unsupported trailing clauses before execution.

Run `./scripts/check.ps1`. It verifies the corpus tree, builds and tests
the release binaries and regenerates both JSON reports in `results/`.
The differential generator compares random integer schemas, nullable values, text data and aggregate queries
with Python's SQLite library. Use a separate engine process per seed. A
mismatch stops the run and records a reduced setup and query.

SQLite's archive URL returned a browser-verification page. The fetch script
uses an official Fossil clone and export. A shared rustup update raced another
installation. The working toolchain and Cargo cache are isolated in `vendor/`.

Next: support integer primary keys and declared text lengths, then real
values and secondary indexes. The index family currently stops at setup. The
project has no persistent storage yet.
