# Progress

M0 is complete. M1 is in progress. The in-memory engine executes single-table
queries over integers, finite reals, text and NULL. It binds column names before
scanning, including on an empty table. It supports CASE, casts, list membership,
sorting, DISTINCT and ungrouped aggregates. Inserts, deletes and INSERT … SELECT
maintain primary keys and secondary indexes. The planner can use a single-column
index for a compatible equality predicate. Other predicates use a scan.

## Reproduce the checkpoint

Run `./scripts/check.ps1` from PowerShell. It verifies the corpus hash, builds
with rustup, runs the Rust tests, executes the corpus and compares generated SQL
with SQLite. The script restores the caller's environment on exit.

The [family table](results/sqllogictest.md) and [per-file reasons](results/sqllogictest.json)
come from the Rust corpus runner. The denominator includes statements, queries,
dialect-conditional records and unsupported records. Each test file gets a fresh
database. A failed setup can invalidate later answers, so the runner counts
those later records as skipped. It also checks the result hashes for matching
query labels across dialect guards.

The [differential report](results/differential.json) comes from
`scripts/differential.py`. It records the SQLite version, seed range, statement
and query totals, and discrepancies. The generator checks ordered values and
numeric types. A discrepancy stops the campaign and retains the failing query
with a reduced setup. The checks cover single-table queries, index maintenance,
numeric expressions and NULLs. They do not measure concurrency or durability.

## Decisions and dead ends

- The project name lives in Cargo.toml. The corpus runner uses that name for
  dialect directives. MySQL-only records still count in the denominator.
- SQLite's Fossil archive URL returned HTML from a browser-verification page.
  `scripts/fetch.py` clones the official repository with a hash-pinned Fossil
  executable. The tree digest includes the relative path and content hash of
  every test file. The check refuses a modified tree.
- A shared rustup update encountered a Windows file-rename conflict. The
  working pinned toolchain and Cargo cache are under `vendor/` on this PC.
  A fresh checkout also works with rustup on PATH and the MSVC linker.
- Every secondary index uses an ordered map of composite keys to row positions.
  Unique-index validation finishes before inserts publish rows. Deletes evaluate
  their predicates before compacting rows and remapping index positions.

## Next three steps

1. Bind multiple FROM sources and implement cross and inner joins. Start with
   `test/random/select` in the corpus. Compare ambiguous names, aliases, empty
   inputs and duplicate rows against SQLite.
2. Add GROUP BY and HAVING to the existing aggregate path. Generate differential
   cases with NULL group keys, DISTINCT arguments and empty input.
3. Implement uncorrelated IN subqueries, including the empty-set and NULL rules.
   Use `test/evidence/in1.test` and `test/index/between` as outside checks.

Views, triggers, several type conversions and UPDATE remain open in M1.
Persistent pages, crash recovery, transactions, PostgreSQL clients, replication,
consistency checking and workloads are pending.
