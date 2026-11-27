# Progress

M0 is complete. Run `./scripts/check.ps1` from PowerShell. It verifies the
pinned corpus, builds the release binaries, runs tests and writes
`results/sqllogictest.json`. The initial executor reports every SQL request
as unsupported. The JSON records counts and the first file and line for each
reason in each file.

SQLite's Fossil archive URL returned a browser-verification page. Use the
official Fossil clone and export in `scripts/fetch.py`. The tree hash covers
sorted relative paths and file contents. A shared rustup update raced another
installation on this PC. The working project toolchain and Cargo cache are
under `vendor/`; the check also accepts a rustup installation on PATH.

Next: implement table creation and insertion, execute single-table queries,
then compare generated queries with SQLite.
