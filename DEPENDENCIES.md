# Dependencies

The engine uses the Rust standard library. The sqllogictest binary uses `md5`
for the upstream result format and `serde_json` to write measurements. The
local SQL command also uses `serde_json` to exchange data with the differential
test harness.
Cargo.lock pins the full resolution. serde and serde_core provide serialization
traits, itoa and zmij format numbers, and memchr searches byte strings.
serde_derive, syn, quote, proc-macro2 and unicode-ident are macro dependencies
in the lockfile.

The check runs on Windows with PowerShell, Python with tarfile extraction filters, rustup and
the MSVC linker. The fetch script uses Python's standard library and a
hash-pinned Windows Fossil executable from fossil-scm.org. Fossil reads
SQLite's upstream sqllogictest repository. Only files matching
`test/*.test` (including subdirectories) enter the corpus.

Python's sqlite3 module supplies the reference engine for differential tests.
Its SQLite version is recorded in the [differential report](results/differential.json).
