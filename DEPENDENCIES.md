# Dependencies

The SQL parser, binder, planner, executor, table indexes, storage, MVCC, wire protocol, Raft and simulator are project code.

| Component | Use |
| --- | --- |
| Rust standard library | Collections, file locking, buffered file and socket I/O, channels, threads and clocks |
| serde and serde_derive | Serialization of typed table runs, view definitions, persisted Raft state and peer messages |
| serde_json | Run payloads, peer messages, result reports and the local SQL command. Float round-trip parsing preserves stored binary floating-point values |
| md5 | Page and journal checksums, simulated disk generations and the upstream sqllogictest result format. These digests detect accidental damage |
| serde_core, itoa, zmij, memchr | Serialization traits, numeric formatting and byte scanning used by the direct dependencies |
| syn, quote, proc-macro2, unicode-ident | Build-time dependencies of derive macros |

[Cargo.lock](Cargo.lock) pins the Rust resolution. The build uses rustup and the MSVC linker.

## Outside tests

- Fossil reads the official SQLite sqllogictest repository. The fetch script pins the Windows executable, revision and tree digest. [Fetch script](scripts/fetch.py) and [corpus pin](scripts/corpus.json)
- For a strict query error, the replay script builds the pinned repository's own sqllogictest executable and bundled SQLite under vendor, then runs verification on the original file. [Reference replay](scripts/corpus_oracle.py)
- Python's standard sqlite3 library supplies the differential oracle, replays corpus errors and checks the capped storage run. The storage runner uses Windows Job Objects through Python ctypes to enforce the memory limit. Its runtime version is in the report. [Differential runner](scripts/differential.py)
- The psql binary and DLLs come from EDB's Windows PostgreSQL archive. Psycopg and its binary libpq wheel come from PyPI, with tzdata for Windows. Node.js runs node-postgres. Its lockfile records the transitive PostgreSQL protocol, type, connection and pool packages used by the test client. The Rust server has no dependency on these clients. [Fetch and digest pins](scripts/oracles.py) and [npm lock](scripts/node/package-lock.json)
- Go is a local test toolchain from the official Go module proxy. Porcupine is the independent linearizability checker. The adapter supplies the register specification, a separate atomic multi-key model and client intervals. [Go module](scripts/checker/go.mod) and [checksum pin](scripts/checker/go.sum)
- Elle checks multi-key read/write transactions for strict serializability. The Clojure adapter runs the rw-register checker from the pinned elle-cli distribution on a local Temurin JDK. [Adapter](scripts/checker/transactions.clj) and [archive pins](scripts/oracles.py)
- DuckDB's Python wheel and signed TPC-H extension generate the data, supply the query text and compute expected rows. The runner pins the extension digest and records each query digest. [Workload runner](scripts/workloads.py)

The wire format follows the [PostgreSQL message documentation](https://www.postgresql.org/docs/current/protocol-message-formats.html). Consensus follows Ongaro and Ousterhout's [Raft paper](https://raft.github.io/raft.pdf). The checker is maintained in the [Porcupine repository](https://github.com/anishathalye/porcupine).
