# Reading the engine

Start with a query that reads through a join. Then follow a write to its standalone commit or to its Raft majority. The simulator supplies a second host for the same elections and log replication.

## SQL

[The parser](../src/parser.rs) tokenizes SQL before it binds values. An extended-protocol parameter becomes a literal token. Its text never passes back through the lexer. The expression parser uses precedence climbing. A SELECT retains the source names, result expressions, joins, grouping and ordering until the binder has enough information to resolve names.

[The executor](../src/memory.rs) binds columns to slots before scanning. An aggregate reserves an additional slot after the input columns. Each group has an independent accumulator, including a separate set for each DISTINCT argument. HAVING sees the finished aggregate slots. For an uncorrelated subquery the binder can compute the answer once. A correlated subquery carries its outer column names and evaluates against the current outer row.

The join planner splits AND into predicates. For comma and cross joins it applies single-source predicates once and counts the surviving rows. It prefers sources connected to the current row and uses those counts to break ties. An equality between columns on opposite sides can build a hash table of matching row positions. Duplicate keys retain every matching position. LEFT JOIN preserves source order and supplies NULLs for an unmatched right row. Each join step fills its slots in one reusable row and calls the next step. Projection or aggregation consumes the row at the end of the chain. The hash tables, groups, sort keys and result rows still consume memory. EXPLAIN shows the outer query block’s scan order and join methods. The index lookup supplies both the name printed in the plan and the row positions used by the scan. Filtered row counts and distinct keys in secondary indexes help choose the next source. [Join planning and execution](../src/memory.rs)

Each table owns its ordered secondary indexes. The executor stages the complete set of keys for an insert before publishing any row. It can probe a compatible single-column equality index. Composite indexes enforce uniqueness, including SQLite's treatment of NULLs. [Index construction](../src/index.rs)

## Versions and disk

A transaction holds a snapshot of the table map. Table versions share immutable row pages. An overwrite replaces the affected page reference. Old readers retain the earlier page until their snapshot drops. A statement can therefore fail or a session can disconnect without undoing another session's work. A row keeps a stable identity across updates. Its version changes even when an update restores a previous value. Fresh inserts reserve a range of identities at publication so that concurrent transactions can append independently. [Row deltas](../src/memory.rs)

Standalone DML writes sorted row edits and appends to the WAL. DDL can carry a table image. A checkpoint writes the schema followed by bounded row runs. Checksummed pages identify the run offset, ordinal and payload length. The store verifies the WAL before copying pages to the data file. Recovery replays a complete WAL over a torn data tail and rejects a bad checksum. Legacy table images receive row identities during recovery. During recovery the engine builds a working page file. A bounded cache reloads evicted pages on demand. Row identities and indexes remain resident. The working file can be rebuilt from the durable runs. [Page lifetime and eviction](../src/row_store.rs) [Page encoding and disk fault tests](../src/storage.rs)

When the snapshot is stale, publication checks the expected version of each updated or deleted row. It rebuilds constraints on the merged table before making it visible. A stale serializable writer also reruns its statements at the candidate commit position. A live proposal carries the statement trace so each replica can certify the same result. A different query result or affected-row count forces a retry. This checks predicate reads that found nothing. A read-only transaction can finish at its original snapshot. [Publication and anomaly tests](../src/transaction.rs)

## Connections and replication

[The wire server](../src/bin/pg.rs) accepts PostgreSQL startup, simple query and extended query messages on loopback. A connection owns its transaction, named statements and portals. Bind decodes each parameter and Execute runs a portal once. Further Execute messages can consume the remaining rows. The server reports transaction status on ReadyForQuery.

[Raft](../src/raft.rs) takes messages, election timeouts and proposals. It owns term, vote, log, role, peer progress and commit index. It returns outbound messages to the host. The host must make dirty term, vote and log state durable before sending them. This split lets the simulator reorder delivery without introducing a second election implementation. The voting and commitment rules follow the [Raft paper](https://raft.github.io/raft.pdf).

[The live host](../src/cluster.rs) runs a fixed membership of local processes. Each peer has a bounded send queue. After committing in its current term, the leader takes a snapshot, sends fresh probes and waits for a majority to confirm its term. Each batch has a unique identifier. Later calls start a new batch. At the start of a term the leader falls back to a logged barrier. A write proposes row edits or a schema run with the epoch it read. Concurrent proposals already waiting in the event queue can share a journal sync and an AppendEntries batch. Every replica applies the same validation, so a writer can receive a serialization failure even after its proposal reached a majority. The benchmark runs the same workload with logged barriers as a control.

[The Raft journal](../src/cluster_log.rs) appends the current term, vote, retained prefix length and replacement suffix in one checksummed record. Acknowledged records survive a restart. An incomplete trailing append can be trimmed. A bad checksum on a complete record prevents the node from voting. Compaction writes and verifies a replacement journal containing the snapshot and remaining suffix. It renames the synced file before releasing the old handle.

## Evidence

[The simulator](../src/simulation.rs) advances virtual clocks, a packet delivery queue, client calls and volatile node state from one seed. Each simulated disk has two generation slots. Faults target the new generation during a write. Restart loads the newest valid generation. The SQL register uses logged reads and writes with request IDs for retries. The live host uses table-run commands and a file journal. Both hosts drive the same Raft core.

A snapshot includes the last applied index, its term, the committed voter set and state-machine data. The leader installs it when a follower needs entries older than the retained suffix. If the follower compacted farther, it reports the boundary term so the leader can verify a common prefix. During a voter change, elections and commits require separate majorities of the old and new sets. After the joint entry commits, the leader appends the final voter set. The live listener uses fixed peer addresses. The simulator exercises changing voter rights among those slots.

The simulator checks committed prefixes, leader history and applied entries during the run. After healing, every replica must catch up. It also checks the register responses against a candidate serial order. [Porcupine](../scripts/checker/main.go) separately receives client inputs, outputs and call/return times. The register model tracks one value. A second unpartitioned model applies each multi-key transaction to a vector atomically. The [register campaign](../scripts/campaign.py) retains the histories and the regression seed. The transactional workload reads and writes two keys within each logged SQL transaction. The response records each actual read. The [Elle adapter](../scripts/checker/transactions.clj) uses only client calls and replies. It preserves micro-operation order and puts a reply before a new call at the same tick. SQL zero represents the initial unwritten value. Both checkers must reject a fractured-read control before the [campaign](../scripts/transactions.py) checks a seed. These SQL transactions execute at log application on each replica. A second workload uses concurrent psycopg connections. Each client records values returned inside its explicit transaction. The live runner gives committed intervals to the same two independent checkers and retains serialization aborts separately. A two-connection test forces dirty writes, split reads, phantoms and write skew on the wire. [Live histories](../scripts/live_cluster.py)

[The corpus runner](../src/bin/slt.rs) creates a database per upstream test file. It follows the SQLite guards, validates labels and checks row counts, formatting, sorting and hashes. [The differential runner](../scripts/differential.py) generates its own SQL and runs it against Python's SQLite. [Workload measurements](../BENCHMARKS.md) cover the DuckDB queries, simulated order entry and separate database processes.

## Questions to trace in the code

1. Where does the lexer distinguish a parameter from SQL inside a quoted string? Read `lex` in [parser.rs](../src/parser.rs).
2. Which operators bind more tightly than NOT? Follow the recursive precedence threshold in [parser.rs](../src/parser.rs).
3. How does an empty table still produce an ambiguous-column error? Follow slot resolution in [memory.rs](../src/memory.rs).
4. Why can the planner push an inner-join predicate earlier? Find the set of filled slots in [memory.rs](../src/memory.rs).
5. When does an unmatched right table become a row of NULLs? Follow the `matched` flag in [memory.rs](../src/memory.rs).
6. Which accumulator owns the seen values for COUNT(DISTINCT)? Inspect the per-group copy in [memory.rs](../src/memory.rs).
7. How does an empty IN subquery behave for a NULL left operand? Trace bound membership evaluation in [memory.rs](../src/memory.rs).
8. How does a correlated subquery find an outer column? Follow `bind_subquery` and `outer_value` in [memory.rs](../src/memory.rs).
9. Can a unique-index violation publish the first half of an insert? Trace `Index::stage` in [index.rs](../src/index.rs) back to its caller.
10. What happens when a WAL page lands in the wrong position? Follow the offset and ordinal checks in [storage.rs](../src/storage.rs).
11. What can recovery do if the data file tears after the WAL sync? Read `Store::recover` in [storage.rs](../src/storage.rs).
12. When does a dropped table disappear from older runs? Follow tombstones and the compacting checkpoint in [transaction.rs](../src/transaction.rs).
13. How long can a reader retain an old table? Follow the two database maps held by `Transaction` in [transaction.rs](../src/transaction.rs).
14. Which interleaving distinguishes snapshot isolation from serializable here? Run the write-skew test in [transaction.rs](../src/transaction.rs).
15. How does a client recover from an error before Sync? Follow the extended protocol's discard state in [pg.rs](../src/bin/pg.rs).
16. What prevents a suspended portal from executing its write twice? Inspect the stored result and offset in [pg.rs](../src/bin/pg.rs).
17. What stops a candidate with a shorter, older log from gaining a vote? Compare the log term and index in [raft.rs](../src/raft.rs).
18. Why does a majority match from an earlier term need another entry? Find the term check at commit advancement in [raft.rs](../src/raft.rs).
19. How does a delayed rejection avoid undoing newer replication progress? Inspect the previous-index guard in [raft.rs](../src/raft.rs).
20. Can a crashed node vote twice in a term? Follow the write, sync and readback before delivery in [cluster_log.rs](../src/cluster_log.rs) and [cluster.rs](../src/cluster.rs).
21. Can an isolated former leader serve a stale snapshot? Trace the snapshot, its unique read context and the required acknowledgements in [cluster.rs](../src/cluster.rs).
22. Where does a failed simulated fsync suppress a reply? Follow the early return in `Cluster::finish` in [simulation.rs](../src/simulation.rs).
23. How does the checker know whether two client calls overlapped? Trace the time conversion and independent register model in [main.go](../scripts/checker/main.go).
24. Which skipped records still count against the SQLite denominator? Follow the guard and invalid-setup paths in [slt.rs](../src/bin/slt.rs).
25. What survived the loss of a live leader, and how would a partial order be detected? Read the recovered stock, order-line and district assertions in [live_cluster.py](../scripts/live_cluster.py).

