# SQLite replay at `ab599cbdd0976a63c5cfc7755588f716a7621f27`

**evidence/slt_lang_aggfunc.test, line 480.** The pinned query is

```sql
SELECT sum(x) FROM t1
```

The fixture expects `[]`. Python SQLite 3.49.1 returns `{'error': 'integer overflow', 'code': 'SQLITE_ERROR'}`. The engine reports `query error: integer overflow in SUM`.

The fixture inserts `1<<63` twice and drops the index before evaluating the sum. The comment immediately above the inserts identifies integer overflow as the behavior under test.

In the pinned adapter, `sqliteQuery` in `src/slt_sqlite.c` collects values while `sqlite3_step` returns `SQLITE_ROW`. An error ends that loop. The adapter discards the return from `sqlite3_finalize` and returns success with the values collected so far. An overflow before the first result thus verifies against an empty expectation.

The strict runner records the SQL error as a failed record. The JSON contains the unmodified adapter's output for the same file. Reproduce with `python scripts/corpus_oracle.py`. [Raw replay](corpus-oracle.json)
