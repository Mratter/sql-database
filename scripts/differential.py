"""Compare generated SQL against the SQLite library bundled with Python."""
import json
from pathlib import Path
import random
import sqlite3
import subprocess

EXE = Path("target/release/sql.exe").resolve()


def cases(seed):
    rng = random.Random(seed)
    width = rng.randint(2, 5)
    cols = rng.sample(["a", "b", "c", "d", "e", "f", "g"], width)
    name = f"t{rng.randrange(1000)}"
    yield f"CREATE TABLE {name} ({', '.join(c + ' INTEGER' for c in cols)})"
    for _ in range(rng.randrange(1, 13)):
        subset = rng.sample(cols, rng.randint(1, width))
        vals = ["NULL" if rng.randrange(5) == 0 else str(rng.randint(-20, 20)) for _ in subset]
        yield f"INSERT INTO {name} ({', '.join(subset)}) VALUES ({', '.join(vals)})"

    def expr(depth):
        if depth == 0 or rng.randrange(4) == 0:
            return rng.choice(cols + ["NULL", str(rng.randint(-10, 10))])
        op = rng.choice(["+", "-", "*", "/", "%", "=", "<>", "<", ">=", "AND", "OR", "IS NULL", "BETWEEN"])
        left = expr(depth - 1)
        if op == "IS NULL":
            return f"({left} IS NULL)"
        right = expr(depth - 1)
        if op == "BETWEEN":
            return f"({left} BETWEEN {right} AND {expr(depth-1)})"
        return f"({left} {op} {right})"

    for _ in range(40):
        quantifier = rng.choice(["", "ALL ", "DISTINCT "])
        expressions = [expr(3) for _ in range(rng.randint(1, 3))]
        order = ", ".join(f"{i+1} {rng.choice(['ASC','DESC'])}" for i in range(len(expressions)))
        yield f"SELECT {quantifier}{', '.join(expressions)} FROM {name} WHERE {expr(2)} ORDER BY {order}"


    for predicate in ("1", "0", expr(2)):
        a, b = rng.sample(cols, 2)
        yield (f"SELECT COUNT(*), COUNT(DISTINCT q.{a}), SUM(q.{b}), "
               f"MIN(ALL q.{a}), MAX(q.{b}) + COUNT(q.{b}) "
               f"FROM {name} AS q WHERE {predicate}")
        yield (f"SELECT q.{a} NOT IN (NULL, q.{b}, 0), q.{b} IN (), "
               f"q.{a} NOT BETWEEN -2 AND 7 FROM {name} q ORDER BY 1, 2, 3")

    a, b = cols[:2]
    yield (f"SELECT l.{a}, COUNT(DISTINCT r.{b}) FROM {name} l LEFT JOIN {name} r "
           f"ON l.{a}=r.{b} GROUP BY l.{a} HAVING COUNT(*)>0 ORDER BY 1")
    yield (f"SELECT x.{a}, y.{b} FROM {name} x, {name} y WHERE x.{a}=y.{a} "
           "ORDER BY 1,2 LIMIT 4 OFFSET 1")
    for predicate in ("1", "0"):
        yield (f"SELECT {a} IN (SELECT {b} FROM {name} WHERE {predicate}), "
               f"(SELECT AVG({a}) FROM {name} WHERE {predicate}) FROM {name} ORDER BY 1,2")

    yield (f"SELECT x.{a}, (SELECT MAX(y.{b}) FROM {name} y WHERE y.{a}=x.{a}) "
           f"FROM {name} x ORDER BY 1,2")
    yield f"CREATE VIEW grouped AS SELECT {a} AS k, COUNT(*) AS n FROM {name} GROUP BY {a}"
    yield "SELECT k,n FROM (SELECT * FROM grouped) q WHERE n>=1 ORDER BY k"
    yield f"SELECT {a} FROM {name} EXCEPT SELECT k FROM grouped WHERE n=1"
    yield "DROP VIEW grouped"
    yield (f"SELECT x.{a}, (SELECT (SELECT {a}) FROM {name} y WHERE y.{b}=x.{b} "
           f"ORDER BY y.{a} LIMIT 1) FROM {name} x ORDER BY 1,2")
    text_table = "strings"
    yield f"CREATE TABLE {text_table}(id INTEGER PRIMARY KEY, s VARCHAR(3))"
    for value in rng.choices(["'two'", "'two''s'", "''", "NULL", "-7", "'009'"], k=6):
        yield f"INSERT INTO {text_table}(s) VALUES ({value})"
    yield f"SELECT id, s FROM {text_table} ORDER BY id"
    yield f"SELECT DISTINCT s FROM {text_table} ORDER BY s"
    yield f"SELECT COUNT(DISTINCT s),MIN(s),MAX(s) FROM {text_table}"


    yield ("SELECT CASE s WHEN 'two' THEN id ELSE COALESCE(CAST(NULLIF(s,'') AS INTEGER),-1) END, "
           "CASE WHEN id % 2 = 0 THEN CAST(id AS TEXT) END FROM strings ORDER BY id")
    yield "SELECT CAST(' -37e+2xx' AS FLOAT), CAST(' -37e+2xx' AS INTEGER), NULLIF(1,1.0)"
    yield "CREATE TABLE copy (copy_id INTEGER PRIMARY KEY, s TEXT)"
    yield "CREATE UNIQUE INDEX by_id ON copy(copy_id DESC, s)"
    yield "INSERT INTO copy SELECT id, s FROM strings"
    yield "CREATE INDEX by_s ON copy(s DESC)"
    needle = rng.choice(["''", "'two'", "'missing'", "'009'"])
    yield f"SELECT copy_id FROM copy WHERE s={needle} ORDER BY copy_id"
    yield "INSERT INTO copy(s) SELECT s FROM copy"
    yield "SELECT COUNT(*),COUNT(s),MAX(copy_id) FROM copy"
    yield "DELETE FROM copy WHERE copy_id BETWEEN 2 AND 5"
    yield f"SELECT copy_id FROM copy WHERE s={needle} ORDER BY copy_id"
    yield "INSERT INTO copy(s) VALUES ('new')"
    yield "SELECT copy_id,s FROM copy ORDER BY copy_id"
    yield "DROP INDEX by_s"
    yield f"SELECT copy_id FROM copy WHERE s={needle} ORDER BY copy_id"
    yield "DROP TABLE copy"
    yield "CREATE TABLE measures (x FLOAT, i INTEGER)"
    for _ in range(8):
        rate = rng.randint(-72, 72) / 8
        yield f"INSERT INTO measures VALUES({rate}, {rng.randint(-6,6)})"
    yield "SELECT x, i, x+i, x/i, i%x FROM measures ORDER BY x,i"
    yield "SELECT x BETWEEN i AND i+5, i IN (x, NULL) FROM measures ORDER BY 1,2"
    yield "SELECT 9007199254740993 > 9007199254740992.0, 3e1 = 30, -.5 < 0"


def compare(statements):
    with sqlite3.connect(":memory:") as oracle:
        expected = []
        for sql in statements:
            cursor = oracle.execute(sql)
            expected.append({"rows": [list(row) for row in cursor]} if cursor.description else {"ok": True})
    data = "".join(json.dumps(sql) + "\n" for sql in statements)
    out = subprocess.run([EXE], input=data, encoding="utf-8", capture_output=True, check=True)
    actual = [json.loads(line) for line in out.stdout.splitlines()]
    if len(actual) != len(expected):
        raise RuntimeError("engine returned the wrong number of responses")
    return next(((i, e, a) for i, (e, a) in enumerate(zip(expected, actual)) if json.dumps(e) != json.dumps(a)), None)


def minimize(statements):
    # Keep the failing final query and greedily remove setup it does not need.
    for i in reversed(range(len(statements)-1)):
        trial = statements[:i] + statements[i+1:]
        try:
            difference = compare(trial)
        except sqlite3.Error:
            continue
        if difference and difference[0] == len(trial)-1:
            statements = trial
    return statements


def main():
    report = {"seed_start": 0, "seeds": 0, "statements": 0, "queries": 0,
              "sqlite_version": sqlite3.sqlite_version, "discrepancies": []}
    for seed in range(64):
        statements = list(cases(seed))
        diff = compare(statements)
        report["seeds"] += 1
        report["statements"] += len(statements)
        report["queries"] += sum(s.startswith("SELECT") for s in statements)
        if diff:
            reduced = minimize(statements[:diff[0]+1])
            _, expected, actual = compare(reduced)
            report["discrepancies"].append(dict(seed=seed, sql=reduced, expected=expected, actual=actual))
            break
    Path("results/differential.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"SQLite differential: {report['seeds']} seeds, {report['queries']} queries, "
          f"{len(report['discrepancies'])} discrepancies")
    return bool(report["discrepancies"])


if __name__ == "__main__":
    raise SystemExit(main())
