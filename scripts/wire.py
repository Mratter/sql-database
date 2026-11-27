"""Run unmodified PostgreSQL clients against a private loopback server and recover its data."""
import contextlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
VENDOR = ROOT / "vendor"
sys.path.insert(0, str(VENDOR/"drivers"))
import psycopg


@contextlib.contextmanager
def server(directory):
    p = subprocess.Popen([ROOT/"target/release/pg.exe", "0", directory], stdout=subprocess.PIPE, text=True)
    try:
        yield int(p.stdout.readline())
    finally:
        p.kill()
        p.wait(timeout=10)


def run():
    checks = {}
    with tempfile.TemporaryDirectory(dir=VENDOR) as directory:
        with server(directory) as port:
            dsn = f"host=127.0.0.1 port={port} dbname=local user=local sslmode=disable connect_timeout=5"
            with psycopg.connect(dsn, autocommit=True) as conn:
                assert conn.execute("select 7 as n").fetchone() == (7,)
                conn.execute("create table driver_test(id integer primary key)")
                conn.execute("insert into driver_test values(%s)", (1,), prepare=True)
                for n in (3, 19):
                    assert conn.execute("select %s + 2 as n", (n,), prepare=True, binary=True).fetchone() == (n+2,)
                conn.execute("begin")
                try:
                    conn.execute("insert into driver_test values(1)")
                    raise AssertionError("duplicate accepted")
                except psycopg.errors.UniqueViolation:
                    pass
                try:
                    conn.execute("select 1")
                    raise AssertionError("failed transaction accepted a query")
                except psycopg.errors.InFailedSqlTransaction:
                    pass
                conn.execute("rollback")
                assert conn.execute("select id from driver_test").fetchall() == [(1,)]
                try:
                    with conn.pipeline():
                        conn.execute("insert into driver_test values(%s)", (9,))
                        conn.execute("insert into driver_test values(%s)", (1,))
                    raise AssertionError("pipeline duplicate accepted")
                except psycopg.errors.UniqueViolation:
                    pass
                assert conn.execute("select id from driver_test order by id").fetchall() == [(1,)]
                checks["psycopg"] = ["simple query", "parameterized insert", "named prepared statement reused",
                                     "binary results", "23505", "25P02", "rollback", "implicit pipeline rollback"]
            node = subprocess.run(["node", ROOT/"scripts/node-client.cjs", str(port)], text=True,
                                  capture_output=True, timeout=20)
            if node.returncode:
                raise RuntimeError(node.stderr)
            checks["node-postgres"] = json.loads(node.stdout)
            psql = VENDOR/"pgsql/bin/psql.exe"
            output = subprocess.check_output([psql, "-XAtw", "-v", "ON_ERROR_STOP=1", "-d", dsn, "-c",
                                             "begin; select id from driver_test; rollback"], text=True, timeout=20)
            assert output.splitlines() == ["BEGIN", "1", "ROLLBACK"], output
            checks["psql"] = ["multi-statement simple query", "transaction"]
        with server(directory) as port:
            with psycopg.connect(f"host=127.0.0.1 port={port} user=local dbname=local sslmode=disable") as conn:
                assert conn.execute("select id from driver_test").fetchall() == [(1,)]
            checks["restart"] = ["committed row survived process kill", "rolled-back row absent"]
    report = {"clients": {"psycopg": psycopg.__version__,
                          "psql": subprocess.check_output([psql, "--version"],text=True).strip(),
                          "node-postgres": json.loads((VENDOR/"node_modules/pg/package.json").read_text())["version"]},
              "checks": checks, "passed": sum(map(len, checks.values()))}
    (ROOT/"results/wire.json").write_text(json.dumps(report, indent=2)+"\n")
    print(report)


if __name__ == "__main__":
    run()

