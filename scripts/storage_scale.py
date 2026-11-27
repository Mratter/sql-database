"""Run a durable SQL database larger than the Windows process memory limit."""
import ctypes as ct
from ctypes import wintypes as wt
import json
from pathlib import Path
import sqlite3
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
KERNEL = ct.WinDLL("kernel32", use_last_error=True)
SIZE = ct.c_size_t
LIMIT = 64 * 1024**2
ROWS = 98304
WIDTH = 2048


class BasicLimits(ct.Structure):
    _fields_ = [("process_time", ct.c_int64), ("job_time", ct.c_int64), ("flags", wt.DWORD),
                ("min_ws", SIZE), ("max_ws", SIZE), ("processes", wt.DWORD),
                ("affinity", SIZE), ("priority", wt.DWORD), ("schedule", wt.DWORD)]


class Limits(ct.Structure):
    _fields_ = [("basic", BasicLimits), ("io", ct.c_uint64 * 6),
                ("process_memory", SIZE), ("job_memory", SIZE), ("peak_process", SIZE), ("peak_job", SIZE)]


KERNEL.CreateJobObjectW.argtypes = [wt.LPVOID, wt.LPCWSTR]
KERNEL.CreateJobObjectW.restype = wt.HANDLE
KERNEL.SetInformationJobObject.argtypes = [wt.HANDLE, ct.c_int, wt.LPVOID, wt.DWORD]
KERNEL.AssignProcessToJobObject.argtypes = [wt.HANDLE, wt.HANDLE]
KERNEL.QueryInformationJobObject.argtypes = [wt.HANDLE, ct.c_int, wt.LPVOID, wt.DWORD, wt.LPVOID]
KERNEL.CloseHandle.argtypes = [wt.HANDLE]


def checked(result):
    if not result:
        raise ct.WinError(ct.get_last_error())
    return result


class CappedSQL:
    def __init__(self, path):
        self.job = checked(KERNEL.CreateJobObjectW(None, None))
        config = Limits()
        config.basic.flags = 0x100  # JOB_OBJECT_LIMIT_PROCESS_MEMORY
        config.process_memory = LIMIT
        checked(KERNEL.SetInformationJobObject(self.job, 9, ct.byref(config), ct.sizeof(config)))
        # Attach before requesting recovery. The child waits for its first input.
        self.child = subprocess.Popen([ROOT/"target/release/sql.exe", "--wait-open", path],
                                      stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, encoding="utf-8")
        try:
            checked(KERNEL.AssignProcessToJobObject(self.job, int(self.child._handle)))
        except BaseException:
            self.child.kill()
            self.child.wait()
            KERNEL.CloseHandle(self.job)
            raise
        self.child.stdin.write("open\n")
        self.child.stdin.flush()

    def execute(self, sql):
        self.child.stdin.write(json.dumps(sql) + "\n")
        self.child.stdin.flush()
        response = json.loads(self.child.stdout.readline())
        if response == {"ok": True}: return
        if "rows" not in response: raise RuntimeError(response)
        return response["rows"]

    def close(self):
        try:
            self.child.stdin.close()
            if self.child.wait(timeout=30): raise RuntimeError("SQL child failed")
            usage = Limits()
            checked(KERNEL.QueryInformationJobObject(self.job, 9, ct.byref(usage), ct.sizeof(usage), None))
            return usage.peak_process
        finally:
            KERNEL.CloseHandle(self.job)


def main():
    with tempfile.TemporaryDirectory(dir=ROOT/"vendor") as temp:
        path = Path(temp)
        oracle = sqlite3.connect(path/"reference.sqlite")
        ddl = "create table t(k integer, payload text)"
        oracle.execute(ddl)
        child = CappedSQL(path)
        query = "select count(*),sum(k),min(payload),max(payload) from t"
        try:
            child.execute(ddl)
            child.execute("create unique index payload_idx on t(payload)")
            oracle.execute("create unique index payload_idx on t(payload)")
            for start in range(0, ROWS, 256):
                rows = [(i, f"{i:08x}" + chr(97+i%26)*(WIDTH-8)) for i in range(start,start+256)]
                child.execute("insert into t values " + ",".join(f"({k},'{v}')" for k,v in rows))
                oracle.executemany("insert into t values (?,?)", rows)
            before_update = (path/"tables.pages").stat().st_size
            child.execute("update t set payload='changed' where k=312")
            after_update = (path/"tables.pages").stat().st_size
            oracle.execute("update t set payload='changed' where k=312")
            expected = [list(r) for r in oracle.execute(query)]
            assert child.execute(query) == expected
        finally:
            write_peak = child.close()
            oracle.close()
        child = CappedSQL(path)
        try:
            actual = child.execute(query)
            assert actual == expected
            assert child.execute("select payload from t where k=312") == [["changed"]]
            lookup = "select k from t where payload='changed'"
            plan = child.execute("explain " + lookup)
            assert "payload_idx" in str(plan) and child.execute(lookup) == [[312]]
        finally:
            recovery_peak = child.close()
        record = {"rows":ROWS,"initial_text_bytes":ROWS*WIDTH,"limit_bytes":LIMIT,
                  "durable_bytes_before_single_row_update":before_update,
                  "durable_bytes_after_single_row_update":after_update,
                  "load_peak_commit_bytes":write_peak,"recovery_peak_commit_bytes":recovery_peak,
                  "page_file_bytes":(path/"tables.pages").stat().st_size,
                  "working_pages_bytes":(path/"working.pages").stat().st_size,
                  "index_lookup":lookup,"index_plan":plan,"indexed_text_bytes_at_load":ROWS*WIDTH,
                  "query":query,"expected":expected,"recovered":actual}
        assert 0 < max(write_peak,recovery_peak) <= LIMIT < ROWS*WIDTH
        (ROOT/"results/storage-scale.json").write_text(json.dumps(record,indent=2)+"\n")
        print(f"Stored {ROWS*WIDTH} text bytes under a {LIMIT}-byte process limit; SQLite matched after restart")


if __name__ == "__main__":
    main()
