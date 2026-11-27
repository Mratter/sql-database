"""Replay every reported query error with SQLite, preserving the pinned expected rows."""
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import tarfile

ROOT = Path(__file__).resolve().parents[1]


def upstream(revision, filenames):
    """Build and run the unmodified reference adapter from the local Fossil pin."""
    vendor = ROOT/"vendor"
    cache = vendor/f"slt-oracle-{revision}"
    cache.mkdir(exist_ok=True)
    exe = cache/"reference/src/sqllogictest.exe"
    if not exe.exists():
        archive = cache/"source.tar.gz"
        env = {**os.environ, "FOSSIL_HOME":str(vendor), "TEMP":str(cache), "TMP":str(cache)}
        subprocess.run([vendor/"fossil.exe", "tarball", revision, archive, "--include", "src/*",
                        "--name", "reference", "-R", vendor/"corpus.fossil"], cwd=cache, check=True, env=env)
        with tarfile.open(archive) as src:
            src.extractall(cache, filter="data")
        vswhere = Path(os.environ["ProgramFiles(x86)"])/"Microsoft Visual Studio/Installer/vswhere.exe"
        vs = subprocess.check_output([vswhere, "-latest", "-products", "*", "-requires",
                                      "Microsoft.VisualStudio.Component.VC.Tools.x86.x64",
                                      "-property", "installationPath"], text=True).strip()
        env["SQLDB_VCVARS"] = str(Path(vs)/"VC/Auxiliary/Build/vcvars64.bat")
        (exe.parent/"build.cmd").write_text('@call "%SQLDB_VCVARS%" && nmake /nologo /f Makefile.msc\n')
        subprocess.run(["cmd.exe","/d","/c",r".\build.cmd"], cwd=exe.parent, env=env, check=True)
    reports = []
    with tempfile.TemporaryDirectory(dir=vendor) as directory:
        for filename in sorted(filenames):
            run = subprocess.run([exe, "-verify", vendor/"corpus/test"/filename], cwd=directory,
                                 capture_output=True, text=True, timeout=600)
            reports.append({"file":filename, "exit_code":run.returncode,
                            "stdout":run.stdout.strip(), "stderr":run.stderr.strip()})
    return reports


def main():
    corpus = json.loads((ROOT/"results/sqllogictest.json").read_text())
    reports = []
    for filename, counts in corpus["files"].items():
        errors = {int(r["first"].rsplit(":",1)[1]): r["reason"] for r in counts["reasons"] if r["reason"].startswith("query error:")}
        if not errors: continue
        lines = (ROOT/"vendor/corpus/test"/filename).read_text().splitlines()
        db = sqlite3.connect(":memory:")
        i = 0
        while i < len(lines):
            start = i+1
            header = lines[i].split("#",1)[0].strip().split()
            i += 1
            if not header: continue
            skip = False
            while header[0] in ("onlyif","skipif"):
                skip |= (header[0]=="onlyif") != (header[1]=="sqlite")
                header = lines[i].split("#",1)[0].strip().split()
                i += 1
            if header[0]=="halt":
                if not skip: break
                continue
            if header[0]=="hash-threshold": continue
            body = []
            while i<len(lines) and lines[i].strip():
                body.append(lines[i])
                i += 1
            if skip: continue
            if header[0]=="statement":
                try: db.executescript("\n".join(body))
                except sqlite3.Error:
                    if header[1]!="error": raise
            elif start in errors:
                divider = body.index("----")
                query = "\n".join(body[:divider])
                try: result={"rows":db.execute(query).fetchall()}
                except sqlite3.Error as exc: result={"error":str(exc),"code":exc.sqlite_errorname}
                reports.append({"file":filename,"line":start,"query":query,"expected":body[divider+1:],
                                "engine":errors[start],"sqlite":result})
        db.close()
    revision = corpus["pin"]["revision"]
    files = {record["file"] for record in reports}
    report={"sqlite_version":sqlite3.sqlite_version,"corpus_revision":revision,"records":reports,
            "upstream_reference_adapter":upstream(revision, files) if files else []}
    (ROOT/"results/corpus-oracle.json").write_text(json.dumps(report,indent=2)+"\n")
    note = [f"# SQLite replay at `{revision}`", ""]
    for r in reports:
        note.extend([f"**{r['file']}, line {r['line']}.** The pinned query is", "",
                     "```sql", r["query"], "```", "",
                     f"The fixture expects `{r['expected']}`. Python SQLite {sqlite3.sqlite_version} "
                     f"returns `{r['sqlite']}`. The engine reports `{r['engine']}`.", ""])
    if any(r["file"]=="evidence/slt_lang_aggfunc.test" and r["sqlite"].get("error")=="integer overflow" for r in reports):
        note.extend(["The fixture inserts `1<<63` twice and drops the index before evaluating the sum. "
                     "The comment immediately above the inserts identifies integer overflow as the behavior under test.",
                     "", "In the pinned adapter, `sqliteQuery` in `src/slt_sqlite.c` collects values while "
                     "`sqlite3_step` returns `SQLITE_ROW`. An error ends that loop. The adapter discards "
                     "the return from `sqlite3_finalize` and returns success with the values collected so far. "
                     "An overflow before the first result thus verifies against an empty expectation.",
                     "", "The strict runner records the SQL error as a failed record. "
                     "The JSON contains the unmodified adapter's output for the same file. "
                     "Reproduce with `python scripts/corpus_oracle.py`. [Raw replay](corpus-oracle.json)", ""])
    (ROOT/"results/corpus-discrepancy.md").write_text("\n".join(note),encoding="utf-8")
    print(f"Replayed {len(reports)} reported query errors with SQLite")


if __name__=="__main__": main()
