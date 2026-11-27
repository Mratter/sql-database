"""Install pinned test tools in the ignored vendor directory on Windows."""
import concurrent.futures
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[1]
VENDOR = ROOT / "vendor"


def download(url,path):
    # EDB can close a large transfer partway through. Check each range before appending it.
    with urllib.request.urlopen(urllib.request.Request(url,method="HEAD"),timeout=45) as r:
        size=int(r.headers["Content-Length"])
    start=path.stat().st_size if path.exists() else 0
    if start>=size:
        start=0
    chunk=4*1024*1024
    def part(offset):
        end=min(size,offset+chunk)-1
        req=urllib.request.Request(url,headers={"Range":f"bytes={offset}-{end}"})
        for attempt in range(4):
            try:
                with urllib.request.urlopen(req,timeout=90) as reply:
                    if reply.headers.get("Content-Range")!=f"bytes {offset}-{end}/{size}":
                        raise OSError("server returned the wrong archive range")
                    data=reply.read()
                    if len(data)!=end-offset+1:
                        raise OSError("short download")
                    return data
            except OSError:
                if attempt==3:
                    raise
    with path.open("ab" if start else "wb") as out, concurrent.futures.ThreadPoolExecutor(max_workers=3) as workers:
        for data in workers.map(part,range(start,size,chunk)):
            out.write(data)
            out.flush()


def archive(name, url, digest, exe, keep):
    if (VENDOR / exe).is_file():
        return
    path = VENDOR / name
    def checksum():
        with path.open("rb") as archive_file:
            return hashlib.file_digest(archive_file,"sha256").hexdigest()
    if not path.exists() or checksum()!=digest:
        if name=="postgres.zip":
            download(url,path)
        else:
            with urllib.request.urlopen(url, timeout=120) as source, path.open("wb") as out:
                shutil.copyfileobj(source, out)
    with path.open("rb") as src:
        assert hashlib.file_digest(src, "sha256").hexdigest() == digest, name
    with zipfile.ZipFile(path) as z:
        for member in z.infolist():
            if keep(member.filename):
                if name == "go.zip":
                    dest = VENDOR / "go" / member.filename.split("/", 2)[2]
                    if member.is_dir():
                        continue
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    with z.open(member) as source, dest.open("wb") as out:
                        shutil.copyfileobj(source, out)
                else:
                    z.extract(member, VENDOR)


def toolchain():
    archive("go.zip", "https://proxy.golang.org/golang.org/toolchain/@v/v0.0.1-go1.25.3.windows-amd64.zip",
            "7db4949e335b86216ab8fd899aaa44ea98cf1d04dd05d17b37d371a98e7f3fb5",
            "go/bin/go.exe", lambda name: name.startswith("golang.org/toolchain@v0.0.1-go1.25.3.windows-amd64/"))


def elle():
    runtime = "jdk-21.0.13.1+2"
    if not (VENDOR/runtime/"bin/java.exe").is_file():
        url = "https://github.com/adoptium/temurin21-binaries/releases/download/jdk-21.0.13.1%2B2/OpenJDK21U-jdk_x64_windows_hotspot_21.0.13.1_2.zip"
        with tempfile.TemporaryDirectory(dir=VENDOR) as staging:
            package = Path(staging)/"temurin.zip"
            urllib.request.urlretrieve(url, package)
            with package.open("rb") as source:
                if hashlib.file_digest(source, "sha256").hexdigest() != "bbebea1469996b276683c9299c227b294f85c847039c82633218186a4ad4fbf2":
                    raise RuntimeError("unexpected Temurin archive digest")
            with zipfile.ZipFile(package) as z:
                z.extractall(staging)
            try:
                (Path(staging)/runtime).rename(VENDOR/runtime)
            except FileExistsError:
                if not (VENDOR/runtime/"bin/java.exe").is_file(): raise
    archive("elle-cli-bin-0.1.11.zip",
            "https://github.com/ligurio/elle-cli/releases/download/0.1.11/elle-cli-bin-0.1.11.zip",
            "9d3c72eaf3ccc4d0c7dc1da710264dee01f03af58c9fa177fec3f78ff5af1779",
            "target/elle-cli-0.1.11-standalone.jar", lambda name: name.endswith(".jar"))


def psql():
    archive("postgres.zip", "https://get.enterprisedb.com/postgresql/postgresql-17.12-2-windows-x64-binaries.zip",
            "520c8c6f19abb3b31fa83ec5e486e2f769eedd7593d94e60a7cda8a5bfb4df91",
            "pgsql/bin/psql.exe", lambda name: name.startswith("pgsql/bin/") and
            (name.endswith(".dll") or name.endswith("/psql.exe")))


def drivers():
    py = VENDOR / "drivers"
    env = {**os.environ, "TMP": str(VENDOR / "tmp"), "TEMP": str(VENDOR / "tmp"),
           "npm_config_cache": str(VENDOR / "npm-cache")}
    (VENDOR / "tmp").mkdir(exist_ok=True)
    if not (py / "psycopg-3.3.9.dist-info").exists():
        subprocess.run([sys.executable, "-m", "pip", "install", "--no-compile", "--no-cache-dir", "--disable-pip-version-check",
                        "--target", str(py), "psycopg[binary]==3.3.9"], check=True, env=env)
    if not (VENDOR/"duckdb/duckdb-1.4.3.dist-info").exists():
        subprocess.run([sys.executable,"-m","pip","install","--no-compile","--no-cache-dir","--disable-pip-version-check",
                        "--target",str(VENDOR/"duckdb"),"duckdb==1.4.3"],check=True,env=env)
    npm_version=VENDOR/"node_modules/pg/package.json"
    if not npm_version.exists() or json.loads(npm_version.read_text())["version"]!="8.23.1":
        for name in ("package.json","package-lock.json"):
            shutil.copyfile(ROOT/"scripts/node"/name,VENDOR/name)
        subprocess.run(["npm.cmd", "ci", "--prefix", str(VENDOR), "--no-audit", "--no-fund",
                        "--ignore-scripts"], check=True, env=env)


if __name__ == "__main__":
    toolchain()
    elle()
    drivers()
    psql()

