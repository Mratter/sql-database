"""Install pinned test tools in the ignored vendor directory on Windows."""
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import sys
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[1]
VENDOR = ROOT / "vendor"


def archive(name, url, digest, exe, keep):
    if (VENDOR / exe).is_file():
        return
    path = VENDOR / name
    if not path.exists() or hashlib.file_digest(path.open("rb"), "sha256").hexdigest() != digest:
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
    if not (VENDOR / "node_modules/pg/package.json").exists():
        subprocess.run(["npm.cmd", "install", "--prefix", str(VENDOR), "--no-audit", "--no-fund",
                        "--ignore-scripts", "pg@8.23.1"], check=True, env=env)


if __name__ == "__main__":
    toolchain()
    drivers()
    psql()

