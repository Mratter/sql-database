"""Fetch SQLite's sqllogictest tests. Run from the project root."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import urllib.request
import zipfile

VENDOR = Path("vendor").resolve()
PIN = Path(__file__).with_name("corpus.json")
FOSSIL_URL = "https://fossil-scm.org/home/uv/fossil-w64-2.28.zip"
FOSSIL_ZIP = "51283885e86aee10c5e9a8936d852f94d7391db5daf590faf1de4bae9eac7dae"
FOSSIL_EXE = "4a7886f3a49429b6f802e5ac89a3adf349f910cbe6376c5cb120bf4a958eb0fe"


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def tree_hash(root):
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*.test"), key=lambda p: p.relative_to(root).as_posix()):
        digest.update(path.relative_to(root).as_posix().encode() + b"\0")
        digest.update(bytes.fromhex(sha(path)))
    return digest.hexdigest()


def fetch():
    pin = json.loads(PIN.read_text())
    root = VENDOR / "corpus"
    if root.is_dir():
        if tree_hash(root / "test") != pin["tree_sha256"]:
            raise RuntimeError("cached test files differ from pin; move vendor/corpus aside and rerun")
        return

    VENDOR.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=VENDOR) as temp:
        tmp = Path(temp)
        tool = VENDOR / "fossil.exe"
        if not tool.is_file() or sha(tool) != FOSSIL_EXE:
            archive = tmp / "fossil.zip"
            urllib.request.urlretrieve(FOSSIL_URL, archive)
            if sha(archive) != FOSSIL_ZIP:
                raise RuntimeError("Fossil download hash mismatch")
            with zipfile.ZipFile(archive) as z:
                z.extract("fossil.exe", tmp)
            if sha(tmp / "fossil.exe") != FOSSIL_EXE:
                raise RuntimeError("Fossil executable hash mismatch")
            os.replace(tmp / "fossil.exe", tool)

        env = dict(os.environ, FOSSIL_HOME=str(VENDOR))
        repo = VENDOR / "corpus.fossil"
        if not repo.exists():
            subprocess.run([tool, "clone", "--no-open", pin["source"], tmp / "repo"],
                           env=env, check=True, stdout=subprocess.DEVNULL)
            os.replace(tmp / "repo", repo)
        archive = tmp / "tests.tgz"
        subprocess.run([tool, "tarball", pin["revision"], archive, "--include", "test/*.test",
                        "--name", "corpus", "-R", repo], env=env, check=True)
        with tarfile.open(archive) as tar:
            tar.extractall(tmp, filter="data")
        if tree_hash(tmp / "corpus/test") != pin["tree_sha256"]:
            raise RuntimeError("exported tests do not match pinned hash")
        (tmp / "corpus").rename(root)


if __name__ == "__main__":
    fetch()
