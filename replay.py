"""Replay the ten pinned benchmark files without any network downloads."""
import hashlib
import json
import os
import sys
from pathlib import Path
from ingest import process

REV = json.loads(Path("benchmark.json").read_text())["revision"]
ROOT = Path("runs") / REV
FILES = [ROOT / f"data/chunk-000/file-{i:03d}.parquet" for i in range(10)]
DB = "runs/replay.db"

def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()

if __name__ == "__main__":
    os.environ.pop("DATABASE_URL", None)
    os.environ.update(ROBOLOG_DB=DB, PYSPARK_PYTHON=sys.executable, SPARK_LOCAL_IP="127.0.0.1")
    sources = {p.relative_to(ROOT).as_posix(): {"uri": p.as_posix(), "sha256": sha(p)} for p in FILES}
    process([p.resolve().as_uri() for p in FILES], sources, REV, True,
            sum(p.stat().st_size for p in FILES))
