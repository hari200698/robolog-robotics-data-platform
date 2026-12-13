"""Start the review API against the isolated ten-shard replay."""
import os
from pathlib import Path
import uvicorn
from replay import DB

if __name__ == "__main__":
    if not Path(DB).is_file():
        raise SystemExit("Run replay.py first")
    os.environ.pop("DATABASE_URL", None)
    os.environ["ROBOLOG_DB"] = DB
    uvicorn.run("api:app", host="127.0.0.1", port=8001)
