"""Read-only catalog check via HTTP or a direct local PostgreSQL connection."""
import argparse
from pathlib import Path
from urllib.error import URLError
from collections import Counter
from urllib.request import urlopen
import json


def api_rows():
    offset = 0
    while True:
        url = f"http://127.0.0.1:8000/episodes?passed=false&limit=500&offset={offset}"
        try:
            with urlopen(url, timeout=30) as response:
                page = json.load(response)
        except URLError as exc:
            raise SystemExit(f"API unavailable ({exc}). Run .\\.venv\\Scripts\\python.exe verify.py --db") from None
        if not page:
            break
        offset += len(page)
        yield from page


def db_rows():
    import psycopg
    config = Path(__file__).with_name(".env").read_text().splitlines()
    password = next(line.split("=", 1)[1] for line in config if line.startswith("DB_PASSWORD="))
    try:
        with psycopg.connect(host="127.0.0.1", port=5432, dbname="robolog",
                             user="postgres", password=password, connect_timeout=4) as db:
            db.read_only = True
            with db.cursor(name="verification") as cur:
                cur.execute("SELECT body FROM episodes WHERE id LIKE 'droid-%'")
                for body, in cur:
                    yield json.loads(body)
    except psycopg.OperationalError as exc:
        raise SystemExit(f"PostgreSQL unavailable. Check docker compose ps postgres. {exc}") from None


def summarize(rows):
    totals = Counter(frames=0, quarantined=0, gripper_transition=0, joint_jump=0)
    seen = set()
    for row in rows:
        key = row["id"]
        if not key.startswith("droid-"):
            continue
        if key in seen:
            raise RuntimeError("Repeated episode during pagination")
        seen.add(key)
        totals["frames"] += row["frames"]
        totals["quarantined"] += bool(row["errors"])
        totals.update(event[0] for event in row["events"])
    print("DROID episodes:", len(seen), dict(totals))
    if not seen:
        raise SystemExit("No DROID episodes returned")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", action="store_true", help="Read PostgreSQL without Uvicorn")
    summarize(db_rows() if parser.parse_args().db else api_rows())
