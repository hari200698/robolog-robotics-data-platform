"""Build a balanced evaluation sample for next-frame gripper transitions."""
import json
import os
import random
from collections import Counter
from pathlib import Path

from fastapi.testclient import TestClient
from api import app
from catalog import digest, encode
from objects import local_store, publish
from replay import DB, FILES, REV

LABEL = "gripper_transition"


def examples(item):
    # The target is the crossing between frame t-1 and frame t.
    targets = {end for name, start, end in item["events"] if name == LABEL}
    blocked = set()
    reviewed = {}
    for note in item["history"]:
        if note["label"] == LABEL and note["end"] == note["start"] + 1:
            reviewed[note["end"]] = note["status"]
    for t, status in reviewed.items():
        if status == "verified":
            targets.add(t)
        else:
            blocked.add(t)
            targets.discard(t)
    positives = sorted(t for t in targets if t >= 15)
    excluded = targets | blocked
    candidates = [t for t in range(15, item["frames"]) if t not in excluded]
    # Pair each positive with a distinct negative from the same demonstration.
    random.Random(item["id"]).shuffle(candidates)
    for positive, negative in zip(positives, candidates):
        for t, y in [(positive, 1), (negative, 0)]:
            yield dict(episode=item["id"], first=t-15, last=t-1, target=t, label=y,
                       origin="review" if t in reviewed else "rule-v1")


def freeze():
    with TestClient(app) as client:
        candidates = client.get("/episodes", params={"event":LABEL, "limit":1}).raise_for_status().json()
        if not candidates:
            raise ValueError("Run replay.py first")
        item = candidates[0]
        _, start, end = next(e for e in item["events"] if e[0] == LABEL)
        route = f"/episodes/{item['id']}/annotations"
        if not client.get(route).raise_for_status().json():
            client.post(route, json=dict(start=start, end=end, label=LABEL,
                                        reviewer="rule-v1", status="pending")).raise_for_status()
        version = client.post("/manifests", params={"min_frames":16}).raise_for_status().json()["version"]
        snapshot = client.get("/manifests/" + version).raise_for_status().json()
        if snapshot.pop("version") != version or digest(snapshot) != version:
            raise ValueError("Snapshot digest mismatch")
        return version, snapshot


def export(client, bucket="robolog"):
    import sqlite3
    if not Path(DB).is_file():
        raise ValueError("Run replay.py before exporting")
    with sqlite3.connect(DB) as db:
        expected = json.loads(Path("benchmark.json").read_text())
        if db.execute("SELECT count(*) FROM episodes").fetchone()[0] != expected["episodes"]:
            raise ValueError("Incomplete replay catalog")
    version, snapshot = freeze()
    raw = {p.as_posix(): publish(client, p, bucket) for p in FILES}
    directory = Path("runs/releases") / version
    directory.mkdir(parents=True, exist_ok=True)
    ids = {"train": set(), "validation": set()}
    counts = Counter()
    artifacts = {}
    for split in ids:
        path = directory / (split + ".jsonl")
        with path.open("w", encoding="utf-8", newline="\n") as f:
            for item in snapshot["episodes"]:
                if item["split"] != split:
                    continue
                if item["errors"] or not item["id"].startswith("droid-"+REV+"-"):
                    raise ValueError("Ineligible episode")
                sources = [raw[s["uri"]] for s in item["sources"]]
                if any(u.rsplit("/",1)[1] != s["sha256"] for u,s in zip(sources,item["sources"])):
                    raise ValueError("Raw shard changed since ingestion")
                for row in examples(item):
                    f.write(encode(dict(row, sources=sources))+"\n")
                    ids[split].add(item["id"])
                    counts[split+"_"+str(row["label"])] += 1
        counts[split+"_episodes"] = len(ids[split])
        artifacts[split] = publish(client, path, bucket)
    if not all(ids.values()) or ids["train"] & ids["validation"]:
        raise ValueError("Empty split or episode overlap")
    metadata = directory / "snapshot.json"
    metadata.write_bytes(encode(snapshot).encode())
    artifacts["snapshot"] = publish(client, metadata, bucket)
    report = dict(revision=REV, version=version, counts=dict(counts), artifacts=artifacts,
                  raw_files=len(raw), overlap=0, policy="paired-next-frame-v1")
    index = directory / "release.json"
    index.write_bytes(encode(report).encode())
    report["index"] = publish(client, index, bucket)
    print(json.dumps(report, indent=2))
    Path("runs/latest.json").write_text(json.dumps(report, indent=2))


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", help="Explicit external S3 bucket, otherwise use loopback storage")
    args = parser.parse_args()
    os.environ.pop("DATABASE_URL", None)
    os.environ["ROBOLOG_DB"] = DB
    if args.bucket:
        import boto3
        export(boto3.client("s3", endpoint_url=os.getenv("S3_ENDPOINT")), args.bucket)
    else:
        with local_store() as client:
            export(client)
