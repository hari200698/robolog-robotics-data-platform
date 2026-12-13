"""Cross-check the local release against its frozen catalog and CSVs."""
import csv
import json
import math
from pathlib import Path
from replay import sha


def check(condition, message):
    if not condition:
        raise ValueError(message)


def audit():
    report = json.loads(Path("runs/latest.json").read_text())
    root = Path("runs/releases") / report["version"]
    snapshot = json.loads((root / "snapshot.json").read_text())
    episodes = {int(e["id"].split("-")[-1]): e for e in snapshot["episodes"]}
    splits = {}
    for name, file in [("index","release.json"),("snapshot","snapshot.json"),
                       ("train","train.jsonl"),("validation","validation.jsonl")]:
        uri = report["index"] if name == "index" else report["artifacts"][name]
        check(sha(root / file) == uri.split("/")[-1], "Digest mismatch: "+file)
    for split in ("train", "validation"):
        labels = {}
        with (root / (split+".jsonl")).open() as stream:
            for line in stream:
                item = json.loads(line)
                key = int(item["episode"].split("-")[-1]), item["target"]
                source = episodes[key[0]]
                check(key not in labels and source["split"] == split and not source["errors"],
                      "Duplicate, wrong split or quarantine")
                check(0 <= item["first"] == key[1]-15 and item["last"] == key[1]-1
                      and key[1] < source["frames"], "Invalid frame range")
                labels[key] = item["label"]
        splits[split] = {k[0] for k in labels}
        check(len(splits[split]) == report["counts"][split+"_episodes"], "Episode count mismatch")
        for y in (0,1):
            check(list(labels.values()).count(y) == report["counts"][split+"_"+str(y)], "Label count mismatch")
        print(split, len(labels), "examples from", len(splits[split]), "episodes")
        with (root / (split+".csv")).open() as stream:
            reader = csv.reader(stream)
            check(len(next(reader)) == 13, "Invalid header")
            for row in reader:
                check(len(row) == 13 and all(math.isfinite(float(x)) for x in row), "Invalid feature")
                check(labels.pop((int(row[0]),int(row[1])),None) == int(row[2]), "CSV label mismatch")
        check(not labels, "Missing CSV examples")
    check(not splits["train"] & splits["validation"], "Episode leakage")
    print("Release audit passed")


if __name__ == "__main__":
    audit()
