"""Materialize numeric examples from a local release, without target-frame inputs."""
import csv
import json
import os
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, Window
from replay import sha


def resolve(uri):
    key = uri.split("/")[-1]
    if len(key) != 64 or any(c not in "0123456789abcdef" for c in key):
        raise ValueError("Invalid object key")
    p = Path("runs/objects") / key
    if sha(p) != key:
        raise ValueError("Object checksum mismatch")
    return p.resolve().as_uri()


def build(spark):
    release = json.loads(Path("runs/latest.json").read_text())
    parts = []
    for split in ("train", "validation"):
        part = spark.read.json(resolve(release["artifacts"][split])).withColumn("split", F.lit(split))
        parts.append(part)
    labels = parts[0].unionByName(parts[1]).cache()
    objects = labels.select(F.explode("sources")).distinct().collect()
    paths = [resolve(row[0]) for row in objects]
    frames = spark.read.parquet(*paths).select(
        F.col("episode_index").alias("id"), F.col("frame_index").alias("idx"),
        F.col("`observation.state.gripper_position`").alias("grip"),
        F.col("`observation.state.joint_position`").alias("joints"))
    labels = labels.withColumn("id", F.substring_index("episode", "-", -1).cast("long"))
    # Window ends at t-1. The row at t is never used to construct features.
    w = Window.partitionBy("id").orderBy("idx").rowsBetween(-14, 0)
    stats = frames.select("id", F.col("idx").alias("last"), "grip", "joints",
                          F.avg("grip").over(w).alias("mean_grip"),
                          F.stddev_pop("grip").over(w).alias("std_grip"),
                          F.count("*").over(w).alias("n"))
    data = stats.join(F.broadcast(labels), ["id","last"]).select(
        "id","target","label","split","grip","mean_grip","std_grip",
        *[F.col("joints")[i].alias(f"joint_{i}") for i in range(7)],"n","last")
    destination = Path("runs/releases") / release["version"]
    counts = {"train":0, "validation":0}
    seen = {}
    with (destination/"train.csv.tmp").open("w",newline="") as a, (destination/"validation.csv.tmp").open("w",newline="") as b:
        writers = {"train":csv.writer(a), "validation":csv.writer(b)}
        for writer in writers.values():
            writer.writerow(data.columns[:3]+data.columns[4:-2])
        for row in data.toLocalIterator():
            if row.n != 15 or row.last != row.target-1 or seen.setdefault(row.id,row.split) != row.split:
                raise ValueError("Invalid feature window or split overlap")
            writers[row.split].writerow(row[:3]+row[4:-2])
            counts[row.split] += 1
    for split, total in counts.items():
        if total != sum(release["counts"][split+"_"+k] for k in ("0","1")):
            raise ValueError("Feature count mismatch")
    for split in counts:
        (destination/(split+".csv.tmp")).replace(destination/(split+".csv"))
    print("Verified feature rows:", counts)


if __name__ == "__main__":
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    spark = SparkSession.builder.appName("RoboLog features").config("spark.sql.shuffle.partitions","16").getOrCreate()
    try:
        build(spark)
    finally:
        spark.stop()
