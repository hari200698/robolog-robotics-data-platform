"""Import a bounded selection of DROID v3 telemetry files."""
import argparse
import hashlib
import os
import json
import time
from collections import Counter
from pathlib import Path
from catalog import Catalog, inspect_episode

def summarize(pair):
    episode, values = pair
    rows=list(values)
    sources=sorted(set(r.pop("_file") for r in rows))
    return episode,inspect_episode(rows),sources

def process(paths, sources, revision, benchmark, size):
    from pyspark.sql import SparkSession
    started=time.perf_counter()
    spark=SparkSession.builder.appName("RoboLog").getOrCreate()
    db=Catalog()
    try:
        process_data(spark, db, paths, sources, revision, benchmark, size, started)
    finally:
        spark.stop()
        db.db.close()

def main():
    from huggingface_hub import HfApi,hf_hub_download
    parser=argparse.ArgumentParser()
    parser.add_argument("--files",type=int,default=1)
    parser.add_argument("--revision",default="main")
    parser.add_argument("--benchmark",action="store_true")
    args=parser.parse_args()
    if args.files<1: parser.error("Select at least one file")
    repo="lerobot/droid_1.0.1"
    info=HfApi().dataset_info(repo,revision=args.revision,files_metadata=True)
    files=sorted([s for s in info.siblings if s.rfilename.startswith("data/") and
                  s.rfilename.endswith(".parquet")],key=lambda s:s.rfilename)[:args.files]
    if not files: raise ValueError("No telemetry files")
    if len(files)!=args.files: raise ValueError("Requested more shards than available")
    sources={}
    size=0
    paths=[]
    client=None
    if os.getenv("S3_ENDPOINT"):
        import boto3
        client=boto3.client("s3",endpoint_url=os.environ["S3_ENDPOINT"],region_name="us-east-1")
        if "robolog" not in [b["Name"] for b in client.list_buckets()["Buckets"]]:
            client.create_bucket(Bucket="robolog")
    for entry in files:
        key=entry.rfilename
        path=Path(hf_hub_download(repo,key,repo_type="dataset",revision=info.sha,
                                  local_dir=f"runs/{info.sha}")).absolute()
        with path.open("rb") as stream:
            sha=hashlib.file_digest(stream,"sha256").hexdigest()
        if entry.lfs and sha!=entry.lfs.sha256: raise ValueError(f"Checksum mismatch {key}")
        uri=path.as_uri()
        if client:
            obj=info.sha+"/"+key
            client.upload_file(str(path),"robolog",obj)
            uri="s3://robolog/"+obj
        sources[key]={"uri":uri,"sha256":sha}
        paths.append(path.as_uri())
        size+=path.stat().st_size
    process(paths,sources,info.sha,args.benchmark,size)

def process_data(spark,db,paths,sources,revision,benchmark,size,started):
    from pyspark.sql import functions as F
    fields=["episode_index","frame_index","timestamp","task_index",
            "observation.state.joint_position","observation.state.gripper_position"]
    data=spark.read.parquet(*paths).select(*[F.col("`"+x+"`") for x in fields],
        F.regexp_extract(F.input_file_name(),r"(data/chunk-[0-9]+/file-[0-9]+.parquet)$",1).alias("_file"))
    if benchmark:
        expected=data.agg(F.count("*"),F.countDistinct("episode_index")).first()
    grouped=data.rdd.map(lambda r:(r.episode_index,r.asDict())).groupByKey().map(summarize)
    counts=[0,0]
    for episode,report,keys in grouped.toLocalIterator():
        db.add(f"droid-{revision}-{episode}",report,[sources[k] for k in keys])
        counts[bool(report["errors"])]+=1
    print("Passed, quarantined:",counts,"revision:",revision)
    if benchmark:
        elapsed=time.perf_counter()-started
        totals=Counter(episodes=0,frames=0,quarantined=0,gripper_transition=0,joint_jump=0)
        for (body,) in db.run("SELECT body FROM episodes WHERE id LIKE ?",(f"droid-{revision}-%",)):
            item=json.loads(body)
            totals["episodes"]+=1
            totals["frames"]+=item["frames"]
            totals["quarantined"]+=bool(item["errors"])
            totals.update(e[0] for e in item["events"])
        if (totals["frames"],totals["episodes"])!=tuple(expected) or totals["quarantined"]!=counts[1]:
            raise ValueError(f"Catalog mismatch: {totals}, source: {expected}")
        result=dict(totals,revision=revision,files=len(paths),bytes=size,
                    spark_master=spark.sparkContext.master,
                    processing_seconds=round(elapsed,2),frames_per_second=round(expected[0]/elapsed,1))
        output=Path("runs")/f"benchmark-{len(paths)}-{time.time_ns()}.json"
        output.write_text(json.dumps(result,indent=2))
        print(result,output,flush=True)

if __name__=="__main__":
    main()
