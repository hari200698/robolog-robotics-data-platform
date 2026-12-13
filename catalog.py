"""Episode validation and append-only dataset curation."""
import hashlib
import json
import math
import os
import sqlite3
from pathlib import Path

def encode(value):
    return json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":"))

def digest(value):
    return hashlib.sha256(encode(value).encode()).hexdigest()

def inspect_episode(rows, fps=15):
    rows = sorted(rows, key=lambda r: r["frame_index"])
    errors, events = set(), []
    prev = None
    for row in rows:
        i, t = row["frame_index"], row["timestamp"]
        joints = row["observation.state.joint_position"]
        g = row["observation.state.gripper_position"]
        g = g[0] if isinstance(g, (list, tuple)) and len(g)==1 else g
        if not isinstance(joints,(list,tuple)) or len(joints)!=7 or any(
            not isinstance(x,(float,int)) or not math.isfinite(x) for x in [t,g,*joints]
        ):
            errors.add("invalid_sensor")
            prev = None
            continue
        if prev:
            j, s, h, last = prev
            if i==j:
                errors.add("duplicate_frame")
            elif i!=j+1:
                errors.add("missing_frame")
            if abs(t-s-1/fps)>0.5/fps:
                errors.add("timing")
            if (g>=0.5)!=(h>=0.5):
                events.append(["gripper_transition",j,i])
            if max(abs(a-b) for a,b in zip(joints,last))>0.3:
                events.append(["joint_jump",j,i])
        elif i!=0:
            errors.add("incomplete_start")
        prev = i,t,g,joints
    if len(rows)<2:
        errors.add("too_short")
    return dict(frames=len(rows),task=str(rows[0]["task_index"]),
                errors=sorted(errors),events=events if not errors else [])

class Catalog:
    def __init__(self, path=None):
        path = path or os.getenv("ROBOLOG_DB","runs/catalog.db")
        self.pg = os.getenv("DATABASE_URL")
        if self.pg:
            import psycopg
            self.db = psycopg.connect(self.pg, autocommit=True)
        else:
            Path(path).parent.mkdir(exist_ok=True, parents=True)
            self.db = sqlite3.connect(path, isolation_level=None)
        self.run("CREATE TABLE IF NOT EXISTS episodes(id TEXT PRIMARY KEY, body TEXT NOT NULL)")
        self.run("CREATE TABLE IF NOT EXISTS reviews(id TEXT REFERENCES episodes(id), rev INT, body TEXT, PRIMARY KEY(id,rev))")
        self.run("CREATE TABLE IF NOT EXISTS snapshots(version TEXT PRIMARY KEY, body TEXT NOT NULL)")

    def run(self, sql, args=()):
        return self.db.execute(sql.replace("?","%s") if self.pg else sql,args)

    def add(self, key, report, sources):
        body = encode(dict(report,id=key,sources=sources))
        self.run("INSERT INTO episodes VALUES (?,?) ON CONFLICT DO NOTHING",(key,body))
        if self.run("SELECT body FROM episodes WHERE id=?",(key,)).fetchone()[0]!=body:
            raise ValueError("Episode changed. Use a new source revision.")

    def search(self, task=None, event=None, passed=True, min_frames=1):
        for (body,) in self.run("SELECT body FROM episodes ORDER BY id"):
            item=json.loads(body)
            if passed and item["errors"]: continue
            if task is not None and item["task"]!=task: continue
            if event and not any(e[0]==event for e in item["events"]): continue
            if item["frames"]>=min_frames: yield item

    def history(self,key):
        return [json.loads(r[0]) for r in self.run("SELECT body FROM reviews WHERE id=? ORDER BY rev",(key,))]

    def review(self,key,start,end,label,reviewer,status="verified"):
        row=self.run("SELECT body FROM episodes WHERE id=?",(key,)).fetchone()
        if not row or not label.strip() or not reviewer.strip() or status not in ("verified","rejected","pending"):
            raise ValueError("Invalid episode or review")
        item=json.loads(row[0])
        if item["errors"] or not 0<=start<=end<item["frames"]:
            raise ValueError("Unavailable frame range")
        revision=len(self.history(key))+1
        note=dict(start=start,end=end,label=label,reviewer=reviewer,status=status,revision=revision)
        inserted=self.run("INSERT INTO reviews VALUES (?,?,?) ON CONFLICT DO NOTHING",(key,revision,encode(note)))
        if not inserted.rowcount: raise ValueError("Concurrent review. Retry.")
        return note

    def build(self,task=None,event=None,min_frames=1):
        entries=[]
        for item in self.search(task,event,True,min_frames):
            bucket=int(digest(item["id"])[:8],16)%100
            entries.append(dict(item,split="train" if bucket<80 else "validation",
                                history=self.history(item["id"])))
        data=dict(criteria=dict(task=task,event=event,min_frames=min_frames),episodes=entries)
        version=digest(data)
        self.run("INSERT INTO snapshots VALUES (?,?) ON CONFLICT DO NOTHING",(version,encode(data)))
        return dict(data,version=version)
