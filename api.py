import json
from itertools import islice
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel
from catalog import Catalog

app=FastAPI(title="RoboLog")

class Review(BaseModel):
    start:int
    end:int
    label:str
    reviewer:str
    status:str="pending"

@app.get("/episodes")
def episodes(task:str|None=None,event:str|None=None,passed:bool=True,
             min_frames:int=1,limit:int=Query(50,ge=1,le=500),offset:int=Query(0,ge=0)):
    db=Catalog()
    try: return list(islice(db.search(task,event,passed,min_frames),offset,offset+limit))
    finally: db.db.close()

@app.get("/episodes/{key}/annotations")
def history(key:str):
    db=Catalog()
    try: return db.history(key)
    finally: db.db.close()

@app.post("/episodes/{key}/annotations")
def annotate(key:str,review:Review):
    db=Catalog()
    try: return db.review(key,**review.model_dump())
    except ValueError as exc: raise HTTPException(422,str(exc)) from exc
    finally: db.db.close()

@app.post("/manifests")
def build(task:str|None=None,event:str|None=None,min_frames:int=1):
    db=Catalog()
    try:
        result=db.build(task,event,min_frames)
        return {"version":result["version"],"episodes":len(result["episodes"])}
    finally: db.db.close()

@app.get("/manifests/{version}")
def snapshot(version:str):
    db=Catalog()
    try:
        row=db.run("SELECT body FROM snapshots WHERE version=?",(version,)).fetchone()
        if not row: raise HTTPException(404,"Unknown manifest")
        return dict(json.loads(row[0]),version=version)
    finally: db.db.close()
