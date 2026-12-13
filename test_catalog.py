import pytest
from catalog import Catalog, inspect_episode
from demo import sample
from ingest import summarize

@pytest.fixture
def db(tmp_path,monkeypatch):
    monkeypatch.delenv("DATABASE_URL",raising=False)
    c=Catalog(tmp_path/"test.db")
    for i in range(10):
        c.add(str(i),inspect_episode(sample(i)),[])
    yield c
    c.db.close()

def test_selection(db):
    assert len(list(db.search()))==8
    assert len(list(db.search("1","gripper_transition")))==4
    assert not list(db.search(min_frames=16))

def test_repeat(db):
    before=db.build()
    db.add("1",inspect_episode(sample(1)),[])
    assert before==db.build()
    with pytest.raises(ValueError): db.add("1",{},[])

def test_review(db):
    a=db.build()
    db.review("1",5,6,"transition","tester")
    b=db.build()
    assert a["version"]!=b["version"]
    assert [x["split"] for x in a["episodes"]]==[x["split"] for x in b["episodes"]]
    assert db.run("SELECT count(*) FROM snapshots").fetchone()[0]==2

@pytest.mark.parametrize("key,start,end",[("0",0,1),("1",-1,1),("1",1,15),("unknown",1,2)])
def test_block(db,key,start,end):
    with pytest.raises(ValueError): db.review(key,start,end,"x","test")

def test_quality():
    rows=sample(1)
    rows[1]["timestamp"]=9
    rows[4]["observation.state.joint_position"][1]=float("nan")
    result=inspect_episode(rows+[rows[-1]])
    assert {"timing","duplicate_frame","invalid_sensor"}<=set(result["errors"])

def test_group():
    rows=[dict(r,_file=str(i%2)) for i,r in enumerate(sample(1))]
    assert summarize((1,reversed(rows)))==(1,inspect_episode(sample(1)),["0","1"])
