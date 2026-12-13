import hashlib
import pytest
from botocore.exceptions import ClientError
from curate import examples
from objects import local_store, publish


def episode():
    return {"id":"sample", "frames":50, "history":[],
            "events":[["gripper_transition",14,15],["gripper_transition",24,25]]}


def test_balanced_causal_windows():
    rows = list(examples(episode()))
    assert rows == list(examples(episode()))
    assert [r["label"] for r in rows] == [1,0,1,0]
    for row in rows:
        assert 0 <= row["first"] == row["last"] - 14
        assert row["last"] < row["target"] < 50
        assert row["label"] == int(row["target"] in {15,25})


def test_review_precedence():
    item = episode()
    note = dict(start=14,end=15,label="gripper_transition")
    for status in ("pending","rejected","verified"):
        item["history"].append(dict(note,status=status))
        selected = [r for r in examples(item) if r["target"] == 15]
        assert bool(selected) == (status == "verified")
    assert selected[0]["origin"] == "review"


def test_s3_round_trip(tmp_path):
    p = tmp_path/"payload"
    p.write_bytes(b"robotics")
    key = hashlib.sha256(p.read_bytes()).hexdigest()
    with local_store(tmp_path/"store") as client:
        for _ in range(2):
            assert publish(client,p) == "s3://robolog/"+key
        with pytest.raises(ClientError):
            client.put_object(Bucket="robolog", Key=key, Body=b"modified")
        assert (tmp_path/"store"/key).read_bytes() == p.read_bytes()
