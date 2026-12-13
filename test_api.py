from fastapi.testclient import TestClient
from api import app
from demo import demo


def test_discover_review_and_freeze(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    demo()
    with TestClient(app) as client:
        events = client.get("/episodes?event=gripper_transition").json()
        assert len(events) == 24
        path = "/episodes/" + events[0]["id"] + "/annotations"
        original = client.post("/manifests").json()["version"]
        note = dict(start=5, end=6, label="transition", reviewer="test")
        assert client.post(path, json=note).status_code == 200
        assert client.get(path).json()[-1]["reviewer"] == "test"
        updated = client.post("/manifests").json()["version"]
        assert updated != original
        assert client.get("/manifests/" + original).json()["version"] == original
