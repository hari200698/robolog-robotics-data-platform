import json
from pathlib import Path
from catalog import Catalog, digest, inspect_episode

def sample(n):
    return [{"episode_index":n,"task_index":n%2,"frame_index":i,"timestamp":i/15,
             "observation.state.joint_position":[i/100]*7,
             "observation.state.gripper_position":[float(i>=6)]}
            for i in range(15) if not (n%5==0 and i==3)]

def demo():
    db=Catalog()
    for n in range(30):
        rows=sample(n)
        db.add(f"demo-{n}",inspect_episode(rows),[{"uri":f"synthetic://{n}","sha256":digest(rows)}])
    if not db.history("demo-1"):
        db.review("demo-1",5,6,"gripper_transition","demo")
    manifest=db.build(event="gripper_transition")
    Path("runs").mkdir(exist_ok=True)
    Path("runs/demo.json").write_text(json.dumps(manifest,indent=2))
    print("Synthetic episodes: 30 | eligible:",len(manifest["episodes"]),"| version:",manifest["version"])
    db.db.close()

if __name__=="__main__":
    demo()
