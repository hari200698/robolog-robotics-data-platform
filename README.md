# RoboLog

**From robotic arm telemetry to reproducible ML datasets.** RoboLog turns Parquet recordings into searchable episode summaries, candidate gripper events and versioned training examples. The example task predicts whether a gripper crosses a position threshold on the next frame.

[Benchmark](benchmark.json) · [Release metadata](release-example.json) · [Dataset source](https://huggingface.co/datasets/lerobot/droid_1.0.1) · [Tests](.github/workflows/tests.yml)

## Results from ten real DROID shards

| Measurement | Observed result |
| --- | ---: |
| Input | 1,044,011,197 bytes across 10 Parquet files |
| Frame observations | 3,228,251 |
| Episodes cataloged | 11,257 |
| Passed / quarantined | 11,254 / 3 |
| Candidate gripper transitions | 28,617 |
| Local Spark processing time | 77.13 s |
| Local processing throughput | 41,853 frames/s |

The original Windows benchmark used Spark local[*] and PostgreSQL. Timing includes Spark startup, source counts, processing and catalog writes. It excludes network transfer, file hashing, final reconciliation and shutdown. This is one local run. A second run with four local Spark threads and SQLite matched the source counts, exclusions and event totals.

Episodes 8070, 9099 and 10183 each had a single frame in the sample. A transition needs two observations. RoboLog keeps these episodes searchable for investigation and excludes them from ML releases. The sample alone cannot establish why the recordings were short.

## Architecture

```mermaid
flowchart TD
    A[DROID Parquet] --> B[PySpark validation and event extraction]
    B --> C[(Episode catalog)]
    B --> D[Quarantine reasons]
    D --> C
    C <--> E[FastAPI search and review]
    E --> F[Versioned snapshot]
    F --> G[Episode split and window selection]
    A --> H[SHA-256 object storage]
    G --> H
    H --> I[Spark feature windows]
    I --> J[Training and validation CSVs]
    J --> K[Release audit]
```

PostgreSQL serves the integration benchmark. The portable replay uses its own SQLite database to preserve existing annotations and benchmark tables. The two catalogs do not synchronize. Metadata searches currently scan summaries. Large deployments would need indexed filters and bounded snapshot generation.

## What was exported

| Split | Episodes | Transition | No transition | Total |
| --- | ---: | ---: | ---: | ---: |
| Train | 7,402 | 23,195 | 23,195 | 46,390 |
| Validation | 1,755 | 5,400 | 5,400 | 10,800 |

The splits share **zero episode IDs**. A SHA-256 hash of the revision-qualified episode ID assigns the entire demonstration to one split. Repeating the export on unchanged inputs produced identical release metadata and artifact hashes.

- At 15 Hz, each example uses the preceding 15 frames. For target frame 72, inputs stop at 71. A crossing of 0.5 in either direction between 71 and 72 produces a positive label.
- Each positive is paired with a distinct non-transition from the same episode. Early events without a full history, unresolved annotations and events without a matching control are excluded. Episodes without pairs contribute no examples. Balanced sampling changes class prevalence. Use naturally sampled data for calibration.
- Labels are rule-generated proposals. A crossing does not prove a successful grasp. No human accuracy or model performance claim is made.
- CSV columns **id**, **target** and **label** are episode ID, target frame index and binary outcome. Exclude all three from model inputs. Use **grip**, **mean_grip**, **std_grip** and **joint_0** through **joint_6** as the ten numeric features. Joint values and grip are taken from the last input frame.
- The audit checks release hashes, label counts, frame bounds, duplicate targets, finite numeric values, CSV-to-manifest correspondence and episode separation. It does not establish independence across different recordings of the same task.

## Quick start

Run from the repository root. The offline demo requires Python 3.12 and no downloads.

```powershell
python demo.py
```

This creates 30 synthetic demonstrations in SQLite. Six contain intentional frame gaps. For the API and test suite install dependencies in an isolated environment.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m pytest -q
```

### Reproduce the real-data run on Windows

Use Java 21, Python 3.12, Docker Desktop, internet access and several GB of free disk space. Check the source dataset terms before downloading or redistributing data.

1. Run the following in a fresh PowerShell window. The launcher creates local credentials, starts PostgreSQL on port 5432, imports one shard and serves the API. If Docker fails it falls back to SQLite. The ten-file benchmark requires PostgreSQL.

```powershell
.\start.ps1
```

2. Open [API docs](http://127.0.0.1:8000/docs). Stop Uvicorn with Ctrl+C, leaving PostgreSQL running. Run the benchmark and release steps.

```powershell
.\benchmark.ps1 -Files 10
.\release.ps1
```

The benchmark downloads a pinned revision into runs/ and writes PostgreSQL schema benchmark_10. The release script independently replays those cached files, exercises FastAPI in-process, builds content-addressed objects, generates CSVs and audits them. Once the cache exists, the release requires neither Docker nor external services. Run **docker compose stop** to stop PostgreSQL. Retain the ignored .env for later runs.

### Inspect and revise a real annotation

```powershell
.\.venv\Scripts\python.exe review.py
```

Open [review docs](http://127.0.0.1:8001/docs). The review service binds only to loopback. It has no user authentication.

| Route | Operation |
| --- | --- |
| GET /episodes?event=gripper_transition | Find candidate frame ranges. Copy the returned episode ID. |
| GET /episodes/{key}/annotations | Inspect the append-only review history. |
| POST /episodes/{key}/annotations | Append a pending, verified or rejected range. |
| POST /manifests | Freeze the current selection and review history. |
| GET /manifests/{version} | Retrieve the immutable snapshot. |

The initial example queues episode 0, frames 71–72, for review. This is the payload shape for a pending proposal.

```json
{"start":71,"end":72,"label":"gripper_transition","reviewer":"rule-v1","status":"pending"}
```

After reviewing evidence, append a decision with your reviewer ID. For adjacent-frame gripper transitions the latest decision wins. Verified adds a positive, pending or rejected excludes that target from both classes. Other annotations remain in the audit history. Stop the review server and run **.\release.ps1 -ReuseCatalog** to export the updated snapshot. Older versions remain accessible.

## Storage and reproducibility

The default release uses a temporary loopback HTTP adapter supporting path-style boto3 PutObject and GetObject calls. Each object key is its SHA-256 digest. Writes use temporary files and every upload is read back and hashed. This local adapter supports only the two required operations and is intended for development. It has no dependency on MinIO or cloud credentials.

| Local path | Contents |
| --- | --- |
| runs/objects/ | Ten input shards, two manifests, a catalog snapshot and release index stored by digest |
| runs/latest.json | Pointer to the latest export |
| runs/releases/VERSION/ | Snapshot, JSONL window references, release index and local CSVs |
| runs/replay.db | Reviewable offline catalog |
| runs/benchmark-*.json | Individual timing reports |

For a separately authorized external upload, **curate.py --bucket BUCKET** uses the boto3 credential chain and optional S3_ENDPOINT. It uploads raw telemetry and release metadata to an existing bucket. This external path is untested and may incur charges. CSV generation expects the local object cache. The checked-in example contains only counts and hashes. No recordings, credentials, reviewer database or generated CSVs are included in Git.

## Engineering tradeoffs

The pipeline groups each episode in worker memory and writes episode summaries through the driver. It checks observed frame continuity but cannot detect every truncated ending without independent episode-length metadata. Thresholds are demonstration heuristics. The example covers the first ten shards of one revision and does not represent the entire DROID dataset.
