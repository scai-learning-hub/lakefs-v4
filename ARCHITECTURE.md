# MLOps Data Versioning — Architecture & Flow

> Open this file in VS Code and press `Ctrl+Shift+V` — the Mermaid diagrams render as pictures.
> Companion to [RUNBOOK.txt](./RUNBOOK.txt) (the step-by-step operations).

---

## 1. The Big Picture

Four "worlds", each storing a different kind of truth:

```mermaid
flowchart TB
    subgraph DEV["💻 Dev Machine (D:\data_versioning_dec)"]
        CODE["src/*.py<br/>generate → process → evaluate"]
        PARAMS["params.yaml<br/>(the knobs)"]
        DVCY["dvc.yaml<br/>(pipeline stages)"]
        LOCK["dvc.lock<br/>(hashes of outputs)"]
        REPORTS["reports/<br/>metrics.json, feature_importance"]
        DATA["data/<br/>raw + processed CSVs"]
        CACHE[".dvc/cache<br/>(local object vault)"]
        SCRIPTS["scripts/ + integrations/<br/>configure, init, sync, verify"]
        ORCH["orchestration/pipeline.py<br/>(Dagster assets)"]
    end

    subgraph GIT["🐙 Code World"]
        GITHUB["GitHub: lakefs-v3<br/>branch main + tags v1..vN<br/>stores: code, params, lock, reports"]
    end

    subgraph OBJ["📦 Object World (S3 API)"]
        MINIO[("MinIO :9000<br/>bucket mlops-storage<br/>dvc/proj-1/files/md5/*<br/>← DVC pushes content-addressed chunks")]
    end

    subgraph LFS["🌊 Data World (git-for-data)"]
        LAKEFS["lakeFS :8000<br/>repo proj-1<br/>branch main + tags mirror versions<br/>stores: dataset snapshots"]
    end

    subgraph DOCKER["🐳 Docker (docker_data.vhdx)"]
        DB[("Postgres<br/>lakeFS users/creds/commits")]
    end

    PARAMS --> DVCY
    DVCY --> CODE
    CODE -->|"dvc repro"| DATA
    CODE --> REPORTS
    CODE --> LOCK
    DATA -->|"dvc push<br/>(upload by md5)"| CACHE
    CACHE --> MINIO
    CODE --- LABELED["git tracks ONLY: code, params,<br/>dvc.lock, reports — NEVER data/"]
    LABELED -.->|git tag vN + push| GITHUB
    SCRIPTS -->|"sync_version.py<br/>(import by lockfile)"| LAKEFS
    LAKEFS -->|"backing store"| MINIO
    LAKEFS -->|"auth/commits"| DB
    ORCH -->|same steps, automated| SCRIPTS
```

**Who tracks what:**

| System | Stores | Never stores |
|---|---|---|
| Git / GitHub | code, params.yaml, dvc.lock, reports/, dvc.yaml | `data/` (gitignored) |
| DVC | mapping: output → md5 hash (in dvc.lock) | the actual CSVs (delegates to MinIO) |
| MinIO | every dataset generation ever pushed, by hash | names, versions, history |
| lakeFS | git-like history/branches/tags over data snapshots | the bytes themselves (delegates to MinIO) |

---

## 2. Version Creation Flow (v1 → v2 → v3 …)

What actually runs when you do the runbook phase:

```mermaid
sequenceDiagram
    autonumber
    participant H as 👤 Human
    participant P as params.yaml
    participant D as dvc repro (3 stages)
    participant C as .dvc/cache + MinIO
    participant L as dvc.lock
    participant G as Git + GitHub
    participant S as sync_version.py
    participant F as lakeFS + MinIO

    H->>P: n_samples: 800 → 2000
    H->>D: dvc repro
    Note over D: generate → dataset.csv<br/>process → train/test.csv<br/>evaluate → metrics
    D->>L: new md5 for each changed output
    D->>C: store chunks locally
    H->>C: dvc push -r minio
    C->>F: PUT files/md5/<2ch>/<hash> (content store)
    Note over F: 12 chunks ≈ one per unique file-content per version
    H->>G: git add -A && commit "v2: ..." && tag v2
    G->>G: push main + tag v2
    H->>S: sync_version.py --tag v2
    Note over S: reads dvc.lock at tag,<br/>imports outputs into lakeFS
    S->>F: import into repo proj-1 → commit + tag v2
```

**Golden rule:** the tag `v2` means *one commit in GitHub AND one tag in lakeFS* — code version and data version move together, linked by `dvc.lock`.

---

## 3. Rollback Flow (the ⏪ button)

Three rollback "lenses" — this is what actually moves:

```mermaid
flowchart TB
    subgraph MOVE["✅ THESE MOVE"]
        G1["git main<br/>→ git reset --hard v2"]
        G2["GitHub main<br/>→ git push --force"]
        G3["data/ on disk<br/>→ dvc checkout<br/>(swaps files from local cache)"]
        G4["lakeFS main content<br/>→ sync_version.py<br/>from v2-content worktree<br/>(tagged rollback-N)"]
    end
    subgraph NEVER["⛔ THESE NEVER MOVE"]
        T1["tags v1..v5<br/>(audit trail, both git + lakeFS)"]
        T2["MinIO chunks<br/>(the vault: every generation retained)"]
        T3["lakeFS commit history<br/>(rollback = new commit on top)"]
    end
```

```mermaid
sequenceDiagram
    autonumber
    participant H as Human
    participant G as git (local+GitHub)
    participant C as .dvc/cache
    participant D as data/ + reports
    participant S as sync_version.py
    participant F as lakeFS

    H->>G: git reset --hard v2  (main pointer moves)
    G->>C: dvc.lock now says "use chunks of v2"
    H->>C: dvc checkout
    C->>D: swap in v2 CSVs (8000 rows) from cache
    Note over D: type reports\data_metrics.json → total_rows: 8000
    H->>G: git push --force origin main
    H->>S: sync_version.py --tag rollback-1
    S->>F: NEW import commit (content = v2) + tag rollback-1
    Note over F: history untouched; v3/v4/v5 still browsable by tag
```

**Why new-commit-instead-of-erase:** any later version auto-numbering (Dagster reads max `v*` tag), debugging "what did we try in v3", and compliance all depend on history staying put. The rollback is an *event*, not a memory-hole.

---

## 4. Automated Flow (Dagster — orchestration/pipeline.py)

Flip `GIT_PUSH_ENABLED=true` and every manual runbook step is one asset chain:

```mermaid
flowchart LR
    TRG["Triggers<br/>⏰ schedule every 2 min<br/>👁 params_change_sensor"] --> JOB[dvc_pipeline_job]

    JOB --> A1["dvc_pipeline_run<br/>run_cmd: dvc repro"]
    A1 --> A2["dvc_push_data<br/>dvc push -r minio"]
    A1 --> A3["pipeline_metrics<br/>ReadData reports/metrics.json"]
    A1 --> A4["pipeline_data_metrics"]
    A1 --> A5["pipeline_params"]
    A2 --> A6["git_version_push<br/>commit + tag vN<br/>push origin (token from env)"]
    A3 --> CHK["✔ check_accuracy<br/>pass: accuracy ≥ 0.80"]
    A6 --> A7["lakefs_sync<br/>sync_dvc_version()"]
    A7 --> A8["mlflow_log_run<br/>(if MLFLOW_ENABLED)"]

    style CHK stroke:#e74c3c
    style TRG stroke:#2ecc71
```

- **Lock file** `.dvc/tmp/pipeline.lock` prevents concurrent runs.
- **Version auto-numbering:** `get_next_version()` = max existing `v*` tag + 1.
- **Push auth:** `GITHUB_TOKEN` temporarily injected into the remote URL, then restored.
- **Failure semantics:** raised exceptions fail the asset; sync is idempotent (existing tag with verified files → status `exists`).

---

## 5. How the layers lock together (the mental model)

```mermaid
flowchart LR
    subgraph GITW["GitHub"]
        LOCKFILE["dvc.lock (small, versioned)"]
    end
    subgraph S3W["MinIO (S3 API)"]
        CHUNK["files/md5/09/aca90... (bytes of train.csv @v2)"]
        CHUNK2["files/md5/d8/0021... (bytes of dataset.csv @v2)"]
    end
    subgraph LFSW["lakeFS"]
        SNAP["commit e30eb...<br/>data/raw/dataset.csv<br/>data/processed/..."]
    end
    LOCKFILE -->|"points to"| CHUNK
    LOCKFILE -->|"points to"| CHUNK2
    SNAP -->|"backed by (physical_storage)"| CHUNK2
    SNAP -->|"backed by"| CHUNK
```

- `dvc.lock` = the **pointer file** (version → hashes). Tiny, in git.
- MinIO chunks = **content store** (hash → bytes). Dumb, deduplicated, immutable.
- lakeFS = **named, human-navigable history over the data** (branch/tag UI, diffs, revert).

---

## 6. Service-Ecosystem Swaps (what changes if we swap services)

The code was written for pluggability — `STORAGE_BACKEND` in `.env` picks `config/storage.{backend}.yaml`, and `integrations/storage.py` builds the right DVC/lakeFS config. Swaps fall out of two knobs:

### 6.1 Object store: MinIO → AWS S3 (or others)

```mermaid
flowchart LR
    subgraph NOW["Today: MinIO"]
        M1[MinIO :9000<br/>minioadmin creds] --- M2[storage.minio.yaml]
    end
    subgraph AFTER["Swap: real S3"]
        S1[AWS S3<br/>IAM user keys] --- S2[storage.s3.yaml]
    end
    NOW -->|"STORAGE_BACKEND=s3<br/>+ AWS creds in .env"| AFTER
```

| Step | Change |
|---|---|
| 1. `.env` | `STORAGE_BACKEND=s3`, `S3_BUCKET=your-bucket`, real `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_REGION` |
| 2. config | `config/storage.s3.yaml` already exists; set `bucket`, `region`, `path_style: false` |
| 3. Reconfigure | `python scripts/configure_storage.py --backend s3` (rewrites `.dvc/config` remote to `s3://bucket/dvc/proj-1`) |
| 4. lakeFS | recreate repo with new namespace `s3://<bucket>/lakefs/proj-1` (rerun `init_project.py`) |
| 5. Push | `dvc push -r s3` (or rename the `dvc_remote` to `s3` as default) |

**What does NOT change:** dvc.yaml, src/*.py, Dagster pipeline, lakeFS APIs, rollbacks, tags. S3-compatible stores that work identically: **GCS** (needs `dvc-gs`), **Azure Blob** (`dvc-azure`), **Cloudflare R2 / DigitalOcean Spaces / Wasabi** (S3-compatible: keep `minio` backend, just change endpoint + bucket + keys — endpoint is already a first-class setting!).

Example R2/Spaces-style swap (zero code change — pure config):
```
.env:  MINIO_ENDPOINT=https://<account>.r2.cloudflarestorage.com
       MINIO_ACCESS_KEY=...   MINIO_SECRET_KEY=...   MINIO_BUCKET=mylab
```

### 6.2 Everything else

| Layer | Current | Swap to | What changes |
|---|---|---|---|
| Code remote | GitHub | GitLab / ADO / DagsHub | `git remote` URL + `GITHUB_TOKEN` → token of that forge; `pipeline.py` pushes `main` — keep or adjust branch name |
| Experiment tracking | MLflow (docker, disabled by default) | W&B / SageMaker / Vertex | `MLFLOW_TRACKING_URI` for any MLflow server; for others replace the `mlflow_log_run` asset only |
| Orchestrator | Dagster | Airflow / Prefect / GitHub Actions | rewrite `orchestration/pipeline.py`; **scripts/*.py stay as the task library** (they're plain CLIs) |
| Data server | lakeFS OSS (docker) | lakeFS Cloud / Enterprise | only `LAKEFS_ENDPOINT` + keys |
| Compute | laptop (`mlops_temp` conda) | Docker / VM / K8s | package `requirement.txt`; same scripts |
| Data format | CSV | Parquet / Delta | change writers in `src/*.py`; versioning mechanics are identical |

### 6.3 The invariant

Whatever you swap, the **separation of duties stays**:

```mermaid
flowchart TB
    A["Git — WHY code changed<br/>(small files, reviewable diffs)"]
    B["DVC — WHAT data each version has<br/>(pointer file in git)"]
    C["Object store — WHERE bytes live<br/>(dedup vault)"]
    D["lakeFS — WHO saw which data, WHEN<br/>(branch/tag/revert for data)"]
    A --- B --- C --- D
```

Swap any one box; the contracts between boxes (an md5 in dvc.lock, an S3-compatible API, a git CLI) are what make it painless.

---

## 7. Files → roles cheat sheet

| File | Role |
|---|---|
| `params.yaml` | experiment knobs (edit → new version) |
| `dvc.yaml` | stage graph: generate → process → evaluate |
| `dvc.lock` | frozen hashes per version (**do not edit by hand**) |
| `scripts/configure_storage.py` | writes `.dvc/config` from backend choice |
| `scripts/init_project.py` | creates lakeFS repo + storage namespace |
| `scripts/sync_version.py` | pushes one git-tagged snapshot into lakeFS (idempotent) |
| `scripts/verify_setup.py` | health/check everything (run first when confused) |
| `scripts/lakefs_reset_branch.py` | lakeFS-native revert helper |
| `integrations/storage.py` | StorageConfig + boto3 checks + DVC plumbing |
| `orchestration/pipeline.py` | Dagster assets automating the whole runbook |
