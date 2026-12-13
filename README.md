# Data Versioning with DVC + lakeFS

A hands-on MLOps lab for learning how to version datasets the same way we version code.

We use DVC to track data files by content hash, MinIO as the object store, and lakeFS to give those datasets a git-like history with branches, tags, and rollback. The pipeline itself is a simple 3-stage sklearn workflow — the focus here is on **the versioning plumbing**, not the model.

---

## What's in this repo

```
src/
  generate_data.py    # creates a synthetic CSV dataset from params.yaml
  process_data.py     # splits into train/test
  evaluate.py         # trains a RandomForest, writes metrics + feature importance

orchestration/
  pipeline.py         # Dagster assets that automate the whole loop (optional)

scripts/
  init_git_dvc.py            # git init + dvc init + remote setup in one shot
  configure_storage.py       # configures DVC remote (MinIO/S3) from .env
  init_project.py            # creates the lakeFS repository
  sync_version.py            # pushes a git-tagged snapshot into lakeFS
  lakefs_reset_branch.py     # reverts a lakeFS branch (native rollback)
  verify_setup.py            # health-check for all services
  generate_architecture_html.py  # builds architecture.html with live data

integrations/
  storage.py          # StorageConfig dataclass + DVC/lakeFS/boto3 helpers
  lakefs_sync.py      # dvc-to-lakeFS importer wrapper

config/
  storage.minio.yaml  # MinIO backend config
  storage.s3.yaml     # AWS S3 backend config
  storage.local.yaml  # local filesystem backend config

docker/
  compose.lakefs.yml  # lakeFS + Postgres + MinIO (the full stack)
  lakefs.yaml         # lakeFS server config
```

---

## Prerequisites

- **Docker Desktop** (for MinIO + lakeFS)
- **Miniconda** with a Python 3.12 env
- **Git** (obviously)

```bash
conda create -n mlops_temp python=3.12 -y
conda activate mlops_temp
pip install -r requirement.txt
```

---

## Quick start

The full step-by-step is in [RUNBOOK.txt](RUNBOOK.txt). The short version:

### 1. Start services

```bash
docker compose -f docker/compose.lakefs.yml --env-file .env up -d
```

Wait ~30s, then open http://localhost:8000 — you'll see the lakeFS setup wizard. Create your admin user and copy the access key + secret.

### 2. Update .env

Put the lakeFS keys and your GitHub repo URL into `.env`:

```bash
LAKEFS_ACCESS_KEY_ID=<from setup wizard>
LAKEFS_SECRET_ACCESS_KEY=<from setup wizard>
LAKECTL_CREDENTIALS_ACCESS_KEY_ID=<same>
LAKECTL_CREDENTIALS_SECRET_ACCESS_KEY=<same>
GITHUB_REPO_URL=https://github.com/<you>/<your-repo>.git
GITHUB_TOKEN=<your personal access token>
```

### 3. Initialize git + DVC

```bash
python scripts/init_git_dvc.py
```

This does `git init`, `dvc init`, creates the first commit, and wires the remote — all from `.env`.

### 4. Configure storage + create lakeFS repo

```bash
python scripts/configure_storage.py --backend minio
python scripts/init_project.py --project proj-1
```

### 5. Run a version

```bash
# edit params.yaml, then:
dvc repro
dvc push -r minio
git add -A && git commit -m "v1: n_samples=800 (baseline)"
git tag v1
git push origin main && git push origin v1
python scripts/sync_version.py --tag v1 --revision HEAD
```

That's one full version cycle: pipeline runs → data pushed to MinIO → code tagged on GitHub → snapshot synced to lakeFS.

### 6. Rollback

```bash
git reset --hard v1
dvc checkout
git push --force origin main
python scripts/sync_version.py --tag rollback-1 --revision HEAD
git tag rollback-1 && git push origin rollback-1
```

Data files on disk swap back from DVC's cache. MinIO keeps every generation. Tags stay as audit trail.

---

## How it works

The core idea is simple: **git tracks code, DVC tracks data, lakeFS gives data a history**.

- `params.yaml` holds the experiment knobs (sample size, features, model params)
- `dvc.yaml` defines the 3-stage pipeline (generate → process → evaluate)
- When you run `dvc repro`, each output gets an MD5 hash recorded in `dvc.lock`
- `dvc push` uploads those hashed chunks to MinIO (content-addressed = automatic dedup)
- `git tag vN` marks the code state; `sync_version.py` mirrors that into a lakeFS tag
- Rollback = move pointers back (git reset + dvc checkout); MinIO never changes

### Architecture

Open [architecture_diagram.html](architecture_diagram.html) in a browser for the full system diagram (zoom/pan enabled).

### Flow

Open [flow_diagram.html](flow_diagram.html) for the step-by-step pipeline flow.

Both are also available as PDF: [flow_diagram.pdf](flow_diagram.pdf), [architecture_diagram.pdf](architecture_diagram.pdf).

---

## Ecosystem swaps

The storage backend is pluggable via `.env`:

| Want | Change in .env | Command |
|---|---|---|
| AWS S3 | `STORAGE_BACKEND=s3` + IAM keys + `S3_BUCKET` | `python scripts/configure_storage.py --backend s3` |
| Cloudflare R2 / DO Spaces | Keep `minio` backend, change `MINIO_ENDPOINT` + keys | `python scripts/configure_storage.py --backend minio` |
| GitLab / Azure DevOps | `git remote set-url origin <url>` + new token | `git push origin main` |
| Airflow / Prefect | Rewrite `orchestration/pipeline.py`; scripts stay as-is | — |
| Parquet / Delta | Change writers in `src/*.py` | — |

The versioning mechanics (dvc.lock → MinIO chunks → lakeFS tags) don't change regardless of backend.

---

## Services

| Service | Port | Purpose |
|---|---|---|
| MinIO | 9000 (API), 9001 (console) | Object store — holds DVC chunks + lakeFS backing data |
| lakeFS | 8000 (UI + API) | Git-like versioning for datasets |
| Postgres | 5432 (internal) | lakeFS metadata (users, repos, commits, tags) |

Default MinIO credentials: `minioadmin / minioadmin` (localhost only — fine for labs, not for production).

---

## Verify everything

```bash
python scripts/verify_setup.py
```

Checks Python packages, DVC remotes, git tags, MinIO connectivity, lakeFS health, Docker, and pipeline files.

---

## Automate with Dagster (optional)

Set `GIT_PUSH_ENABLED=true` in `.env`, then:

```bash
dagster dev -f orchestration/pipeline.py
```

Open http://localhost:3000. The `dvc_pipeline_job` runs the full cycle: repro → push → commit → tag → GitHub push → lakeFS sync. A schedule triggers every 2 minutes, and a sensor watches `params.yaml` for changes.

---

## Notes

- `.env` is gitignored — never committed
- `data/` and `reports/feature_importance.csv` are gitignored — tracked by DVC, not git
- The `.dvc/cache` is local; MinIO is the shared remote cache
- `docker compose down -v` wipes everything (DB + objects); `down` (without `-v`) preserves data
- Windows credential manager may use the wrong GitHub account — the push URL inlines the token to bypass this

---

## Requirements

See [requirement.txt](requirement.txt). Key dependencies:

- DVC 3.50+ with dvc-s3
- lakeFS 1.88+
- Dagster 1.8+
- boto3, pandas, scikit-learn, PyYAML, python-dotenv
