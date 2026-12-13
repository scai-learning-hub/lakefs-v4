"""Generate architecture.html — a self-contained architecture page with LIVE data.

Usage:
    python scripts/generate_architecture_html.py

Queries git tags, dvc.lock hashes, MinIO object sizes and lakeFS state,
then writes architecture.html (Mermaid diagrams render via CDN Mermaid.js).
"""
from __future__ import annotations

import base64
import json
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
os.chdir(_PROJECT_ROOT)
sys.path.insert(0, str(_PROJECT_ROOT))

from dotenv import load_dotenv

load_dotenv(_PROJECT_ROOT / ".env")

import requests
import yaml

NOW = datetime.now().strftime("%Y-%m-%d %H:%M")
BUCKET = os.environ.get("MINIO_BUCKET", "mlops-storage")
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://localhost:9000")
LAKEFS_ENDPOINT = os.environ.get("LAKEFS_ENDPOINT", "http://localhost:8000")
REPO = os.environ.get("LAKEFS_REPOSITORY", "proj-1")
DVC_PREFIX = "dvc"
PROJECT = os.environ.get("PROJECT_NAME", REPO)
GITHUB_URL = os.environ.get("GITHUB_REPO_URL", "")


# ------------------------------------------------------------------ collectors
def collect_git():
    tags = [t.strip() for t in subprocess.run(
        ["git", "tag", "--list"], capture_output=True, text=True).stdout.splitlines() if t.strip()]

    head = subprocess.run(["git", "rev-parse", "--short", "HEAD"],
                          capture_output=True, text=True).stdout.strip()
    branch = subprocess.run(["git", "rev-parse", "--abbrev-ref", "HEAD"],
                            capture_output=True, text=True).stdout.strip()
    describe = subprocess.run(["git", "describe", "--tags"],
                              capture_output=True, text=True).stdout.strip() or head
    log = []
    out = subprocess.run(["git", "log", "--oneline", "-n", "8"],
                         capture_output=True, text=True).stdout
    for line in out.splitlines():
        sha, _, msg = line.partition(" ")
        log.append({"sha": sha, "msg": msg})
    return {"tags": tags, "head": head, "branch": branch, "describe": describe, "log": log}


def collect_locks(tags):
    """tag -> list of {path, md5, size_or_None} for cached outputs."""
    out_map = {}
    for tag in tags:
        r = subprocess.run(["git", "show", f"{tag}:dvc.lock"],
                           capture_output=True, text=True)
        if r.returncode != 0:
            continue
        try:
            data = yaml.safe_load(r.stdout)
        except Exception:
            continue
        rows = []
        for st, sd in (data.get("stages") or {}).items():
            for o in sd.get("outs", []):
                if o.get("md5"):
                    rows.append({"path": o["path"], "md5": o["md5"]})
        out_map[tag] = rows
    return out_map


def collect_minio_sizes(locks):
    sizes = {}
    total_objs = total_bytes = 0
    try:
        import boto3
        s3 = boto3.client(
            "s3", endpoint_url=MINIO_ENDPOINT,
            aws_access_key_id=os.environ.get("MINIO_ACCESS_KEY", "minioadmin"),
            aws_secret_access_key=os.environ.get("MINIO_SECRET_KEY", "minioadmin"),
            region_name=os.environ.get("MINIO_REGION", "us-east-1"))
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET):
            for o in page.get("Contents", []):
                sizes[o["Key"]] = o["Size"]
                total_objs += 1
                total_bytes += o["Size"]
        for tag, rows in locks.items():
            for row in rows:
                key = f"{DVC_PREFIX}/{PROJECT}/files/md5/{row['md5'][:2]}/{row['md5'][2:]}"
                row["size"] = sizes.get(key)
                row["key"] = key if row["size"] is not None else None
        # chunks actually in minio
        chunks = {k.split("/files/md5/")[1].replace("/", "", 1) for k in sizes if "/files/md5/" in k}
        return True, total_objs, total_bytes, len(chunks)
    except Exception as exc:
        print("minio offline:", exc)
        return False, 0, 0, 0


def collect_lakefs():
    try:
        key = os.environ["LAKEFS_ACCESS_KEY_ID"]
        secret = os.environ["LAKEFS_SECRET_ACCESS_KEY"]
        tok = base64.b64encode(f"{key}:{secret}".encode()).decode()
        H = {"Authorization": f"Basic {tok}"}
        BASE = f"{LAKEFS_ENDPOINT}/api/v1/repositories/{REPO}"
        r = requests.get(f"{BASE}/branches/main", headers=H, timeout=10)
        if r.status_code != 200:
            return {"ok": False}

        def commits_for(ref):
            c = requests.get(f"{BASE}/refs/{ref}/commits", headers=H, timeout=10)
            return c.json().get("id", "?")[:12] if c.status_code == 200 else "?"

        def rows_for(ref, path):
            r = requests.get(f"{BASE}/refs/{ref}/objects", headers=H,
                             params={"path": path}, timeout=20)
            return (r.text.count("\n") - 1) if r.status_code == 200 else None

        tags = requests.get(f"{BASE}/tags", headers=H, timeout=10).json().get("results", [])
        tag_rows = []
        for t in tags:
            tid = t["id"]
            commit = commits_for(tid)
            tag_rows.append({
                "id": tid,
                "commit": commit,
                "dataset": rows_for(tid, "data/raw/dataset.csv"),
                "train": rows_for(tid, "data/processed/train.csv"),
                "test": rows_for(tid, "data/processed/test.csv"),
            })
        return {"ok": True, "endpoint": LAKEFS_ENDPOINT, "repo": REPO,
                "main_commit": commits_for("main"),
                "main_rows": {
                    "dataset": rows_for("main", "data/raw/dataset.csv"),
                    "train": rows_for("main", "data/processed/train.csv"),
                    "test": rows_for("main", "data/processed/test.csv")},
                "tags": tag_rows}
    except Exception as exc:
        print("lakefs offline:", exc)
        return {"ok": False}


# ------------------------------------------------------------------ html
def cell(v, suffix=" rows"):
    return f"{v:,}{suffix}" if isinstance(v, int) else '<span class="off">offline</span>'


def version_table(locks, lfs):
    rows_html = []
    for tag, rows in locks.items():
        for row in rows:
            size = f"{row['size'] / 1024:,.0f} KB" if row.get("size") else '<span class="off">not pushed</span>'
            rows_html.append(
                f"<tr><td class='tag'>{tag}</td><td><code>{row['path']}</code></td>"
                f"<td><code>md5/{row['md5'][:2]}/{row['md5'][2:12]}…</code></td>"
                f"<td class='num'>{size}</td></tr>")
    return "\n".join(rows_html)


def lfs_table(lfs):
    if not lfs.get("ok"):
        return "<p class='off'>lakeFS not reachable — start containers and regenerate.</p>"
    rows = [f"<tr><td class='tag'>main</td><td><code>{lfs['main_commit']}…</code></td>"
            f"<td class='num'>{cell(lfs['main_rows']['dataset'])}</td>"
            f"<td class='num'>{cell(lfs['main_rows']['train'])}</td>"
            f"<td class='num'>{cell(lfs['main_rows']['test'])}</td></tr>"]
    for t in lfs["tags"]:
        rows.append(f"<tr><td class='tag'>{t['id']}</td><td><code>{t['commit']}…</code></td>"
                    f"<td class='num'>{cell(t['dataset'])}</td>"
                    f"<td class='num'>{cell(t['train'])}</td>"
                    f"<td class='num'>{cell(t['test'])}</td></tr>")
    return "\n".join(rows)


def git_log_table(git):
    return "\n".join(
        f"<tr><td><code>{e['sha']}</code></td><td>{e['msg']}</td></tr>" for e in git["log"])


def esc(s):
    return s.replace("&", "&amp;").replace("<", "&lt;")


def build_html(git, locks, minio_ok, total_objs, total_bytes, n_chunks, lfs):
    total_kb = f"{total_bytes / 1024 / 1024:.1f} MB"
    github_short = esc(GITHUB_URL.replace("https://github.com/", "").replace(".git", "")) or "not set"

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>MLOps Data Versioning — Architecture & Flow</title>
<script src="https://cdn.jsdelivr.net/npm/mermaid@10.9.1/dist/mermaid.min.js"></script>
<style>
  :root {{
    --bg:#0f1420; --card:#171e2e; --ink:#e8ecf5; --dim:#93a0b8; --line:#2a3550;
    --acc:#5eead4; --acc2:#818cf8; --warn:#fbbf24; --bad:#f87171; --ok:#34d399;
  }}
  * {{ box-sizing:border-box; }}
  body {{ margin:0; font:15px/1.6 'Segoe UI',system-ui,sans-serif; background:var(--bg); color:var(--ink); }}
  .wrap {{ max-width:1150px; margin:0 auto; padding:32px 20px 80px; }}
  header {{ background:linear-gradient(135deg,#1e293b,#0f766e); border-radius:16px; padding:34px 34px 28px; margin-bottom:26px; box-shadow:0 10px 30px rgba(0,0,0,.35); }}
  header h1 {{ margin:0 0 8px; font-size:27px; letter-spacing:.3px; }}
  header p {{ margin:4px 0; color:#c7f5ec; }}
  .pill {{ display:inline-block; background:rgba(255,255,255,.15); border:1px solid rgba(255,255,255,.25); padding:3px 12px; border-radius:99px; font-size:12.5px; margin:6px 6px 0 0; }}
  h2 {{ font-size:20px; margin:38px 0 6px; display:flex; align-items:center; gap:10px; }}
  h2 .n {{ background:var(--acc); color:#082f2b; width:26px; height:26px; border-radius:8px; display:inline-flex; align-items:center; justify-content:center; font-size:14px; font-weight:700; }}
  .lead {{ color:var(--dim); margin:0 0 14px; }}
  .card {{ background:var(--card); border:1px solid var(--line); border-radius:14px; padding:20px 22px; margin:12px 0; }}
  .grid2 {{ display:grid; grid-template-columns:1fr 1fr; gap:12px; }}
  .grid3 {{ display:grid; grid-template-columns:1fr 1fr 1fr; gap:12px; }}
  @media (max-width:820px) {{ .grid2,.grid3 {{ grid-template-columns:1fr; }} }}
  table {{ width:100%; border-collapse:collapse; font-size:13.5px; }}
  th {{ text-align:left; color:var(--dim); font-weight:600; padding:8px 10px; border-bottom:1px solid var(--line); position:sticky; top:0; background:var(--card); }}
  td {{ padding:8px 10px; border-bottom:1px solid rgba(42,53,80,.5); }}
  td.num {{ text-align:right; font-variant-numeric:tabular-nums; }}
  td.tag {{ color:var(--acc); font-weight:700; }}
  code {{ background:#0b1120; border:1px solid var(--line); padding:2px 7px; border-radius:6px; font-size:12.5px; color:#a5f3fc; }}
  .badge {{ display:inline-block; padding:2px 10px; border-radius:99px; font-size:12px; font-weight:700; }}
  .ok {{ background:rgba(52,211,153,.15); color:var(--ok); }}
  .off {{ color:#64748b; font-style:italic; }}
  .move {{ border-left:4px solid var(--ok); }}
  .never {{ border-left:4px solid var(--bad); }}
  .mermaid {{ background:#0b1120; border:1px solid var(--line); border-radius:14px; padding:12px; margin:10px 0; display:flex; justify-content:center; }}
  .mermaid svg {{ max-width:100%; height:auto; }}
  .swap td:first-child {{ color:var(--acc2); font-weight:600; white-space:nowrap; }}
  .kv {{ color:var(--dim); font-size:13px; }}
  footer {{ color:#5b6b85; font-size:12.5px; margin-top:50px; border-top:1px solid var(--line); padding-top:16px; }}
</style>
</head>
<body>
<div class="wrap">

<header>
  <h1>🧬 MLOps Data Versioning — Architecture &amp; Flow</h1>
  <p>Project <b>{esc(REPO)}</b> · generated <b>{NOW}</b> · live data baked in below</p>
  <span class="pill">git fork: <b>{github_short}</b></span>
  <span class="pill">HEAD <b>{git['branch']}@{git['head']}</b> ({esc(git['describe'])})</span>
  <span class="pill">object store {"✅" if minio_ok else "❌"} MinIO {esc(MINIO_ENDPOINT)}</span>
  <span class="pill">data server {"✅" if lfs.get("ok") else "❌"} lakeFS {esc(LAKEFS_ENDPOINT)}</span>
</header>

<h2><span class="n">1</span> The Big Picture</h2>
<p class="lead">Four worlds, each storing a different truth. Code is versioned by git; datasets are hashed by DVC into an object store; lakeFS gives the datasets a git-like history — all linked by <code>dvc.lock</code>.</p>
<div class="mermaid">
flowchart TB
    subgraph DEV["💻 Dev machine"]
        PARAMS["params.yaml<br/>(the knobs)"] --> DVCY["dvc.yaml<br/>generate → process → evaluate"]
        DVCY --> CODE["src/*.py"]
        CODE --> DATA["data/ CSVs<br/>(never in git)"]
        CODE --> LOCKFILE["dvc.lock<br/>output → md5 map"]
        CODE --> REPORTS["reports/metrics"]
    end
    subgraph GITW["🐙 Code world"]
        GITHUB["GitHub<br/>main + tags v1..vN"]
    end
    subgraph OBJW["📦 Object world (S3 API)"]
        MINIO[("MinIO<br/>mlops-storage<br/>dvc/{PROJECT}/files/md5/*")]
    end
    subgraph LFSW["🌊 Data world"]
        LAKEFS["lakeFS<br/>repo {REPO}<br/>branch main + tags v1..vN"]
    end
    CODE -->|"git add · commit · tag · push"| GITHUB
    DATA --> CACHE[".dvc/cache (local vault)"]
    CACHE -->|"dvc push (by md5)"| MINIO
    GITHUB --- LOCKFILE
    LOCKFILE -->|"sync_version.py reads hashes"| LAKEFS
    LAKEFS -->|"backing store (same bytes)"| MINIO
</div>
<div class="card grid2">
  <div><b>Who stores what</b>
    <table>
      <tr><th>System</th><th>Stores</th><th>Never stores</th></tr>
      <tr><td>git/GitHub</td><td>code, params, <code>dvc.lock</code>, reports</td><td><code>data/</code></td></tr>
      <tr><td>DVC</td><td>pointer map (lock → md5)</td><td>the CSVs</td></tr>
      <tr><td>MinIO</td><td>every generation, by content hash</td><td>names / history</td></tr>
      <tr><td>lakeFS</td><td>branches · tags · commits over data</td><td>bytes (delegates to MinIO)</td></tr>
    </table>
  </div>
  <div><b>Live object store</b>
    <p class="kv">bucket <code>{BUCKET}</code> — <b>{total_objs}</b> objects · <b>{total_kb}</b> · <b>{n_chunks}</b> unique dataset chunks (content-addressed = auto-dedup)</p>
    <p class="kv">A chunk's path <code>md5/09/aca90—</code> IS its checksum: same content, any version = stored once. Corruption impossible to decoy — path must equal hash.</p>
  </div>
</div>

<h2><span class="n">2</span> Version Flow — how a new version is born</h2>
<p class="lead">Every runbook phase (v1, v2, v3…) is this exact sequence. The tag name lands in GitHub <em>and</em> lakeFS — code and data version move together.</p>
<div class="mermaid">
sequenceDiagram
    autonumber
    participant H as 👤 Human
    participant P as params.yaml
    participant R as dvc repro
    participant M as MinIO (vault)
    participant G as Git+GitHub
    participant S as sync_version.py
    participant L as lakeFS
    H->>P: n_samples 800 → 2000
    H->>R: dvc repro
    R->>M: push changed outputs by md5 (unchanged chunks reused!)
    R-->>G: dvc.lock updated with new hashes
    H->>G: commit "v2: ..." + tag v2 + push
    H->>S: sync_version.py --tag v2
    S->>L: import outputs at those hashes → commit + tag v2
</div>

<h2><span class="n">3</span> Rollback Flow — what moves, what never moves</h2>
<div class="grid2">
  <div class="card move"><b>✅ Moves on rollback to v2</b>
    <ul>
      <li><b>git main</b> — <code>git reset --hard v2</code></li>
      <li><b>GitHub main</b> — <code>git push --force origin main</code></li>
      <li><b>data/ on disk</b> — <code>dvc checkout</code> swaps files from cache</li>
      <li><b>lakeFS main content</b> — re-sync while at v2 content (tagged <code>rollback-N</code>)</li>
    </ul>
  </div>
  <div class="card never"><b>⛔ Never moves</b>
    <ul>
      <li><b>tags v1..v5</b> — audit trail in both git and lakeFS</li>
      <li><b>MinIO chunks</b> — the vault keeps every generation (that's <em>why</em> rollback is instant and lossless)</li>
      <li><b>lakeFS history</b> — rollback appears as a new commit on top</li>
    </ul>
  </div>
</div>
<div class="mermaid">
sequenceDiagram
    autonumber
    participant H as Human
    participant G as git
    participant D as data/ on disk
    participant S as sync_version.py
    participant L as lakeFS
    H->>G: git reset --hard v2 (pointer moves)
    H->>D: dvc checkout → v2 CSVs from cache (total_rows: 8000)
    H->>G: git push --force origin main
    H->>S: sync_version.py --tag rollback-1
    S->>L: NEW commit (content = v2) + tag rollback-1
    Note over L: history intact — v3/v4/v5 still browsable by tag
</div>

<h2><span class="n">4</span> Automated Flow — Dagster replaces the typing</h2>
<p class="lead">Set <code>GIT_PUSH_ENABLED=true</code> and <code>orchestration/pipeline.py</code> runs this whole chain per run. <code>get_next_version()</code> = max v* tag + 1; sensor fires on params.yaml changes.</p>
<div class="mermaid">
flowchart LR
    TRG["⏰ schedule /2min<br/>👁 params sensor"] --> J[dvc_pipeline_job]
    J --> A1["dvc_pipeline_run<br/>→ dvc repro"]
    A1 --> A2["dvc_push_data<br/>→ dvc push -r minio"]
    A1 --> M1["pipeline_metrics"]
    A1 --> M2["pipeline_data_metrics"]
    A1 --> M3["pipeline_params"]
    A2 --> G["git_version_push<br/>add · commit · tag vN<br/>push (token from .env)"]
    M1 --> CHK{{"accuracy >= 0.80"}}
    G --> L["lakefs_sync<br/>sync_dvc_version()"]
    L --> ML["mlflow_log_run<br/>(optional)"]
    style CHK stroke:#f87171,color:#f87171
</div>

<h2><span class="n">5</span> LIVE — version ↔ chunks ↔ rows</h2>
<p class="lead">Baked in at generation time from your actual systems. Regenerate: <code>python scripts/generate_architecture_html.py</code></p>
<div class="card">
  <b>Git — commits (top 8)</b>
  <table><tr><th>sha</th><th>message</th></tr>
  {git_log_table(git)}
  </table>
</div>
<div class="card">
  <b>dvc.lock → MinIO chunk per version</b>
  <table><tr><th>tag</th><th>output</th><th>chunk (MinIO path suffix)</th><th>size</th></tr>
  {version_table(locks, lfs)}
  </table>
</div>
<div class="card">
  <b>lakeFS — rows served per ref &nbsp;{"<span class='badge ok'>live</span>" if lfs.get("ok") else "<span class='badge off'>offline</span>"}</b>
  <table><tr><th>ref</th><th>commit</th><th>dataset.csv</th><th>train.csv</th><th>test.csv</th></tr>
  {lfs_table(lfs)}
  </table>
  <p class="kv">repo <code>{REPO}</code> · main tip <code>{lfs.get('main_commit','—')}…</code></p>
</div>

<h2><span class="n">6</span> Service-Ecosystem Swaps</h2>
<p class="lead">Any one box is swappable because the <em>contracts</em> between boxes are boring standards: git CLI · <code>dvc.lock</code> md5s · S3-compatible API · plain CLI scripts.</p>
<div class="mermaid">
flowchart LR
    subgraph SW["🧩 swap any ONE box"]
        A["git forge<br/>GitHub ⇄ GitLab / ADO / DagsHub"]
        B["object store<br/>MinIO ⇄ AWS S3 / R2 / Spaces / GCS / Azure"]
        C["data-history server<br/>lakeFS OSS ⇄ lakeFS Cloud"]
        D["orchestrator<br/>Dagster ⇄ Airflow / Prefect / GH-Actions"]
        E["experiment tracking<br/>MLflow ⇄ W&B"]
    end
    K["🔒 contracts that stay:<br/>git CLI · md5 pointers · S3 API<br/>scripts/*.py = task library"]
    K -.- SW
</div>
<div class="card">
  <table class="swap">
    <tr><th>Want</th><th>Change</th><th>Command</th></tr>
    <tr><td>AWS S3</td><td>.env: <code>STORAGE_BACKEND=s3</code> + IAM keys + <code>S3_BUCKET</code></td><td><code>python scripts/configure_storage.py --backend s3</code> then re-run <code>init_project.py</code></td></tr>
    <tr><td>R2 / Spaces / Wasabi</td><td>keep minio backend; point <code>MINIO_ENDPOINT</code> at their URL + keys</td><td><code>python scripts/configure_storage.py --backend minio</code></td></tr>
    <tr><td>GCS / Azure</td><td>install <code>dvc-gs</code> / <code>dvc-azure</code>; same remote pattern</td><td>same as S3</td></tr>
    <tr><td>GitLab / ADO / DagsHub</td><td><code>git remote set-url origin …</code> + that forge's token in .env</td><td><code>git push origin main</code></td></tr>
    <tr><td>lakeFS Cloud</td><td><code>LAKEFS_ENDPOINT</code> + keys in .env</td><td>re-run <code>sync_version.py --tag vN</code></td></tr>
    <tr><td>Airflow / Prefect</td><td>rewrite <code>orchestration/pipeline.py</code>; scripts stay as task library</td><td>—</td></tr>
    <tr><td>Parquet / Delta</td><td>writers in <code>src/*.py</code> only; versioning identical</td><td>—</td></tr>
  </table>
</div>

<h2><span class="n">7</span> File cheat-sheet</h2>
<div class="card grid2">
  <ul>
    <li><code>params.yaml</code> — experiment knobs (edit → new version)</li>
    <li><code>dvc.yaml</code> — stage graph generate → process → evaluate</li>
    <li><code>dvc.lock</code> — frozen hashes per version (never hand-edit)</li>
    <li><code>scripts/configure_storage.py</code> — writes .dvc/config from backend</li>
    <li><code>scripts/init_project.py</code> — creates lakeFS repo + namespace</li>
  </ul>
  <ul>
    <li><code>scripts/sync_version.py</code> — one git tag → lakeFS commit+tag (idempotent)</li>
    <li><code>scripts/lakefs_reset_branch.py</code> — lakeFS-native revert helper</li>
    <li><code>scripts/verify_setup.py</code> — health-check everything (run first when confused)</li>
    <li><code>orchestration/pipeline.py</code> — Dagster automates the whole runbook</li>
    <li><code>RUNBOOK.txt</code> — your step-by-step ops manual</li>
  </ul>
</div>

<footer>
  Generated by scripts/generate_architecture_html.py · {NOW} ·
  diagrams: Mermaid.js (CDN) · re-run the script to refresh live tables.
</footer>
</div>

<script>
  if (typeof mermaid !== "undefined") {{
    mermaid.initialize({{ startOnLoad: true, theme: "dark", securityLevel: "loose",
      sequence: {{ useMaxWidth: true }}, flowchart: {{ useMaxWidth: true }} }});
  }} else {{
    document.querySelectorAll(".mermaid").forEach(el => {{
      el.innerHTML = "<pre style='white-space:pre-wrap;color:#93a0b8;font-size:12px'>" +
                     el.textContent + "</pre>";
      el.insertAdjacentHTML("afterbegin",
        "<div class='off'>⚠ diagrams need internet (Mermaid CDN) — showing raw source.</div>");
    }});
  }}
</script>
</body>
</html>"""


def main():
    git = collect_git()
    locks = collect_locks([t for t in git["tags"] if t.startswith("v") or t.startswith("rollback")])
    minio_ok, total_objs, total_bytes, n_chunks = collect_minio_sizes(locks)
    lfs = collect_lakefs()

    out = _PROJECT_ROOT / "architecture.html"
    out.write_text(build_html(git, locks, minio_ok, total_objs, total_bytes, n_chunks, lfs),
                   encoding="utf-8")
    print(f"written: {out}  ({out.stat().st_size / 1024:.0f} KB)")
    print(f"  git tags: {git['tags']}")
    print(f"  minio: {'ONLINE' if minio_ok else 'OFFLINE'} ({total_objs} objects, {n_chunks} chunks)")
    print(f"  lakefs: {'ONLINE' if lfs.get('ok') else 'OFFLINE'} (repo {REPO}, {len(lfs.get('tags', []))} tags)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
