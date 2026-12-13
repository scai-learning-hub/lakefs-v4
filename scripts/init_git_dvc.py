"""Initialize git + DVC in one shot, reading from .env.

Usage:
    python scripts/init_git_dvc.py

Does:
  1. git init -b main
  2. dvc init
  3. git add -A + commit (one clean root commit with project + DVC files)
  4. git remote add origin (from GITHUB_REPO_URL in .env)
  5. git remote set-url --push (with GITHUB_TOKEN inlined)

Safe to re-run: detects existing .git / .dvc / remote and skips.
"""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
os.chdir(_PROJECT_ROOT)
sys.path.insert(0, str(_PROJECT_ROOT))

from dotenv import load_dotenv

load_dotenv(_PROJECT_ROOT / ".env")

GITHUB_URL = os.environ.get("GITHUB_REPO_URL", "").strip()
GITHUB_TOKEN = os.environ.get("GITHUB_TOKEN", "").strip()


def run(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, capture_output=True, text=True,
                          cwd=str(_PROJECT_ROOT), check=check)


def main() -> int:
    print("=" * 60)
    print("  Git + DVC Initialization")
    print("=" * 60)

    # 1) git init
    if (_PROJECT_ROOT / ".git").exists():
        print("\n[1/5] .git already exists - skipping git init")
    else:
        print("\n[1/5] git init -b main")
        r = run(["git", "init", "-b", "main"], check=False)
        print(f"      {r.stdout.strip() or r.stderr.strip()}")
        if r.returncode != 0:
            print("FAILED: git init")
            return 1

    # 2) dvc init
    if (_PROJECT_ROOT / ".dvc" / "config").exists():
        print("[2/5] .dvc/config already exists - skipping dvc init")
    else:
        print("[2/5] dvc init")
        r = run(["dvc", "init"], check=False)
        if r.returncode != 0:
            print(f"FAILED: dvc init: {r.stderr.strip()}")
            return 1
        print("      Initialized DVC repository.")

    # 3) git add + commit (only if there are uncommitted changes)
    status = run(["git", "status", "--porcelain"], check=False).stdout.strip()
    if not status:
        print("[3/5] Working tree clean - nothing to commit")
    else:
        print("[3/5] git add -A + commit")
        run(["git", "add", "-A"], check=False)
        r = run(["git", "commit", "-m", "Initial project setup with DVC"], check=False)
        if r.returncode == 0:
            print(f"      {r.stdout.strip().splitlines()[-1] if r.stdout.strip() else 'committed'}")
        else:
            print(f"      (commit skipped: {r.stderr.strip()[:80]})")

    # 4) git remote add origin
    if not GITHUB_URL:
        print("\n[4/5] GITHUB_REPO_URL not set in .env - skipping remote")
        print("      Set it later: git remote add origin <url>")
    else:
        existing = run(["git", "remote"], check=False).stdout.strip().splitlines()
        if "origin" in existing:
            print(f"[4/5] origin already exists - updating to {GITHUB_URL}")
            run(["git", "remote", "set-url", "origin", GITHUB_URL], check=False)
        else:
            print(f"[4/5] git remote add origin {GITHUB_URL}")
            run(["git", "remote", "add", "origin", GITHUB_URL], check=False)

        # 5) set push URL with token
        if GITHUB_TOKEN and "github.com" in GITHUB_URL:
            from urllib.parse import urlparse, urlunparse
            parsed = urlparse(GITHUB_URL)
            if parsed.scheme == "https":
                token_url = urlunparse(
                    parsed._replace(netloc=f"{GITHUB_TOKEN}@{parsed.hostname}")
                )
                run(["git", "remote", "set-url", "--push", "origin", token_url], check=False)
                print("[5/5] Push URL set with token (bypasses Windows credential manager)")
            else:
                print("[5/5] Non-HTTPS URL - push URL not modified")
        else:
            print("[5/5] No GITHUB_TOKEN in .env - push URL unchanged (may get 403)")

    # Summary
    print("\n" + "=" * 60)
    print("  Summary")
    print("=" * 60)
    r = run(["git", "log", "--oneline", "-n", "3"], check=False)
    print(f"  Commits: {r.stdout.strip() or '(none)'}")
    r = run(["git", "remote", "-v"], check=False)
    print(f"  Remotes:\n{r.stdout.rstrip()}")
    r = run(["dvc", "remote", "list"], check=False)
    print(f"  DVC remotes:\n{r.stdout.rstrip()}")
    print("\nDone. Next: python scripts/configure_storage.py --backend minio")
    print("    then: python scripts/init_project.py --project proj-1")
    return 0


if __name__ == "__main__":
    sys.exit(main())
