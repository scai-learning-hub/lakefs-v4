"""Revert the latest commit(s) on a lakeFS branch — the native rollback.

Usage:
    python scripts/lakefs_reset_branch.py --ref HEAD          # revert top commit
    python scripts/lakefs_reset_branch.py --ref <commit-sha>  # revert specific commit

The revert creates a NEW commit whose content equals the state before the
reverted one. History/tags are preserved; nothing is force-moved.
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_PROJECT_ROOT))

from dotenv import load_dotenv

load_dotenv(_PROJECT_ROOT / ".env")

import requests

from integrations.storage import _lakefs_headers, lakefs_endpoint


def main() -> int:
    parser = argparse.ArgumentParser(description="Revert a commit on a lakeFS branch")
    parser.add_argument("--repo", default=os.environ.get("LAKEFS_REPOSITORY", "proj-1"))
    parser.add_argument("--branch", default="main")
    parser.add_argument("--ref", default="HEAD",
                        help="Commit to revert ('HEAD' = branch tip, or a commit SHA)")
    args = parser.parse_args()

    base = f"{lakefs_endpoint()}/api/v1/repositories/{args.repo}"
    h = _lakefs_headers()

    # Resolve ref (HEAD or SHA) to a commit id
    if args.ref.upper() == "HEAD":
        b = requests.get(f"{base}/branches/{args.branch}", headers=h, timeout=10)
        if b.status_code != 200:
            print(f"FAILED: branch '{args.branch}': {b.status_code} {b.text[:200]}")
            return 1
        commit_id = b.json().get("commit_id")
    else:
        commit_id = args.ref

    before = requests.get(f"{base}/branches/{args.branch}", headers=h, timeout=10).json()
    print(f"Repo:    {args.repo}")
    print(f"Branch:  {args.branch}")
    print(f"Before:  {before.get('commit_id', '?')[:12]}")
    print(f"Revert:  commit {commit_id[:12]}")

    r = requests.post(
        f"{base}/branches/{args.branch}/revert",
        headers=h,
        json={"ref": commit_id, "commit": commit_id, "parent_number": 1},
        timeout=30,
    )
    if r.status_code != 204:
        print(f"FAILED: revert rejected: {r.status_code} {r.text[:300]}")
        return 1

    after = requests.get(f"{base}/branches/{args.branch}", headers=h, timeout=10).json()
    print(f"After:   {after.get('commit_id', '?')[:12]}  (revert commit)")
    print("OK: content rolled back one commit; tags and history untouched.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
