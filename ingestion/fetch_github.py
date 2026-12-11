"""Second data source: what do the 2025 repos look like on GitHub today?

For each candidate repo (output/final/github_candidates.csv, written by final_build.py) this calls
GET https://api.github.com/repositories/{id}   (by id, so renamed repos still resolve)
and saves archived / pushed_at / stars / language / description / topics.
It also downloads README.md for the top repos from raw.githubusercontent.com (no API quota).

Needs GITHUB_TOKEN in .env (5,000 requests/hour). Resumable: repos already saved are skipped.

Usage:  python ingestion/fetch_github.py            # status for all candidates + top 1,500 READMEs
"""
import csv
import json
import os
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

CANDIDATES = "output/final/github_candidates.csv"
OUT_STATUS = "data/github/repos.jsonl"
OUT_README = "data/github/readmes.jsonl"
README_TOP_N = 1500
README_MAX_CHARS = 20000
lock = threading.Lock()


def load_env():
    if os.path.exists(".env"):
        for line in open(".env"):
            if "=" in line and not line.strip().startswith("#"):
                k, v = line.strip().split("=", 1)
                os.environ.setdefault(k, v.strip().strip('"'))


def get(url, token=None, accept="application/vnd.github+json"):
    req = urllib.request.Request(url, headers={"Accept": accept, "User-Agent": "open-source-pulse"})
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    for attempt in range(5):
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                return r.status, r.read()
        except urllib.error.HTTPError as e:
            if e.code in (404, 451):
                return e.code, b""
            if e.code == 403 and e.headers.get("X-RateLimit-Remaining") not in ("0", None):
                return 451, b""  # forbidden but not rate limited (e.g. repo blocked): treat as unavailable
            if e.code in (403, 429):  # rate limited: wait for the reset time
                reset = int(e.headers.get("X-RateLimit-Reset", time.time() + 60))
                time.sleep(max(5, min(reset - time.time() + 2, 120)))
                continue
            time.sleep(2 * (attempt + 1))
        except Exception:  # noqa: BLE001
            time.sleep(2 * (attempt + 1))
    return 0, b""


def done_ids(path):
    if not os.path.exists(path):
        return set()
    return {json.loads(l)["repo_id"] for l in open(path) if l.strip()}


def fetch_status(row, token):
    repo_id = int(row["repo_id"])
    code, body = get(f"https://api.github.com/repositories/{repo_id}", token)
    if code == 200:
        d = json.loads(body)
        rec = {"repo_id": repo_id, "status": "ok", "full_name": d.get("full_name"), "archived": d.get("archived"),
               "pushed_at": d.get("pushed_at"), "stars_now": d.get("stargazers_count"),
               "language_now": d.get("language"), "description": d.get("description"), "topics": d.get("topics") or []}
    elif code in (404, 451):
        rec = {"repo_id": repo_id, "status": "not_found", "full_name": row["repo_name"], "archived": None,
               "pushed_at": None, "stars_now": None, "language_now": None, "description": None, "topics": []}
    else:
        return None  # transient failure: retried on the next run
    with lock, open(OUT_STATUS, "a") as f:
        f.write(json.dumps(rec) + "\n")
    return rec


def fetch_readme(rec):
    code, body = get(f"https://raw.githubusercontent.com/{rec['full_name']}/HEAD/README.md", accept="text/plain")
    text = body.decode("utf-8", "replace")[:README_MAX_CHARS] if code == 200 else None
    with lock, open(OUT_README, "a") as f:
        f.write(json.dumps({"repo_id": rec["repo_id"], "readme": text}) + "\n")


def main():
    load_env()
    token = os.environ.get("GITHUB_TOKEN")
    if not token:
        raise SystemExit("Put GITHUB_TOKEN=... in .env first.")
    os.makedirs("data/github", exist_ok=True)
    rows = list(csv.DictReader(open(CANDIDATES)))
    have = done_ids(OUT_STATUS)
    todo = [r for r in rows if int(r["repo_id"]) not in have]
    print(f"{len(rows)} candidates, {len(have)} already saved, {len(todo)} to fetch")
    t0 = time.time()
    with ThreadPoolExecutor(max_workers=6) as ex:
        for i, _ in enumerate(ex.map(lambda r: fetch_status(r, token), todo), 1):
            if i % 250 == 0:
                print(f"  status {i}/{len(todo)}  ({time.time() - t0:.0f}s)")

    status = {json.loads(l)["repo_id"]: json.loads(l) for l in open(OUT_STATUS)}
    top = [status[int(r["repo_id"])] for r in rows[:README_TOP_N]
           if int(r["repo_id"]) in status and status[int(r["repo_id"])]["status"] == "ok"]
    have_r = done_ids(OUT_README)
    todo_r = [r for r in top if r["repo_id"] not in have_r]
    print(f"READMEs to fetch: {len(todo_r)}")
    with ThreadPoolExecutor(max_workers=8) as ex:
        list(ex.map(fetch_readme, todo_r))
    ok = sum(1 for r in status.values() if r["status"] == "ok")
    print(f"Done in {time.time() - t0:.0f}s: {len(status)} repos ({ok} found, {len(status) - ok} not found)")


if __name__ == "__main__":
    main()
