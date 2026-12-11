"""MongoDB Atlas: one document per repo (profile + README + scores + status today).

Why MongoDB: repo profiles are text-heavy and uneven (READMEs from 0 to 20,000 chars, optional topics,
labels added later), and the access pattern is "fetch one repo" or "search the text", not big scans.

Also:
  - creates the Atlas Search index "readme_search" on readme / description / topics / repo_name
  - Ask it twice: the same number (scored repos with momentum > 0, per language) computed in
    DuckDB SQL and in MongoDB MQL must agree; result saved to output/final/ask_twice.json

Needs MONGODB_URI in .env.   Usage: python serving/load_mongo.py
"""
import json
import os
import time

import duckdb
from pymongo import MongoClient, ReplaceOne
from pymongo.operations import SearchIndexModel

DB_NAME, COLL = "open_source_pulse", "repos"


def load_env():
    if os.path.exists(".env"):
        for line in open(".env"):
            if "=" in line and not line.strip().startswith("#"):
                k, v = line.strip().split("=", 1)
                os.environ.setdefault(k, v.strip().strip('"'))


DOC_SQL = """
SELECT s.repo_id,
       coalesce(g.full_name, r.repo_name)          AS repo_name,
       coalesce(g.language_now, r.language)        AS language,
       g.description, g.topics, g.stars_now, g.archived, g.pushed_at, g.status AS github_status, g.abandoned,
       s.stars, s.stars_prev, s.contributors, s.contributors_prev, s.maintainers, s.maintainers_prev,
       s.prs_merged, s.prs_merged_prev, s.issues_opened, s.issues_closed,
       s.median_hours_to_reply, s.median_hours_to_reply_prev,
       round(s.momentum_score, 4) AS momentum_score, round(s.risk_score, 4) AS risk_score,
       round(s.star_growth, 4) AS star_growth, s.is_scored, s.window_start
FROM mart_repo_scores s
JOIN dim_repo r USING (repo_id)
JOIN github_status g USING (repo_id)
WHERE s.window_start = (SELECT max(window_start) FROM mart_repo_scores)
"""

ASK_TWICE_SQL = DOC_SQL.replace("SELECT s.repo_id,", "WITH d AS (SELECT s.repo_id,", 1) + """)
SELECT language, count(*) AS n FROM d
WHERE is_scored AND momentum_score > 0 AND language IS NOT NULL
GROUP BY language ORDER BY n DESC, language LIMIT 10
"""


def main():
    load_env()
    uri = os.environ.get("MONGODB_URI")
    if not uri:
        raise SystemExit("Put MONGODB_URI=... in .env first (never commit it).")
    con = duckdb.connect("data/pulse.duckdb", read_only=True)
    readmes = {}
    if os.path.exists("data/github/readmes.jsonl"):
        for line in open("data/github/readmes.jsonl"):
            d = json.loads(line)
            readmes[d["repo_id"]] = d["readme"]

    cur = con.execute(DOC_SQL)
    cols = [c[0] for c in cur.description]
    docs = []
    for row in cur.fetchall():
        d = dict(zip(cols, row))
        d["_id"] = d.pop("repo_id")
        d["readme"] = readmes.get(d["_id"])
        for k in ("pushed_at", "window_start"):
            if d[k] is not None:
                d[k] = str(d[k])
        docs.append(d)

    client = MongoClient(uri)
    coll = client[DB_NAME][COLL]
    t = time.time()
    for i in range(0, len(docs), 500):
        coll.bulk_write([ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in docs[i:i + 500]])
    print(f"Upserted {len(docs)} docs in {time.time() - t:.1f}s ({sum(1 for d in docs if d['readme'])} with README)")

    # ---- Atlas Search index ----
    existing = [ix["name"] for ix in coll.list_search_indexes()]
    if "readme_search" not in existing:
        coll.create_search_index(SearchIndexModel(name="readme_search", definition={
            "mappings": {"dynamic": False, "fields": {
                "readme": {"type": "string"}, "description": {"type": "string"},
                "topics": {"type": "string"}, "repo_name": {"type": "string"}}}}))
        print("Created Atlas Search index 'readme_search' (takes ~1 minute to become queryable)")
    for _ in range(30):
        ix = [i for i in coll.list_search_indexes() if i["name"] == "readme_search"]
        if ix and ix[0].get("queryable"):
            break
        time.sleep(5)
    hits = list(coll.aggregate([
        {"$search": {"index": "readme_search", "text": {"query": "vector database", "path": ["readme", "description", "topics"]}}},
        {"$limit": 5}, {"$project": {"repo_name": 1, "risk_score": 1, "momentum_score": 1, "score": {"$meta": "searchScore"}}}]))
    print("Atlas Search 'vector database':", [h["repo_name"] for h in hits])

    # ---- Ask it twice: SQL vs MQL ----
    sql_rows = con.execute(ASK_TWICE_SQL).fetchall()
    mql_rows = list(coll.aggregate([
        {"$match": {"is_scored": True, "momentum_score": {"$gt": 0}, "language": {"$ne": None}}},
        {"$group": {"_id": "$language", "n": {"$sum": 1}}},
        {"$sort": {"n": -1, "_id": 1}}, {"$limit": 10}]))
    sql_d = {l: n for l, n in sql_rows}
    mql_d = {r["_id"]: r["n"] for r in mql_rows}
    result = {"question": "Scored repos with momentum > 0, per language (top 10)",
              "sql_duckdb": sql_d, "mql_mongodb": mql_d, "match": sql_d == mql_d,
              "search_example": {"query": "vector database", "hits": [h["repo_name"] for h in hits]}}
    os.makedirs("output/final", exist_ok=True)
    json.dump(result, open("output/final/ask_twice.json", "w"), indent=2)
    print("Ask it twice match:", result["match"])
    for l in sql_d:
        print(f"  {l:15s} SQL {sql_d[l]:6d}   MQL {mql_d.get(l)}")


if __name__ == "__main__":
    main()
