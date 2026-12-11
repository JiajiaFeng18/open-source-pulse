# Open-Source Pulse

**Which open-source projects are really growing, and which are losing their maintainers?**

Engineering teams choose open-source libraries mostly by GitHub stars. Stars spike after one viral post, never go down, and say nothing about whether anyone still writes code, reviews pull requests or answers issues. A team that adopts a popular but declining library pays later in unpatched bugs and a forced migration.

This project scores every active repository on GitHub with two numbers built from real activity, not stars:

- **Momentum**: is real contribution (human contributors, merged pull requests) growing compared with the previous 4 weeks?
- **Maintenance risk**: fewer maintainers, slower first replies to issues, and issues piling up.

**Audience**: engineering leads choosing dependencies, open-source program offices tracking what their company relies on, and developer-tool investors.

Final presentation slides: `slides/` · Definitions: [DEFINITIONS.md](DEFINITIONS.md) · How Claude was used: [docs/skills.md](docs/skills.md)

## Architecture

```mermaid
flowchart LR
    A["GH Archive<br/>data.gharchive.org<br/>1 gzip JSON file / hour"] -->|"HTTPS download by every Spark task<br/>(run_dataproc.sh, manual trigger)"| B
    subgraph GCP["Google Cloud (Dataproc + Cloud Storage)"]
      B["Spark on Dataproc<br/>1 master + 3 workers<br/>parse, dedupe, classify actors"] -->|"Parquet, partitioned by day"| C[("GCS: events/")]
      B -->|"aggregates: repo x 4-week window,<br/>issue replies, dims, EDA"| D[("GCS: marts/ + eda/")]
    end
    D -->|"gcloud storage cp (end of run_dataproc.sh)"| E
    subgraph LAPTOP["Laptop"]
      E["DuckDB<br/>final_build.py<br/>scores, 7 queries, checks, charts"]
      F["fetch_github.py<br/>GitHub REST API today"] -->|"repos.jsonl, READMEs"| E
      E --> H["Streamlit dashboard"]
    end
    E -->|"load_mongo.py (pymongo bulk upsert)"| G[("MongoDB Atlas<br/>repo documents + Atlas Search")]
    G -->|"MongoDB MCP server (read-only)"| I["Claude<br/>questions in plain English,<br/>checked against SQL"]
    G --> H
```

| Step | Tool (class tool) | Runs where | Moves data how | Triggered by |
|---|---|---|---|---|
| Ingest + transform | **Spark** | Dataproc cluster on GCP | each task downloads hourly files over HTTPS, writes Parquet to GCS | `run.sh cloud` |
| Store events | **Parquet** in GCS | Cloud Storage | written by Spark | same job |
| Serve + query | **DuckDB** | laptop | reads Spark marts copied with `gcloud storage cp` | `run.sh serve` |
| Second source | GitHub REST API | laptop | HTTPS, by repo id | `run.sh github` |
| Documents + search | **MongoDB Atlas** + Atlas Search | Atlas cloud | `pymongo` bulk upsert | `run.sh mongo` |
| AI step | **Claude + MongoDB MCP server** | Claude Desktop | MCP server queries Atlas read-only | asked during the demo |
| Show | Streamlit | laptop | reads DuckDB and Atlas | `run.sh app` |

**Why each store fits**: events are huge, append-only and scanned by column → Parquet. Scores and marts are small, analytical and joined many ways → DuckDB. Repo profiles are text-heavy and uneven (READMEs of 0–20,000 characters, optional topics, labels added later) and are fetched one at a time or searched → MongoDB documents with Atlas Search.

**Why Spark (scale out)**: two weeks of raw JSON is 27.8 GB and already had to be processed one day at a time on a laptop. Eight weeks is roughly 4× more, and a year is roughly 700 GB (estimate). Spark spreads the downloads, JSON parsing and distinct-count aggregations across workers.

## Data sources

| Source | What / how obtained | Size or rate | Rights |
|---|---|---|---|
| GH Archive | every public GitHub event, one gzip JSON file per hour, downloaded from `data.gharchive.org` | ~2 GB/day, ~3.7M events/day (before Oct 2025); this run: see `output/final/summary.json` | public dataset built from GitHub's public API |
| GitHub REST API | `GET /repositories/{id}` for repo status today (archived, last push), README from `raw.githubusercontent.com` | ~4,000 repos, 5,000 requests/hour with a token | GitHub API terms; public repos only |

**What makes it hard** (and how it is handled): nested JSON whose payload was trimmed by GitHub in Oct 2025 (we use data before the change); bots and automation (~40% of events, filtered out); repos renamed mid-period (keyed on `repo_id`); forks and class-assignment repos (excluded from rankings); issues mostly opened by repo owners or bots (risk uses only human-opened issues).

## Data model

| Table | Grain | Key | Built by |
|---|---|---|---|
| events (Parquet) | one GitHub event | event_id | Spark |
| dim_actor | one user (is_bot, is_automation, is_human) | actor_id | Spark |
| dim_repo | one repo (latest name, language, is_fork) | repo_id | Spark |
| repo_window | one repo in one 4-week window (distinct people) | repo_id + window_start | Spark |
| repo_weekly | one repo in one week | repo_id + week_start | Spark |
| fact_issues_slim / issue_window | one issue / one repo-window of human issues | repo_id + issue_number / + window_start | Spark |
| mart_repo_scores | one repo: this window vs. the window 28 days earlier | repo_id + window_start | DuckDB |
| github_status | one repo as it is today | repo_id | DuckDB (from GitHub API) |
| MongoDB `repos` | one repo profile document | _id = repo_id | load_mongo.py |

## Queries (`queries/`, results in `output/final/queries/`)

1. `q1_stars_vs_contributors` – do stars and contributors pick the same repos? (window functions, set overlap, rank correlation)
2. `q2_top_momentum` – biggest growth in real contribution
3. `q3_popular_but_at_risk` – popular repos with the highest risk, and why
4. `q4_language_momentum` – share of growing projects per language
5. `q5_non_human_share_by_type` – bots and automation by event type
6. `q6_risk_validation` – did high-risk repos in 2025 really go quiet by Dec 2026? (joins GH Archive marts with the GitHub API)
7. `q7_issue_reply_by_size` – reply speed by project size

**Checks** (in `summary.json`): event counts agree between Spark and DuckDB; stars agree across events, weekly and 4-week tables; stars for Aug 18–31 agree between the Spark pipeline and the earlier DuckDB prototype; one number is computed in SQL and MQL (`ask_twice.json`).

## How to run

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env          # add GITHUB_TOKEN, MONGODB_URI (and ANTHROPIC_API_KEY for labels)

PROJECT=<gcp-project> BUCKET=<bucket> bash run.sh cloud   # Spark on Dataproc (~1 h), copies marts to data/spark_out
bash run.sh serve                                          # DuckDB scores, queries, charts
bash run.sh github                                         # GitHub status today + READMEs, then rebuild
bash run.sh mongo                                          # MongoDB Atlas docs, Atlas Search, SQL vs MQL
bash run.sh label                                          # optional: Claude categories + hand check
bash run.sh app                                            # dashboard
gcloud dataproc clusters delete gap-cluster --region us-central1 --quiet
```

Claude + MongoDB MCP: see [docs/mcp_setup.md](docs/mcp_setup.md).

The data is not in the repo. Everything is re-created from GH Archive and the GitHub API by the steps above.

## Repo map

```
spark/gharchive_job.py     Spark: ingest, Parquet, actor classes, marts, EDA
run.sh                     one command per step
cloud/run_dataproc.sh      creates the cluster, submits the job, copies marts home
pipeline/final_build.py    DuckDB: scores, queries, checks, charts
queries/*.sql              the 7 analysis queries
ingestion/fetch_github.py  GitHub API: status today + READMEs
serving/load_mongo.py      MongoDB Atlas documents, Atlas Search, SQL vs MQL
serving/label_repos.py     optional Claude labels + hand check
app/dashboard.py           Streamlit dashboard
prototype/                 Week 8 DuckDB prototype (2 weeks on a laptop)
docs/                      skills.md (how Claude was used), MCP setup
output/final/              results: summary.json, query CSVs, charts
```
