#!/bin/bash
# One command per pipeline step. Usage: bash run.sh <step>
#   cloud   Spark on Dataproc: GH Archive -> Parquet + marts in GCS, marts copied home (needs PROJECT, BUCKET)
#   serve   DuckDB: 4-week scores, 7 queries, checks, charts, GitHub candidates
#   github  GitHub API: status today + READMEs, then rebuild
#   mongo   MongoDB Atlas: documents, Atlas Search index, SQL vs MQL check
#   label   optional: Claude labels repo categories, then hand-check 50
#   app     Streamlit dashboard
set -euo pipefail
case "${1:-}" in
  cloud)  bash cloud/run_dataproc.sh ;;
  serve)  python pipeline/final_build.py ;;
  github) python ingestion/fetch_github.py && python pipeline/final_build.py ;;
  mongo)  python serving/load_mongo.py ;;
  label)  python serving/label_repos.py ;;
  app)    streamlit run app/dashboard.py ;;
  *) sed -n '2,9p' "$0"; exit 1 ;;
esac
