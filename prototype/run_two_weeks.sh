#!/bin/bash
# Two full weeks (Mon Aug 18 - Sun Aug 31, 2025), one day at a time to save disk space.
set -e
START=2025-08-18
for i in $(seq 0 13); do
  DAY=$(python3 -c "import datetime as d; print(d.date.fromisoformat('$START') + d.timedelta(days=$i))")
  echo "=== $DAY ==="
  python ingestion/download.py --date "$DAY"
  python prototype/build_duckdb_2weeks.py --parquet-only --delete-raw
done
echo "=== Building tables, scores and charts ==="
python prototype/build_duckdb_2weeks.py
