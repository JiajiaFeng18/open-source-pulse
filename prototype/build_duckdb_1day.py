"""Raw GH Archive files -> clean Parquet -> star schema in DuckDB -> EDA + first results.

Usage:
    python pipeline/build.py                # uses every file under data/raw/
    python pipeline/build.py --threads 8 --memory 8GB

Outputs:
    data/parquet/events/dt=YYYY-MM-DD/*.parquet   clean, deduplicated events
    data/gap.duckdb                               star schema tables
    output/summary.json                           every number for the slides
    output/*.png                                  EDA and result charts
"""
import argparse
import json
import os
import shutil
import time

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

RAW = "data/raw/*/*.json.gz"
PARQUET_DIR = "data/parquet/events"
DB = "data/gap.duckdb"
OUT = "output"

INK, MUTED, BLUE, GRID = "#191919", "#666666", "#257de0", "#e6e6e6"

# A login is treated as a bot if it ends in [bot] (GitHub Apps) or bot/-bot
BOT_RULE = r"regexp_matches(lower(login), '(\[bot\]$|[-_]?bot$)')"


def timed(con, label, sql, timings):
    t = time.time()
    con.execute(sql)
    timings[label] = round(time.time() - t, 1)
    print(f"  {label}: {timings[label]}s")


def q(con, sql):
    return con.execute(sql).fetchall()


def q1(con, sql):
    return con.execute(sql).fetchone()[0]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--threads", type=int, default=0)
    p.add_argument("--memory", default="")
    a = p.parse_args()

    os.makedirs(OUT, exist_ok=True)
    if os.path.exists(DB):
        os.remove(DB)  # rebuild from scratch every run: idempotent
    con = duckdb.connect(DB)
    if a.threads:
        con.execute(f"SET threads={a.threads}")
    if a.memory:
        con.execute(f"SET memory_limit='{a.memory}'")

    timings, s = {}, {}
    raw_files = sorted(__import__("glob").glob(RAW))
    if not raw_files:
        raise SystemExit("No files in data/raw/. Run ingestion/download.py first.")
    s["raw_files"] = len(raw_files)
    s["raw_gb_compressed"] = round(sum(os.path.getsize(f) for f in raw_files) / 1e9, 3)

    # ------------------------------------------------------------------
    # 1. Raw JSON -> flat staging (read each line as JSON, pick fields)
    # ------------------------------------------------------------------
    print("1/4 Flattening raw JSON ...")
    timed(con, "flatten_raw_json", f"""
        CREATE TABLE stg_raw AS
        SELECT
            json ->> 'id'                                        AS event_id,
            json ->> 'type'                                      AS event_type,
            CAST(json ->> 'created_at' AS TIMESTAMP)             AS created_at,
            CAST(json -> 'actor' ->> 'id' AS BIGINT)             AS actor_id,
            json -> 'actor' ->> 'login'                          AS actor_login,
            CAST(json -> 'repo' ->> 'id' AS BIGINT)              AS repo_id,
            json -> 'repo' ->> 'name'                            AS repo_name,
            json -> 'org' ->> 'login'                            AS org_login,
            json -> 'payload' ->> 'action'                       AS action,
            json -> 'payload' -> 'pull_request' ->> 'merged'     AS pr_merged_raw
        FROM read_ndjson_objects('{RAW}', compression='gzip')
    """, timings)

    s["raw_rows"] = q1(con, "SELECT count(*) FROM stg_raw")
    s["distinct_event_ids"] = q1(con, "SELECT count(DISTINCT event_id) FROM stg_raw")
    s["duplicate_rows"] = s["raw_rows"] - s["distinct_event_ids"]

    # Missing values in the fields the model depends on
    s["null_counts"] = dict(zip(
        ["event_id", "event_type", "created_at", "actor_id", "repo_id", "repo_name"],
        q(con, """SELECT count(*) FILTER (event_id IS NULL), count(*) FILTER (event_type IS NULL),
                         count(*) FILTER (created_at IS NULL), count(*) FILTER (actor_id IS NULL),
                         count(*) FILTER (repo_id IS NULL), count(*) FILTER (repo_name IS NULL)
                  FROM stg_raw""")[0],
    ))

    # ------------------------------------------------------------------
    # 2. Deduplicate on event_id and write date-partitioned Parquet
    # ------------------------------------------------------------------
    print("2/4 Writing clean Parquet ...")
    shutil.rmtree(PARQUET_DIR, ignore_errors=True)  # overwrite: rerun gives same result
    os.makedirs(PARQUET_DIR, exist_ok=True)
    timed(con, "dedupe_write_parquet", f"""
        COPY (
            SELECT * EXCLUDE (rn), CAST(created_at AS DATE) AS dt
            FROM (
                SELECT *, row_number() OVER (PARTITION BY event_id ORDER BY created_at) AS rn
                FROM stg_raw
                WHERE event_id IS NOT NULL AND repo_id IS NOT NULL AND created_at IS NOT NULL
            ) WHERE rn = 1
        ) TO '{PARQUET_DIR}' (FORMAT parquet, PARTITION_BY (dt), COMPRESSION zstd)
    """, timings)
    s["parquet_gb"] = round(sum(
        os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(PARQUET_DIR) for f in fs
    ) / 1e9, 3)
    con.execute("DROP TABLE stg_raw")

    # ------------------------------------------------------------------
    # 3. Star schema
    # ------------------------------------------------------------------
    print("3/4 Building star schema ...")
    con.execute(f"CREATE VIEW events_clean AS SELECT * FROM read_parquet('{PARQUET_DIR}/*/*.parquet', hive_partitioning=true)")

    timed(con, "dim_actor", f"""
        CREATE TABLE dim_actor AS
        SELECT actor_id, login, {BOT_RULE} AS is_bot
        FROM (SELECT actor_id, arg_max(actor_login, created_at) AS login
              FROM events_clean GROUP BY actor_id)
    """, timings)

    timed(con, "dim_repo", """
        CREATE TABLE dim_repo AS
        SELECT repo_id,
               arg_max(repo_name, created_at)                     AS repo_name,  -- latest name (repos get renamed)
               split_part(arg_max(repo_name, created_at), '/', 1) AS owner,
               min(created_at)                                    AS first_seen
        FROM events_clean GROUP BY repo_id
    """, timings)

    timed(con, "dim_date", """
        CREATE TABLE dim_date AS
        SELECT DISTINCT dt AS date_key, year(dt) AS year, month(dt) AS month,
               week(dt) AS iso_week, dayname(dt) AS weekday
        FROM events_clean
    """, timings)

    timed(con, "fact_events", """
        CREATE TABLE fact_events AS
        SELECT e.event_id, e.repo_id, e.actor_id, e.dt AS date_key, e.created_at,
               e.event_type, e.action,
               (e.pr_merged_raw = 'true') AS pr_merged,
               a.is_bot
        FROM events_clean e JOIN dim_actor a USING (actor_id)
    """, timings)

    # Contributor = a human who pushed code, opened/merged a PR or reviewed one
    timed(con, "fact_repo_daily", """
        CREATE TABLE fact_repo_daily AS
        SELECT repo_id, date_key,
            count(*)                                                                      AS total_events,
            count(*) FILTER (is_bot)                                                      AS bot_events,
            count(*) FILTER (event_type = 'WatchEvent' AND NOT is_bot)                    AS stars,
            count(*) FILTER (event_type = 'ForkEvent'  AND NOT is_bot)                    AS forks,
            count(*) FILTER (event_type = 'PushEvent')                                    AS pushes,
            count(*) FILTER (event_type = 'PullRequestEvent' AND action = 'opened')       AS prs_opened,
            count(*) FILTER (event_type = 'PullRequestEvent' AND action = 'closed' AND pr_merged) AS prs_merged,
            count(*) FILTER (event_type = 'IssuesEvent' AND action = 'opened')            AS issues_opened,
            count(*) FILTER (event_type = 'IssuesEvent' AND action = 'closed')            AS issues_closed,
            count(DISTINCT actor_id) FILTER (
                NOT is_bot AND event_type IN ('PushEvent', 'PullRequestEvent', 'PullRequestReviewEvent')
            )                                                                             AS contributors
        FROM fact_events GROUP BY repo_id, date_key
    """, timings)

    # Rolling 7-day windows; scores need >= 14 days of data to be non-null
    timed(con, "mart_repo_scores", """
        CREATE TABLE mart_repo_scores AS
        WITH rolled AS (
            SELECT repo_id, date_key,
                sum(stars)        OVER w7 AS stars_7d,
                sum(contributors) OVER w7 AS contributor_days_7d,
                sum(prs_merged)   OVER w7 AS prs_merged_7d,
                sum(issues_closed) OVER w7 AS issues_closed_7d,
                sum(issues_opened) OVER w7 AS issues_opened_7d
            FROM fact_repo_daily
            WINDOW w7 AS (PARTITION BY repo_id ORDER BY date_key
                          RANGE BETWEEN INTERVAL 6 DAY PRECEDING AND CURRENT ROW)
        )
        SELECT *,
            -- momentum: this week's contributor activity vs. the week before
            contributor_days_7d - lag(contributor_days_7d, 7) OVER (PARTITION BY repo_id ORDER BY date_key) AS momentum_delta,
            -- risk: issues piling up faster than they are closed
            issues_opened_7d - issues_closed_7d AS issue_backlog_growth_7d
        FROM rolled
    """, timings)

    # ------------------------------------------------------------------
    # 4. Checks, EDA and first results
    # ------------------------------------------------------------------
    print("4/4 EDA and results ...")
    s["clean_events"] = q1(con, "SELECT count(*) FROM fact_events")
    s["days"] = [str(r[0]) for r in q(con, "SELECT date_key FROM dim_date ORDER BY 1")]
    s["repos"] = q1(con, "SELECT count(*) FROM dim_repo")
    s["actors"] = q1(con, "SELECT count(*) FROM dim_actor")
    s["bot_actors"] = q1(con, "SELECT count(*) FROM dim_actor WHERE is_bot")
    s["bot_event_share"] = round(q1(con, "SELECT avg(is_bot::INT) FROM fact_events"), 4)
    s["renamed_repos"] = q1(con, "SELECT count(*) FROM (SELECT repo_id FROM events_clean GROUP BY 1 HAVING count(DISTINCT repo_name) > 1)")

    # Number checks: totals must reconcile between layers, and stars computed two ways must match
    s["check_events_reconcile"] = q1(con, "SELECT sum(total_events) FROM fact_repo_daily") == s["clean_events"]
    stars_from_fact = q1(con, "SELECT count(*) FROM fact_events WHERE event_type='WatchEvent' AND NOT is_bot")
    stars_from_daily = q1(con, "SELECT sum(stars) FROM fact_repo_daily")
    s["check_stars_two_ways"] = {"from_fact_events": stars_from_fact, "from_fact_repo_daily": int(stars_from_daily),
                                 "match": stars_from_fact == stars_from_daily}
    s["pr_merged_field_present"] = q1(con, "SELECT count(*) FROM fact_events WHERE pr_merged IS NOT NULL") > 0

    type_mix = q(con, """SELECT event_type, count(*) AS n, round(100.0 * count(*) / sum(count(*)) OVER (), 2)
                         FROM fact_events GROUP BY 1 ORDER BY 2 DESC""")
    s["event_type_mix"] = [{"type": t, "events": n, "pct": float(pc)} for t, n, pc in type_mix]

    per_hour = q(con, """SELECT date_trunc('hour', created_at) AS h, count(*) FROM fact_events GROUP BY 1 ORDER BY 1""")
    s["events_per_hour"] = {"min": min(r[1] for r in per_hour), "max": max(r[1] for r in per_hour),
                            "mean": round(sum(r[1] for r in per_hour) / len(per_hour))}

    # Skew: how concentrated is activity?
    pct = q(con, """SELECT quantile_cont(n, 0.5), quantile_cont(n, 0.9), quantile_cont(n, 0.99), max(n)
                    FROM (SELECT repo_id, count(*) n FROM fact_events GROUP BY 1)""")[0]
    s["events_per_repo"] = dict(zip(["p50", "p90", "p99", "max"], [float(x) for x in pct]))
    s["top_actors"] = [{"login": l, "is_bot": b, "events": n} for l, b, n in q(con, """
        SELECT a.login, a.is_bot, count(*) n FROM fact_events f JOIN dim_actor a USING (actor_id)
        GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 10""")]

    # First result: do stars and real contributors point to the same repos?
    con.execute("""
        CREATE TEMP TABLE repo_period AS
        SELECT d.repo_id, r.repo_name, sum(stars) AS stars, sum(contributors) AS contributor_days,
               sum(prs_merged) AS prs_merged, sum(total_events) AS events
        FROM fact_repo_daily d JOIN dim_repo r USING (repo_id) GROUP BY 1, 2
    """)
    s["top_by_stars"] = [dict(zip(["repo", "stars", "contributor_days", "prs_merged"], r)) for r in q(con, """
        SELECT repo_name, stars, contributor_days, prs_merged FROM repo_period ORDER BY stars DESC LIMIT 15""")]
    s["top_by_contributors"] = [dict(zip(["repo", "contributor_days", "stars", "prs_merged"], r)) for r in q(con, """
        SELECT repo_name, contributor_days, stars, prs_merged FROM repo_period ORDER BY contributor_days DESC LIMIT 15""")]
    s["overlap_top50_stars_vs_contributors"] = q1(con, """
        SELECT count(*) FROM (
          SELECT * FROM (SELECT repo_id FROM repo_period ORDER BY stars DESC LIMIT 50)
          INTERSECT
          SELECT * FROM (SELECT repo_id FROM repo_period ORDER BY contributor_days DESC LIMIT 50))""")
    s["top50_starred_with_zero_contributors"] = q1(con, """
        SELECT count(*) FROM (SELECT * FROM repo_period ORDER BY stars DESC LIMIT 50) WHERE contributor_days = 0""")
    s["rank_corr_stars_contributors"] = round(q1(con, """
        SELECT corr(rs, rc) FROM (
          SELECT rank() OVER (ORDER BY stars) rs, rank() OVER (ORDER BY contributor_days) rc
          FROM repo_period WHERE stars >= 5)"""), 3)
    s["repos_with_5plus_stars"] = q1(con, "SELECT count(*) FROM repo_period WHERE stars >= 5")
    s["timings_seconds"] = timings

    # ---------------- charts ----------------
    plt.rcParams.update({"font.size": 11, "axes.edgecolor": GRID, "axes.labelcolor": MUTED,
                         "xtick.color": MUTED, "ytick.color": MUTED, "axes.titlecolor": INK})

    top = type_mix[:10][::-1]
    fig, ax = plt.subplots(figsize=(8, 4.5))
    ax.barh([t for t, _, _ in top], [n / 1e3 for _, n, _ in top], color=BLUE, height=0.6)
    for i, (_, n, pc) in enumerate(top):
        ax.text(n / 1e3, i, f"  {pc}%", va="center", color=INK, fontsize=10)
    ax.set_title("Event types (top 10)", loc="left", fontweight="bold")
    ax.set_xlabel("Events (thousands)")
    ax.grid(axis="x", color=GRID); ax.set_axisbelow(True)
    for sp in ("top", "right"): ax.spines[sp].set_visible(False)
    fig.tight_layout(); fig.savefig(f"{OUT}/eda_event_types.png", dpi=160); plt.close(fig)

    fig, ax = plt.subplots(figsize=(8, 3.8))
    ax.plot([r[0] for r in per_hour], [r[1] / 1e3 for r in per_hour], color=BLUE, linewidth=2)
    ax.set_title("Events per hour (UTC)", loc="left", fontweight="bold")
    ax.set_ylabel("Events (thousands)"); ax.set_ylim(bottom=0)
    ax.grid(axis="y", color=GRID); ax.set_axisbelow(True)
    for sp in ("top", "right"): ax.spines[sp].set_visible(False)
    fig.autofmt_xdate(); fig.tight_layout(); fig.savefig(f"{OUT}/eda_events_per_hour.png", dpi=160); plt.close(fig)

    pts = q(con, "SELECT stars, contributor_days FROM repo_period WHERE stars >= 1")
    fig, ax = plt.subplots(figsize=(6.5, 5))
    ax.scatter([p_[0] for p_ in pts], [p_[1] + 1 for p_ in pts], s=9, alpha=0.35, color=BLUE, linewidths=0)
    ax.set_xscale("log"); ax.set_yscale("log")
    ax.set_title("Stars vs. human contributors per repo", loc="left", fontweight="bold")
    ax.set_xlabel("Stars in period (log)"); ax.set_ylabel("Contributor-days + 1 (log)")
    ax.grid(color=GRID); ax.set_axisbelow(True)
    for sp in ("top", "right"): ax.spines[sp].set_visible(False)
    fig.tight_layout(); fig.savefig(f"{OUT}/result_stars_vs_contributors.png", dpi=160); plt.close(fig)

    with open(f"{OUT}/summary.json", "w") as f:
        json.dump(s, f, indent=2, default=str)
    print(json.dumps({k: s[k] for k in ("raw_rows", "duplicate_rows", "clean_events", "repos",
                                        "bot_event_share", "overlap_top50_stars_vs_contributors",
                                        "rank_corr_stars_contributors", "check_events_reconcile")}, indent=2))
    print(f"\nDone. Send me output/summary.json and the 3 PNGs in output/.")


if __name__ == "__main__":
    main()
