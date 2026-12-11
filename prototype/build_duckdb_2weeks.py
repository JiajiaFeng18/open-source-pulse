"""Raw GH Archive files -> clean Parquet (per day) -> star schema in DuckDB -> scores, EDA, results.

Usage:
    python pipeline/build.py              # processes new days only, then rebuilds all tables
    python pipeline/build.py --rebuild    # reprocess every day from raw

Outputs:
    data/parquet/events/dt=YYYY-MM-DD/events.parquet   clean events, one file per day
    data/gap.duckdb                                     star schema + marts
    output/summary.json                                 every number for the slides
    output/*.png                                        charts
"""
import argparse
import glob
import json
import os
import time

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

RAW_ROOT = "data/raw"
PARQUET_ROOT = "data/parquet/events"
DB = "data/gap.duckdb"
OUT = "output"
INK, MUTED, BLUE, GRID = "#191919", "#666666", "#257de0", "#e6e6e6"

# Rules (documented in docs/decisions.md)
AUTOMATION_EVENTS_PER_DAY = 500   # a "human" login with more than this per active day is automation
MIN_STARS_UNIVERSE = 5            # repos in the stars-vs-contributors comparison
MIN_ACTIVITY_FOR_SCORES = 3       # prior-week maintainers + contributors needed to score a repo
POPULAR_STARS = 50                # "popular" = at least this many stars in the current week
MIN_STARS_RANKINGS = 20           # momentum rankings only for non-fork repos with this many stars in the period


def q(con, sql):
    return con.execute(sql).fetchall()


def q1(con, sql):
    r = con.execute(sql).fetchone()
    return r[0] if r else None


# ----------------------------------------------------------------------
# Step 1: raw JSON -> one Parquet file per day (incremental, idempotent)
# ----------------------------------------------------------------------
FLATTEN_SQL = """
SELECT
    json ->> 'id'                                               AS event_id,
    json ->> 'type'                                             AS event_type,
    CAST(json ->> 'created_at' AS TIMESTAMP)                    AS created_at,
    CAST(json -> 'actor' ->> 'id' AS BIGINT)                    AS actor_id,
    json -> 'actor' ->> 'login'                                 AS actor_login,
    CAST(json -> 'repo' ->> 'id' AS BIGINT)                     AS repo_id,
    json -> 'repo' ->> 'name'                                   AS repo_name,
    json -> 'payload' ->> 'action'                              AS action,
    -- pull requests
    TRY_CAST(coalesce(json -> 'payload' -> 'pull_request' ->> 'number',
                      json -> 'payload' ->> 'number') AS BIGINT) AS pr_number,
    json -> 'payload' -> 'pull_request' ->> 'merged'            AS pr_merged_raw,
    -- issues (IssueCommentEvent on a PR has issue.pull_request set)
    TRY_CAST(json -> 'payload' -> 'issue' ->> 'number' AS BIGINT) AS issue_number,
    (json -> 'payload' -> 'issue' -> 'pull_request') IS NOT NULL AS issue_is_pr,
    -- repo attributes carried inside PR payloads (before Oct 2025)
    json -> 'payload' -> 'pull_request' -> 'base' -> 'repo' ->> 'language' AS repo_language,
    json -> 'payload' -> 'pull_request' -> 'base' -> 'repo' ->> 'fork'     AS repo_fork_raw
FROM read_ndjson_objects('{files}', compression='gzip')
"""


RAW_LOG = "data/parquet/_raw_sizes.json"


def _read_log():
    return json.load(open(RAW_LOG)) if os.path.exists(RAW_LOG) else {}


def process_days(con, rebuild, timings, delete_raw=False):
    days = sorted(d.split("dt=")[1] for d in glob.glob(f"{RAW_ROOT}/dt=*") if glob.glob(f"{d}/*.json.gz"))
    if not days and not glob.glob(f"{PARQUET_ROOT}/*/*.parquet"):
        raise SystemExit("No files in data/raw/. Run ingestion/download.py first.")
    per_day = {}
    for day in days:
        out_dir = f"{PARQUET_ROOT}/dt={day}"
        out = f"{out_dir}/events.parquet"
        n_files = len(glob.glob(f"{RAW_ROOT}/dt={day}/*.json.gz"))
        if os.path.exists(out) and not rebuild:
            print(f"  {day}: already processed, skipped")
            continue
        os.makedirs(out_dir, exist_ok=True)
        t = time.time()
        con.execute(f"""
            COPY (
                SELECT * EXCLUDE (rn) FROM (
                    SELECT *, row_number() OVER (PARTITION BY event_id ORDER BY created_at) AS rn
                    FROM ({FLATTEN_SQL.format(files=f'{RAW_ROOT}/dt={day}/*.json.gz')})
                    WHERE event_id IS NOT NULL AND repo_id IS NOT NULL AND created_at IS NOT NULL
                ) WHERE rn = 1
            ) TO '{out}.tmp' (FORMAT parquet, COMPRESSION zstd)
        """)
        os.replace(f"{out}.tmp", out)  # a crash never leaves a half-written day
        raw_bytes = sum(os.path.getsize(f) for f in glob.glob(f"{RAW_ROOT}/dt={day}/*.json.gz"))
        log = _read_log()
        log[day] = {"raw_files": n_files, "raw_bytes": raw_bytes, "seconds": per_day[day] if False else round(time.time() - t, 1)}
        with open(RAW_LOG, "w") as fh:
            json.dump(log, fh, indent=2)
        if delete_raw:
            for f_ in glob.glob(f"{RAW_ROOT}/dt={day}/*.json.gz"):
                os.remove(f_)
        per_day[day] = round(time.time() - t, 1)
        print(f"  {day}: {n_files} files -> {per_day[day]}s")
    timings["flatten_per_day_seconds"] = per_day
    return days


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--rebuild", action="store_true")
    p.add_argument("--parquet-only", action="store_true", help="only convert new raw days, skip tables")
    p.add_argument("--delete-raw", action="store_true", help="delete a day's raw files once its Parquet is written")
    p.add_argument("--threads", type=int, default=0)
    p.add_argument("--memory", default="")
    a = p.parse_args()

    os.makedirs(OUT, exist_ok=True)
    if os.path.exists(DB) and not a.parquet_only:
        os.remove(DB)  # tables are rebuilt from Parquet every run
    con = duckdb.connect(":memory:" if a.parquet_only else DB)
    if a.threads:
        con.execute(f"SET threads={a.threads}")
    if a.memory:
        con.execute(f"SET memory_limit='{a.memory}'")

    timings, s = {}, {}
    print("1/5 Raw JSON -> daily Parquet ...")
    t0 = time.time()
    process_days(con, a.rebuild, timings, a.delete_raw)
    if a.parquet_only:
        print("Parquet written; tables skipped (--parquet-only).")
        return

    log = _read_log()
    s["flatten_seconds_per_day"] = {d: v.get("seconds") for d, v in log.items()}
    s["raw_files"] = sum(v["raw_files"] for v in log.values())
    s["raw_gb_compressed"] = round(sum(v["raw_bytes"] for v in log.values()) / 1e9, 2)
    s["parquet_gb"] = round(sum(os.path.getsize(f) for f in glob.glob(f"{PARQUET_ROOT}/*/*.parquet")) / 1e9, 2)
    s["fields_kept"] = 14

    con.execute(f"""CREATE VIEW events_clean AS
                    SELECT * FROM read_parquet('{PARQUET_ROOT}/*/*.parquet', hive_partitioning=true)""")
    s["clean_events"] = q1(con, "SELECT count(*) FROM events_clean")
    s["duplicate_ids_across_days"] = s["clean_events"] - q1(con, "SELECT count(DISTINCT event_id) FROM events_clean")

    # ------------------------------------------------------------------
    # Step 2: dimensions
    # ------------------------------------------------------------------
    print("2/5 Dimensions ...")
    con.execute(f"""
        CREATE TABLE dim_actor AS
        WITH a AS (
            SELECT actor_id, arg_max(actor_login, created_at) AS login,
                   count(*) AS events, count(DISTINCT dt) AS active_days
            FROM events_clean GROUP BY actor_id
        )
        SELECT *,
            regexp_matches(lower(login), '(\\[bot\\]$|[-_]bot$)') OR lower(login) IN ('copilot') AS is_bot,
            events / active_days AS events_per_active_day
        FROM a
    """)
    con.execute(f"""
        ALTER TABLE dim_actor ADD COLUMN is_automation BOOLEAN;
        UPDATE dim_actor SET is_automation = (NOT is_bot AND events_per_active_day > {AUTOMATION_EVENTS_PER_DAY});
        ALTER TABLE dim_actor ADD COLUMN is_human BOOLEAN;
        UPDATE dim_actor SET is_human = NOT is_bot AND NOT is_automation;
    """)

    con.execute("""
        CREATE TABLE dim_repo AS
        SELECT repo_id,
               arg_max(repo_name, created_at)                               AS repo_name,   -- latest name
               split_part(arg_max(repo_name, created_at), '/', 1)           AS owner,
               arg_max(repo_language, created_at) FILTER (repo_language IS NOT NULL) AS language,
               arg_max(repo_fork_raw = 'true', created_at) FILTER (repo_fork_raw IS NOT NULL) AS is_fork,
               min(created_at)                                              AS first_seen
        FROM events_clean GROUP BY repo_id
    """)

    con.execute("""
        CREATE TABLE dim_date AS
        SELECT DISTINCT dt AS date_key, CAST(date_trunc('week', dt) AS DATE) AS week_start,
               year(dt) AS year, month(dt) AS month, dayname(dt) AS weekday
        FROM events_clean
    """)

    # ------------------------------------------------------------------
    # Step 3: facts
    # ------------------------------------------------------------------
    print("3/5 Facts ...")
    con.execute("""
        CREATE TABLE fact_events AS
        SELECT e.event_id, e.repo_id, e.actor_id, e.dt AS date_key, e.created_at,
               e.event_type, e.action, e.pr_number, e.issue_number, e.issue_is_pr,
               (e.pr_merged_raw = 'true') AS pr_merged,
               a.is_bot, a.is_automation, a.is_human,
               -- role flags, used by every downstream table
               (a.is_human AND e.event_type IN ('PushEvent', 'PullRequestEvent', 'PullRequestReviewEvent'))
                   AS is_contribution,
               (a.is_human AND (e.event_type = 'PushEvent'
                   OR (e.event_type = 'PullRequestEvent' AND e.action = 'closed' AND e.pr_merged_raw = 'true')
                   OR (e.event_type = 'IssuesEvent' AND e.action = 'closed')))
                   AS is_maintainer_action
        FROM events_clean e JOIN dim_actor a USING (actor_id)
    """)

    # One row per issue opened in the period: when did a human (not the author) first reply?
    con.execute("""
        CREATE TABLE fact_issues AS
        WITH opened AS (
            SELECT repo_id, issue_number, min(created_at) AS opened_at, arg_min(actor_id, created_at) AS opener_id
            FROM fact_events
            WHERE event_type = 'IssuesEvent' AND action = 'opened' AND issue_number IS NOT NULL
            GROUP BY 1, 2
        ),
        replies AS (
            SELECT f.repo_id, f.issue_number, f.created_at, f.actor_id
            FROM fact_events f
            WHERE f.event_type = 'IssueCommentEvent' AND NOT f.issue_is_pr AND f.is_human
        ),
        closes AS (
            SELECT repo_id, issue_number, min(created_at) AS closed_at
            FROM fact_events WHERE event_type = 'IssuesEvent' AND action = 'closed' GROUP BY 1, 2
        )
        SELECT o.repo_id, o.issue_number, o.opened_at, CAST(o.opened_at AS DATE) AS date_key, o.opener_id,
               min(r.created_at) AS first_response_at,
               date_diff('minute', o.opened_at, min(r.created_at)) / 60.0 AS hours_to_first_response,
               any_value(c.closed_at) AS closed_at
        FROM opened o
        LEFT JOIN replies r ON r.repo_id = o.repo_id AND r.issue_number = o.issue_number
                           AND r.created_at > o.opened_at AND r.actor_id <> o.opener_id
        LEFT JOIN closes c ON c.repo_id = o.repo_id AND c.issue_number = o.issue_number AND c.closed_at >= o.opened_at
        GROUP BY o.repo_id, o.issue_number, o.opened_at, o.opener_id
    """)

    con.execute("""
        CREATE TABLE fact_repo_daily AS
        SELECT repo_id, date_key,
            count(*)                                                                         AS total_events,
            count(*) FILTER (NOT is_human)                                                   AS non_human_events,
            count(*) FILTER (event_type = 'WatchEvent' AND is_human)                         AS stars,
            count(*) FILTER (event_type = 'ForkEvent'  AND is_human)                         AS forks,
            count(*) FILTER (event_type = 'PushEvent')                                       AS pushes,
            count(*) FILTER (event_type = 'PullRequestEvent' AND action = 'opened')          AS prs_opened,
            count(*) FILTER (event_type = 'PullRequestEvent' AND action = 'closed' AND pr_merged) AS prs_merged,
            count(*) FILTER (event_type = 'IssuesEvent' AND action = 'opened')               AS issues_opened,
            count(*) FILTER (event_type = 'IssuesEvent' AND action = 'closed')               AS issues_closed,
            count(DISTINCT actor_id) FILTER (is_contribution)                                AS contributors,
            count(DISTINCT actor_id) FILTER (is_maintainer_action)                           AS maintainers
        FROM fact_events GROUP BY repo_id, date_key
    """)

    # ------------------------------------------------------------------
    # Step 4: weekly mart and scores (full weeks only; distinct people counted per week)
    # ------------------------------------------------------------------
    print("4/5 Weekly mart and scores ...")
    con.execute("""
        CREATE TABLE full_weeks AS
        SELECT week_start FROM dim_date GROUP BY 1 HAVING count(*) = 7
    """)
    con.execute("""
        CREATE TABLE mart_repo_weekly AS
        WITH ev AS (
            SELECT f.*, d.week_start FROM fact_events f JOIN dim_date d USING (date_key)
            WHERE d.week_start IN (SELECT week_start FROM full_weeks)
        ),
        iss AS (
            SELECT i.repo_id, d.week_start,
                   median(hours_to_first_response)                                   AS median_hours_to_response,
                   avg(coalesce(hours_to_first_response <= 48, false)::INT)          AS share_answered_48h,
                   count(*)                                                          AS issues_tracked
            FROM fact_issues i JOIN dim_date d USING (date_key)
            WHERE d.week_start IN (SELECT week_start FROM full_weeks)
            GROUP BY 1, 2
        )
        SELECT ev.repo_id, ev.week_start,
            count(*) FILTER (event_type = 'WatchEvent' AND is_human)                         AS stars,
            count(DISTINCT actor_id) FILTER (is_contribution)                                AS contributors,
            count(DISTINCT actor_id) FILTER (is_maintainer_action)                           AS maintainers,
            count(*) FILTER (event_type = 'PullRequestEvent' AND action = 'closed' AND pr_merged) AS prs_merged,
            count(*) FILTER (event_type = 'IssuesEvent' AND action = 'opened')               AS issues_opened,
            count(*) FILTER (event_type = 'IssuesEvent' AND action = 'closed')               AS issues_closed,
            any_value(iss.median_hours_to_response)                                          AS median_hours_to_response,
            any_value(iss.share_answered_48h)                                                AS share_answered_48h
        FROM ev LEFT JOIN iss ON iss.repo_id = ev.repo_id AND iss.week_start = ev.week_start
        GROUP BY ev.repo_id, ev.week_start
    """)

    # Compare each week with the week exactly 7 days earlier (date join, not "7 rows back").
    # Repos with no activity last week get zeros, not a missing row.
    con.execute(f"""
        CREATE TABLE mart_repo_scores AS
        WITH pairs AS (
            SELECT w.week_start AS week_start, w.week_start - INTERVAL 7 DAY AS prev_week
            FROM full_weeks w WHERE (w.week_start - INTERVAL 7 DAY) IN (SELECT week_start FROM full_weeks)
        ),
        repos AS (
            SELECT DISTINCT p.week_start, p.prev_week, m.repo_id
            FROM pairs p JOIN mart_repo_weekly m ON m.week_start IN (p.week_start, p.prev_week)
        )
        SELECT r.repo_id, r.week_start,
            coalesce(c.stars, 0) AS stars, coalesce(pv.stars, 0) AS stars_prev,
            coalesce(c.contributors, 0) AS contributors, coalesce(pv.contributors, 0) AS contributors_prev,
            coalesce(c.maintainers, 0) AS maintainers, coalesce(pv.maintainers, 0) AS maintainers_prev,
            coalesce(c.prs_merged, 0) AS prs_merged, coalesce(pv.prs_merged, 0) AS prs_merged_prev,
            coalesce(c.issues_opened, 0) AS issues_opened, coalesce(c.issues_closed, 0) AS issues_closed,
            c.median_hours_to_response, pv.median_hours_to_response AS median_hours_to_response_prev,
            -- Momentum: growth in real contribution (log ratios, +1 smoothing)
            ln((coalesce(c.contributors, 0) + 1.0) / (coalesce(pv.contributors, 0) + 1.0))
              + ln((coalesce(c.prs_merged, 0) + 1.0) / (coalesce(pv.prs_merged, 0) + 1.0)) AS momentum_score,
            -- Maintenance risk: fewer maintainers + slower first replies + issues piling up
            ln((coalesce(pv.maintainers, 0) + 1.0) / (coalesce(c.maintainers, 0) + 1.0))
              + coalesce(ln((c.median_hours_to_response + 1.0) / (pv.median_hours_to_response + 1.0)), 0)
              + (coalesce(c.issues_opened, 0) - coalesce(c.issues_closed, 0))
                / (coalesce(c.issues_opened, 0) + coalesce(c.issues_closed, 0) + 1.0)     AS risk_score,
            ln((coalesce(c.stars, 0) + 1.0) / (coalesce(pv.stars, 0) + 1.0))               AS star_growth,
            (coalesce(pv.maintainers, 0) + coalesce(pv.contributors, 0)) >= {MIN_ACTIVITY_FOR_SCORES} AS is_scored
        FROM repos r
        LEFT JOIN mart_repo_weekly c  ON c.repo_id = r.repo_id  AND c.week_start = r.week_start
        LEFT JOIN mart_repo_weekly pv ON pv.repo_id = r.repo_id AND pv.week_start = r.prev_week
    """)

    # ------------------------------------------------------------------
    # Step 5: checks, EDA, results
    # ------------------------------------------------------------------
    print("5/5 Checks, EDA, results ...")
    s["days"] = [str(r[0]) for r in q(con, "SELECT date_key FROM dim_date ORDER BY 1")]
    s["full_weeks"] = [str(r[0]) for r in q(con, "SELECT week_start FROM full_weeks ORDER BY 1")]
    s["row_counts"] = {t: q1(con, f"SELECT count(*) FROM {t}") for t in
                       ["fact_events", "fact_issues", "dim_repo", "dim_actor", "dim_date",
                        "fact_repo_daily", "mart_repo_weekly", "mart_repo_scores"]}
    s["scored_repos"] = q1(con, "SELECT count(*) FROM mart_repo_scores WHERE is_scored")
    s["null_counts_key_fields"] = q(con, """SELECT count(*) FILTER (actor_id IS NULL), count(*) FILTER (repo_name IS NULL),
                                                  count(*) FILTER (event_type IS NULL) FROM events_clean""")[0]

    # Number checks
    stars_a = q1(con, "SELECT count(*) FROM fact_events WHERE event_type='WatchEvent' AND is_human")
    stars_b = q1(con, "SELECT sum(stars) FROM fact_repo_daily")
    stars_c = q1(con, "SELECT sum(stars) FROM mart_repo_weekly")
    stars_d = q1(con, """SELECT sum(r.stars) FROM fact_repo_daily r JOIN dim_date d USING (date_key)
                         WHERE d.week_start IN (SELECT week_start FROM full_weeks)""")
    s["checks"] = {
        "events_fact_vs_daily": [s["clean_events"], int(q1(con, "SELECT sum(total_events) FROM fact_repo_daily"))],
        "stars_fact_vs_daily": [stars_a, int(stars_b)],
        "stars_daily_vs_weekly_full_weeks": [int(stars_d), int(stars_c or 0)],
    }
    s["checks_pass"] = all(v[0] == v[1] for v in s["checks"].values())

    # Accounts
    s["actors"] = s["row_counts"]["dim_actor"]
    s["bot_actors"] = q1(con, "SELECT count(*) FROM dim_actor WHERE is_bot")
    s["automation_actors"] = q1(con, "SELECT count(*) FROM dim_actor WHERE is_automation")
    s["non_human_event_share"] = round(q1(con, "SELECT avg((NOT is_human)::INT) FROM fact_events"), 4)
    s["automation_examples"] = [r[0] for r in q(con, "SELECT login FROM dim_actor WHERE is_automation ORDER BY events DESC LIMIT 5")]
    s["renamed_repos"] = q1(con, "SELECT count(*) FROM (SELECT repo_id FROM events_clean GROUP BY 1 HAVING count(DISTINCT repo_name) > 1)")
    s["repos_with_language"] = q1(con, "SELECT count(*) FROM dim_repo WHERE language IS NOT NULL")
    s["repos_known_fork"] = q1(con, "SELECT count(*) FROM dim_repo WHERE is_fork")

    s["event_type_mix"] = [{"type": t, "events": n, "pct": float(pc)} for t, n, pc in q(con, """
        SELECT event_type, count(*), round(100.0 * count(*) / sum(count(*)) OVER (), 2)
        FROM fact_events GROUP BY 1 ORDER BY 2 DESC""")]
    per_day = q(con, "SELECT date_key, count(*) FROM fact_events GROUP BY 1 ORDER BY 1")
    s["events_per_day"] = {str(d): n for d, n in per_day}
    s["events_per_repo"] = dict(zip(["p50", "p90", "p99", "max"], [float(x) for x in q(con, """
        SELECT quantile_cont(n, 0.5), quantile_cont(n, 0.9), quantile_cont(n, 0.99), max(n)
        FROM (SELECT repo_id, count(*) n FROM fact_events GROUP BY 1)""")[0]]))
    s["issues"] = dict(zip(["opened", "answered", "median_hours_answered", "share_answered_48h"], q(con, """
        SELECT count(*), count(first_response_at), median(hours_to_first_response),
               round(avg(coalesce(hours_to_first_response <= 48, false)::INT), 3) FROM fact_issues""")[0]))
    s["issues_human_opened_starred_repos"] = dict(zip(["opened", "answered_share", "share_answered_48h", "median_hours_answered"], q(con, f"""
        WITH starred AS (SELECT repo_id FROM fact_repo_daily GROUP BY 1 HAVING sum(stars) >= {MIN_STARS_UNIVERSE})
        SELECT count(*), round(avg((i.first_response_at IS NOT NULL)::INT), 3),
               round(avg(coalesce(i.hours_to_first_response <= 48, false)::INT), 3), median(i.hours_to_first_response)
        FROM fact_issues i JOIN dim_actor a ON a.actor_id = i.opener_id
        WHERE a.is_human AND i.repo_id IN (SELECT repo_id FROM starred)""")[0]))
    s["issues_opened_by_repo_owner_share"] = round(q1(con, """
        SELECT avg((lower(a.login) = lower(r.owner))::INT)
        FROM fact_issues i JOIN dim_actor a ON a.actor_id = i.opener_id JOIN dim_repo r USING (repo_id)"""), 3)
    s["issues_opened_by_non_human_share"] = round(q1(con, """
        SELECT avg((NOT a.is_human)::INT) FROM fact_issues i JOIN dim_actor a ON a.actor_id = i.opener_id"""), 3)
    s["top_languages"] = [{"language": l, "repos": n} for l, n in q(con, """
        SELECT language, count(*) FROM dim_repo WHERE language IS NOT NULL GROUP BY 1 ORDER BY 2 DESC LIMIT 10""")]

    # Result 1: in real projects (not forks, >= N stars), do stars and contributors agree?
    con.execute(f"""
        CREATE TEMP TABLE universe AS
        SELECT d.repo_id, r.repo_name, r.language, sum(stars) AS stars,
               (SELECT count(DISTINCT actor_id) FROM fact_events f WHERE f.repo_id = d.repo_id AND f.is_contribution) AS contributors,
               sum(prs_merged) AS prs_merged
        FROM fact_repo_daily d JOIN dim_repo r USING (repo_id)
        WHERE coalesce(r.is_fork, false) = false
        GROUP BY 1, 2, 3 HAVING sum(stars) >= {MIN_STARS_UNIVERSE}
    """)
    s["universe_repos"] = q1(con, "SELECT count(*) FROM universe")
    s["overlap_top50"] = q1(con, """
        SELECT count(*) FROM (
          SELECT * FROM (SELECT repo_id FROM universe ORDER BY stars DESC LIMIT 50)
          INTERSECT
          SELECT * FROM (SELECT repo_id FROM universe ORDER BY contributors DESC LIMIT 50))""")
    s["top50_starred_zero_contributors"] = q1(con, """
        SELECT count(*) FROM (SELECT * FROM universe ORDER BY stars DESC LIMIT 50) WHERE contributors = 0""")
    s["rank_corr_stars_contributors"] = round(q1(con, """
        SELECT corr(rs, rc) FROM (SELECT rank() OVER (ORDER BY stars) rs, rank() OVER (ORDER BY contributors) rc FROM universe)"""), 3)
    s["top_by_stars"] = [dict(zip(["repo", "language", "stars", "contributors", "prs_merged"], r)) for r in q(con, """
        SELECT repo_name, language, stars, contributors, prs_merged FROM universe ORDER BY stars DESC LIMIT 10""")]
    s["top_by_contributors"] = [dict(zip(["repo", "language", "contributors", "stars", "prs_merged"], r)) for r in q(con, """
        SELECT repo_name, language, contributors, stars, prs_merged FROM universe ORDER BY contributors DESC LIMIT 10""")]

    # Result 2: week over week, does star growth track momentum?
    if s["scored_repos"]:
        s["corr_star_growth_vs_momentum"] = round(q1(con, """
            SELECT corr(star_growth, momentum_score) FROM mart_repo_scores WHERE is_scored"""), 3)
        s["top_momentum"] = [dict(zip(["repo", "momentum", "contributors_prev", "contributors", "stars"], r)) for r in q(con, f"""
            SELECT r.repo_name, round(s.momentum_score, 2), s.contributors_prev, s.contributors, s.stars
            FROM mart_repo_scores s JOIN dim_repo r USING (repo_id)
            JOIN (SELECT repo_id, sum(stars) AS period_stars FROM fact_repo_daily GROUP BY 1) ps USING (repo_id)
            WHERE s.is_scored AND coalesce(r.is_fork, false) = false AND ps.period_stars >= {MIN_STARS_RANKINGS}
            ORDER BY s.momentum_score DESC LIMIT 10""")]
        s["corr_star_growth_vs_momentum_starred"] = round(q1(con, f"""
            SELECT corr(star_growth, momentum_score) FROM mart_repo_scores m
            JOIN (SELECT repo_id, sum(stars) AS period_stars FROM fact_repo_daily GROUP BY 1) ps USING (repo_id)
            WHERE m.is_scored AND ps.period_stars >= {MIN_STARS_RANKINGS}"""), 3)
        s["scored_starred_repos"] = q1(con, f"""
            SELECT count(*) FROM mart_repo_scores m
            JOIN (SELECT repo_id, sum(stars) AS period_stars FROM fact_repo_daily GROUP BY 1) ps USING (repo_id)
            WHERE m.is_scored AND ps.period_stars >= {MIN_STARS_RANKINGS}""")
        s["score_quantiles"] = dict(zip(["momentum_p10_p50_p90", "risk_p10_p50_p90"], q(con, """
            SELECT quantile_cont(momentum_score, [0.1, 0.5, 0.9]), quantile_cont(risk_score, [0.1, 0.5, 0.9])
            FROM mart_repo_scores WHERE is_scored""")[0]))
        s["popular_but_risky"] = [dict(zip(["repo", "stars", "risk", "maintainers_prev", "maintainers",
                                            "hours_to_reply", "issues_opened", "issues_closed"], r)) for r in q(con, f"""
            SELECT r.repo_name, stars, round(risk_score, 2), maintainers_prev, maintainers,
                   round(median_hours_to_response, 1), issues_opened, issues_closed
            FROM mart_repo_scores s JOIN dim_repo r USING (repo_id)
            WHERE is_scored AND stars >= {POPULAR_STARS} ORDER BY risk_score DESC LIMIT 10""")]
        s["popular_scored_repos"] = q1(con, f"SELECT count(*) FROM mart_repo_scores WHERE is_scored AND stars >= {POPULAR_STARS}")

    # ---------------- charts ----------------
    plt.rcParams.update({"font.size": 11, "axes.edgecolor": GRID, "axes.labelcolor": MUTED,
                         "xtick.color": MUTED, "ytick.color": MUTED, "axes.titlecolor": INK})

    def style(ax):
        ax.set_axisbelow(True)
        for sp in ("top", "right"):
            ax.spines[sp].set_visible(False)

    top = s["event_type_mix"][:10][::-1]
    fig, ax = plt.subplots(figsize=(8, 4.5))
    ax.barh([t["type"] for t in top], [t["events"] / 1e6 for t in top], color=BLUE, height=0.6)
    for i, t in enumerate(top):
        ax.text(t["events"] / 1e6, i, f"  {t['pct']}%", va="center", color=INK, fontsize=10)
    ax.set_title("Event types (top 10)", loc="left", fontweight="bold"); ax.set_xlabel("Events (millions)")
    ax.grid(axis="x", color=GRID); style(ax)
    fig.tight_layout(); fig.savefig(f"{OUT}/eda_event_types.png", dpi=160); plt.close(fig)

    fig, ax = plt.subplots(figsize=(8, 3.8))
    ax.plot([d for d, _ in per_day], [n / 1e6 for _, n in per_day], color=BLUE, linewidth=2, marker="o", markersize=4)
    ax.set_title("Events per day", loc="left", fontweight="bold"); ax.set_ylabel("Events (millions)"); ax.set_ylim(bottom=0)
    ax.grid(axis="y", color=GRID); style(ax)
    fig.autofmt_xdate(); fig.tight_layout(); fig.savefig(f"{OUT}/eda_events_per_day.png", dpi=160); plt.close(fig)

    pts = q(con, "SELECT stars, contributors FROM universe")
    fig, ax = plt.subplots(figsize=(6.5, 5))
    ax.scatter([x for x, _ in pts], [y + 1 for _, y in pts], s=9, alpha=0.35, color=BLUE, linewidths=0)
    ax.set_xscale("log"); ax.set_yscale("log")
    ax.set_title("Stars vs. human contributors (non-fork repos)", loc="left", fontweight="bold")
    ax.set_xlabel("Stars in period (log)"); ax.set_ylabel("Contributors + 1 (log)")
    ax.grid(color=GRID); style(ax)
    fig.tight_layout(); fig.savefig(f"{OUT}/result_stars_vs_contributors.png", dpi=160); plt.close(fig)

    if s["scored_repos"]:
        pts = q(con, "SELECT star_growth, momentum_score FROM mart_repo_scores WHERE is_scored")
        fig, ax = plt.subplots(figsize=(6.5, 5))
        ax.scatter([x for x, _ in pts], [y for _, y in pts], s=7, alpha=0.25, color=BLUE, linewidths=0)
        ax.axhline(0, color=MUTED, linewidth=0.8); ax.axvline(0, color=MUTED, linewidth=0.8)
        ax.set_title("Week-over-week: star growth vs. momentum", loc="left", fontweight="bold")
        ax.set_xlabel("Star growth (log ratio)"); ax.set_ylabel("Momentum score")
        ax.grid(color=GRID); style(ax)
        fig.tight_layout(); fig.savefig(f"{OUT}/result_star_growth_vs_momentum.png", dpi=160); plt.close(fig)

    timings["total_seconds"] = round(time.time() - t0, 1)
    s["timings"] = timings
    with open(f"{OUT}/summary.json", "w") as f:
        json.dump(s, f, indent=2, default=str)
    print(json.dumps({k: s.get(k) for k in ("clean_events", "row_counts", "scored_repos", "checks_pass",
                                            "overlap_top50", "corr_star_growth_vs_momentum")}, indent=2, default=str))
    print("\nDone.")


if __name__ == "__main__":
    main()
