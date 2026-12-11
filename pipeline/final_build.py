"""DuckDB serving layer: Spark marts (Parquet) -> 4-week scores -> query results, checks, charts.

Input : data/spark_out/{marts,eda}/   (copied from GCS with gsutil; events are not needed locally)
        data/github/repos.jsonl        (optional, from ingestion/fetch_github.py: repo status today)
Output: data/pulse.duckdb, output/final/summary.json, output/final/queries/*.csv, output/final/*.png,
        output/final/github_candidates.csv (repos to check on GitHub)

Usage:  python pipeline/final_build.py
"""
import csv
import glob
import json
import os

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

SRC = "data/spark_out"
DB = "data/pulse.duckdb"
OUT = "output/final"
GITHUB = "data/github/repos.jsonl"
WINDOW_DAYS = 28
MIN_PRIOR_ACTIVITY = 3          # prior-window maintainers + contributors needed to score a repo
ABANDONED_IF_NO_PUSH_SINCE = "2026-06-01"
CANDIDATE_LIMIT = 4000
STARS_FROM_DUCKDB_PROTOTYPE = 1_701_580   # Aug 18-31, 2025, from the Week 8 DuckDB pipeline

INK, MUTED, BLUE, ORANGE, GRID = "#191919", "#666666", "#257de0", "#f47230", "#e6e6e6"


def q(con, sql):
    return con.execute(sql).fetchall()


def q1(con, sql):
    r = con.execute(sql).fetchall()
    return r[0][0] if r else None


def main():
    os.makedirs(f"{OUT}/queries", exist_ok=True)
    if os.path.exists(DB):
        os.remove(DB)
    con = duckdb.connect(DB)
    s = {}

    # ---------------- load Spark marts ----------------
    for t in ["repo_window", "repo_weekly", "issue_window", "dim_repo", "dim_actor", "fact_issues_slim"]:
        con.execute(f"CREATE TABLE {t} AS SELECT * FROM read_parquet('{SRC}/marts/{t}/*.parquet')")
    con.execute(f"CREATE TABLE events_by_day_type AS SELECT * FROM read_parquet('{SRC}/eda/events_by_day_type/*.parquet')")
    metrics_file = glob.glob(f"{SRC}/eda/run_metrics/*.txt")
    s["spark_run"] = json.loads(open(metrics_file[0]).read()) if metrics_file else {}

    # Only full 28-day windows
    con.execute(f"""
        CREATE TABLE full_windows AS
        SELECT w.window_start FROM (SELECT DISTINCT window_start FROM repo_window) w
        WHERE (SELECT count(DISTINCT dt) FROM events_by_day_type
               WHERE dt >= w.window_start AND dt < w.window_start + INTERVAL {WINDOW_DAYS} DAY) = {WINDOW_DAYS}
    """)

    # ---------------- scores: each window vs. the window exactly 28 days earlier ----------------
    con.execute(f"""
        CREATE TABLE mart_repo_scores AS
        WITH pairs AS (
            SELECT window_start, window_start - INTERVAL {WINDOW_DAYS} DAY AS prev_window FROM full_windows
            WHERE window_start - INTERVAL {WINDOW_DAYS} DAY IN (SELECT window_start FROM full_windows)
        ),
        repos AS (
            SELECT DISTINCT p.window_start, p.prev_window, rw.repo_id
            FROM pairs p JOIN repo_window rw ON rw.window_start IN (p.window_start, p.prev_window)
        )
        SELECT r.repo_id, r.window_start,
            coalesce(c.stars, 0) AS stars,               coalesce(pv.stars, 0) AS stars_prev,
            coalesce(c.contributors, 0) AS contributors, coalesce(pv.contributors, 0) AS contributors_prev,
            coalesce(c.maintainers, 0) AS maintainers,   coalesce(pv.maintainers, 0) AS maintainers_prev,
            coalesce(c.prs_merged, 0) AS prs_merged,     coalesce(pv.prs_merged, 0) AS prs_merged_prev,
            coalesce(c.issues_opened, 0) AS issues_opened, coalesce(c.issues_closed, 0) AS issues_closed,
            ic.median_hours_to_reply, ip.median_hours_to_reply AS median_hours_to_reply_prev,
            ln((coalesce(c.contributors, 0) + 1.0) / (coalesce(pv.contributors, 0) + 1.0))
              + ln((coalesce(c.prs_merged, 0) + 1.0) / (coalesce(pv.prs_merged, 0) + 1.0))        AS momentum_score,
            ln((coalesce(pv.maintainers, 0) + 1.0) / (coalesce(c.maintainers, 0) + 1.0))
              + coalesce(ln((ic.median_hours_to_reply + 1.0) / (ip.median_hours_to_reply + 1.0)), 0)
              + (coalesce(c.issues_opened, 0) - coalesce(c.issues_closed, 0))
                / (coalesce(c.issues_opened, 0) + coalesce(c.issues_closed, 0) + 1.0)            AS risk_score,
            ln((coalesce(c.stars, 0) + 1.0) / (coalesce(pv.stars, 0) + 1.0))                      AS star_growth,
            (coalesce(pv.maintainers, 0) + coalesce(pv.contributors, 0)) >= {MIN_PRIOR_ACTIVITY}  AS is_scored
        FROM repos r
        LEFT JOIN repo_window c   ON c.repo_id = r.repo_id  AND c.window_start = r.window_start
        LEFT JOIN repo_window pv  ON pv.repo_id = r.repo_id AND pv.window_start = r.prev_window
        LEFT JOIN issue_window ic ON ic.repo_id = r.repo_id AND ic.window_start = r.window_start
        LEFT JOIN issue_window ip ON ip.repo_id = r.repo_id AND ip.window_start = r.prev_window
    """)

    # ---------------- GitHub status today (second source) ----------------
    if os.path.exists(GITHUB) and os.path.getsize(GITHUB) > 0:
        con.execute(f"""
            CREATE TABLE github_status AS
            SELECT repo_id, status, full_name, archived, pushed_at, stars_now, language_now, description, topics,
                   (status = 'not_found' OR archived OR pushed_at < TIMESTAMP '{ABANDONED_IF_NO_PUSH_SINCE}') AS abandoned
            FROM read_json('{GITHUB}', format='newline_delimited',
                 columns={{'repo_id':'BIGINT','status':'VARCHAR','full_name':'VARCHAR','archived':'BOOLEAN',
                           'pushed_at':'TIMESTAMP','stars_now':'BIGINT','language_now':'VARCHAR',
                           'description':'VARCHAR','topics':'VARCHAR[]'}})
            QUALIFY row_number() OVER (PARTITION BY repo_id ORDER BY status = 'ok' DESC) = 1
        """)
        s["github_checked"] = q1(con, "SELECT count(*) FROM github_status")
        s["github_abandoned"] = q1(con, "SELECT count(*) FROM github_status WHERE abandoned")
    else:
        con.execute("CREATE TABLE github_status (repo_id BIGINT, abandoned BOOLEAN)")
        s["github_checked"] = 0

    # Repos to check on GitHub: scored, non-fork, some stars, latest window
    con.execute(f"""
        COPY (
            SELECT s.repo_id, r.repo_name, s.stars + s.stars_prev AS stars_8w, round(s.risk_score, 3) AS risk_score
            FROM mart_repo_scores s JOIN dim_repo r USING (repo_id)
            WHERE s.window_start = (SELECT max(window_start) FROM mart_repo_scores)
              AND s.is_scored AND coalesce(r.is_fork, false) = false AND s.stars + s.stars_prev >= 20
            ORDER BY stars_8w DESC LIMIT {CANDIDATE_LIMIT}
        ) TO '{OUT}/github_candidates.csv' (HEADER)
    """)

    # ---------------- checks ----------------
    stars_eda = q1(con, "SELECT sum(events - non_human_events) FROM events_by_day_type WHERE event_type = 'WatchEvent'")
    stars_weekly = q1(con, "SELECT sum(stars) FROM repo_weekly")
    stars_window = q1(con, "SELECT sum(stars) FROM repo_window")
    events_eda = q1(con, "SELECT sum(events) FROM events_by_day_type")
    s["checks"] = {
        "events_spark_count_vs_eda": [s["spark_run"].get("clean_events"), int(events_eda)],
        "stars_eda_vs_weekly_vs_window": [int(stars_eda), int(stars_weekly), int(stars_window)],
    }
    proto = q1(con, "SELECT sum(stars) FROM repo_weekly WHERE week_start IN (DATE '2025-08-18', DATE '2025-08-25')")
    if proto:
        s["checks"]["stars_aug18_31_spark_vs_duckdb_prototype"] = [int(proto), STARS_FROM_DUCKDB_PROTOTYPE]
    s["checks_pass"] = (s["checks"]["events_spark_count_vs_eda"][0] in (None, int(events_eda))
                        and len(set(s["checks"]["stars_eda_vs_weekly_vs_window"])) == 1)

    # ---------------- queries ----------------
    s["windows"] = [str(r[0]) for r in q(con, "SELECT window_start FROM full_windows ORDER BY 1")]
    s["scored_repos_latest"] = q1(con, "SELECT count(*) FROM mart_repo_scores WHERE is_scored AND window_start = (SELECT max(window_start) FROM mart_repo_scores)")
    s["queries"] = {}
    for path in sorted(glob.glob("queries/*.sql")):
        name = os.path.basename(path)[:-4]
        if name.startswith("q6") and not s["github_checked"]:
            s["queries"][name] = "skipped: run ingestion/fetch_github.py first"
            continue
        sql = open(path).read()
        cur = con.execute(sql)
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
        with open(f"{OUT}/queries/{name}.csv", "w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(cols)
            w.writerows(rows)
        s["queries"][name] = [dict(zip(cols, r)) for r in rows[:15]]
        print(f"  {name}: {len(rows)} rows")

    s["corr_star_growth_vs_momentum"] = round(q1(con, """
        SELECT corr(star_growth, momentum_score) FROM mart_repo_scores
        WHERE is_scored AND window_start = (SELECT max(window_start) FROM mart_repo_scores)""") or 0, 3)
    s["corr_star_growth_vs_momentum_20stars"] = round(q1(con, """
        SELECT corr(star_growth, momentum_score) FROM mart_repo_scores
        WHERE is_scored AND stars + stars_prev >= 20 AND window_start = (SELECT max(window_start) FROM mart_repo_scores)""") or 0, 3)

    # ---------------- EDA summary numbers ----------------
    s["non_human_event_share"] = round(q1(con, "SELECT sum(non_human_events) / sum(events) FROM events_by_day_type"), 4)
    s["events_per_day_min_max_mean"] = [int(x) for x in q(con, """
        SELECT min(n), max(n), avg(n) FROM (SELECT dt, sum(events) n FROM events_by_day_type GROUP BY 1)""")[0]]
    s["event_type_mix"] = [{"type": t, "events": int(n), "pct": float(p)} for t, n, p in q(con, """
        SELECT event_type, sum(events), round(100.0 * sum(events) / sum(sum(events)) OVER (), 2)
        FROM events_by_day_type GROUP BY 1 ORDER BY 2 DESC""")]
    s["repo_window_rows"] = q1(con, "SELECT count(*) FROM repo_window")
    s["dim_repo_rows"] = q1(con, "SELECT count(*) FROM dim_repo")
    s["dim_actor_rows"] = q1(con, "SELECT count(*) FROM dim_actor")
    s["fact_issues_rows"] = q1(con, "SELECT count(*) FROM fact_issues_slim")
    s["mart_scores_rows"] = q1(con, "SELECT count(*) FROM mart_repo_scores")

    # ---------------- charts ----------------
    plt.rcParams.update({"font.size": 11, "axes.edgecolor": GRID, "axes.labelcolor": MUTED,
                         "xtick.color": MUTED, "ytick.color": MUTED, "axes.titlecolor": INK})

    def style(ax):
        ax.set_axisbelow(True)
        for sp in ("top", "right"):
            ax.spines[sp].set_visible(False)

    per_day = q(con, "SELECT dt, sum(events), sum(non_human_events) FROM events_by_day_type GROUP BY 1 ORDER BY 1")
    fig, ax = plt.subplots(figsize=(9, 3.8))
    ax.plot([d for d, _, _ in per_day], [n / 1e6 for _, n, _ in per_day], color=BLUE, linewidth=2, label="All events")
    ax.plot([d for d, _, _ in per_day], [(n - b) / 1e6 for _, n, b in per_day], color=ORANGE, linewidth=2, label="Human events")
    ax.set_title("Events per day", loc="left", fontweight="bold"); ax.set_ylabel("Millions"); ax.set_ylim(bottom=0)
    ax.legend(frameon=False, loc="lower left"); ax.grid(axis="y", color=GRID); style(ax)
    fig.autofmt_xdate(); fig.tight_layout(); fig.savefig(f"{OUT}/eda_events_per_day.png", dpi=160); plt.close(fig)

    top = s["event_type_mix"][:8][::-1]
    fig, ax = plt.subplots(figsize=(7.5, 4.2))
    ax.barh([t["type"].replace("Event", "") for t in top], [t["events"] / 1e6 for t in top], color=BLUE, height=0.6)
    for i, t in enumerate(top):
        ax.text(t["events"] / 1e6, i, f"  {t['pct']}%", va="center", color=INK, fontsize=10)
    ax.set_title("Event types (top 8)", loc="left", fontweight="bold"); ax.set_xlabel("Events (millions)")
    ax.grid(axis="x", color=GRID); style(ax)
    fig.tight_layout(); fig.savefig(f"{OUT}/eda_event_types.png", dpi=160); plt.close(fig)

    pts = q(con, """SELECT rw.stars, rw.contributors FROM repo_window rw JOIN dim_repo r USING (repo_id)
                    WHERE rw.window_start = (SELECT max(window_start) FROM full_windows)
                      AND coalesce(r.is_fork, false) = false AND rw.stars >= 5""")
    fig, ax = plt.subplots(figsize=(6.5, 5))
    ax.scatter([x for x, _ in pts], [y + 1 for _, y in pts], s=7, alpha=0.3, color=BLUE, linewidths=0)
    ax.set_xscale("log"); ax.set_yscale("log")
    ax.set_title("Stars vs. human contributors (4 weeks)", loc="left", fontweight="bold")
    ax.set_xlabel("Stars (log)"); ax.set_ylabel("Contributors + 1 (log)"); ax.grid(color=GRID); style(ax)
    fig.tight_layout(); fig.savefig(f"{OUT}/result_stars_vs_contributors.png", dpi=160); plt.close(fig)

    pts = q(con, "SELECT star_growth, momentum_score FROM mart_repo_scores WHERE is_scored AND window_start = (SELECT max(window_start) FROM mart_repo_scores)")
    if pts:
        fig, ax = plt.subplots(figsize=(6.5, 5))
        ax.scatter([x for x, _ in pts], [y for _, y in pts], s=6, alpha=0.2, color=BLUE, linewidths=0)
        ax.axhline(0, color=MUTED, linewidth=0.8); ax.axvline(0, color=MUTED, linewidth=0.8)
        ax.set_title("4-week star growth vs. momentum", loc="left", fontweight="bold")
        ax.set_xlabel("Star growth (log ratio)"); ax.set_ylabel("Momentum score"); ax.grid(color=GRID); style(ax)
        fig.tight_layout(); fig.savefig(f"{OUT}/result_star_growth_vs_momentum.png", dpi=160); plt.close(fig)

    v = s["queries"].get("q6_risk_validation")
    if isinstance(v, list) and v:
        fig, ax = plt.subplots(figsize=(7.5, 4.2))
        xs = [r["quintile"] for r in v]
        ax.bar([x - 0.2 for x in xs], [r["pct_abandoned_by_risk"] for r in v], width=0.38, color=BLUE, label="Grouped by risk score")
        ax.bar([x + 0.2 for x in xs], [r["pct_abandoned_by_star_growth"] for r in v], width=0.38, color=ORANGE, label="Grouped by star growth")
        ax.set_xticks(xs, ["1 (low)", "2", "3", "4", "5 (high)"])
        ax.set_title("Abandoned by Dec 2026 (%), by 2025 quintile", loc="left", fontweight="bold")
        ax.set_ylabel("% abandoned"); ax.legend(frameon=False); ax.grid(axis="y", color=GRID); style(ax)
        fig.tight_layout(); fig.savefig(f"{OUT}/result_risk_validation.png", dpi=160); plt.close(fig)

    with open(f"{OUT}/summary.json", "w") as f:
        json.dump(s, f, indent=2, default=str)
    print(json.dumps({k: s[k] for k in ("windows", "scored_repos_latest", "checks", "checks_pass",
                                        "corr_star_growth_vs_momentum", "github_checked")}, indent=2, default=str))


if __name__ == "__main__":
    main()
