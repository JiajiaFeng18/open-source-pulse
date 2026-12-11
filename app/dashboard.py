"""Open-Source Pulse dashboard.   Run:  streamlit run app/dashboard.py

Reads the DuckDB serving layer (data/pulse.duckdb) and, if MONGODB_URI is set, searches READMEs with Atlas Search.
"""
import json
import os

import altair as alt
import duckdb
import pandas as pd
import streamlit as st

st.set_page_config(page_title="Open-Source Pulse", layout="wide")
BLUE, ORANGE = "#257de0", "#f47230"


@st.cache_resource
def db():
    return duckdb.connect("data/pulse.duckdb", read_only=True)


def df(sql):
    return db().execute(sql).df()


def run_query_file(name):
    return df(open(f"queries/{name}.sql").read())


summary = json.load(open("output/final/summary.json"))
run = summary.get("spark_run", {})
latest = df("SELECT max(window_start) AS w FROM mart_repo_scores")["w"][0]

st.title("Open-Source Pulse")
st.caption("Which open-source projects are really growing, and which are losing their maintainers? "
           f"GH Archive, {len(summary['windows'])} four-week windows from {summary['windows'][0]}; scores compare the window of {latest} with the one before.")

c1, c2, c3, c4 = st.columns(4)
c1.metric("Events processed (Spark)", f"{run.get('clean_events', 0) / 1e6:,.0f}M")
c2.metric("Raw data (gzip JSON)", f"{run.get('bytes', 0) / 1e9:,.0f} GB")
c3.metric("Repos scored", f"{summary['scored_repos_latest']:,}")
c4.metric("Star growth vs. momentum (r)", summary["corr_star_growth_vs_momentum"])

tab1, tab2, tab3, tab4, tab5 = st.tabs(["Stars vs. contributors", "Growing", "At risk", "Did risk predict decline?", "Search READMEs"])

with tab1:
    q1 = run_query_file("q1_stars_vs_contributors").iloc[0]
    st.markdown(f"**{int(q1.overlap_top50)} of 50** top-starred repos are also in the top 50 by human contributors "
                f"(rank correlation {q1.rank_corr_stars_contributors}, {int(q1.universe_repos):,} non-fork repos with ≥ 5 stars).")
    pts = df("""SELECT r.repo_name, rw.stars, rw.contributors + 1 AS contributors_plus_1
                FROM repo_window rw JOIN dim_repo r USING (repo_id)
                WHERE rw.window_start = (SELECT max(window_start) FROM full_windows)
                  AND coalesce(r.is_fork, false) = false AND rw.stars >= 5""")
    st.altair_chart(alt.Chart(pts).mark_circle(size=18, opacity=0.35, color=BLUE).encode(
        x=alt.X("stars", scale=alt.Scale(type="log"), title="Stars in 4 weeks (log)"),
        y=alt.Y("contributors_plus_1", scale=alt.Scale(type="log"), title="Human contributors + 1 (log)"),
        tooltip=["repo_name", "stars", "contributors_plus_1"]).properties(height=420), width="stretch")

with tab2:
    st.subheader("Highest momentum: real contribution growing (≥ 20 stars)")
    st.dataframe(run_query_file("q2_top_momentum"), width="stretch", hide_index=True)
    st.subheader("Share of growing projects by language")
    st.dataframe(run_query_file("q4_language_momentum"), width="stretch", hide_index=True)

with tab3:
    st.subheader("Popular (≥ 50 stars this window) but at risk")
    st.dataframe(run_query_file("q3_popular_but_at_risk"), width="stretch", hide_index=True)
    st.subheader("Issue reply speed by project size")
    st.dataframe(run_query_file("q7_issue_reply_by_size"), width="stretch", hide_index=True)

with tab4:
    if summary.get("github_checked"):
        v = run_query_file("q6_risk_validation")
        long = pd.concat([
            v.assign(group="Grouped by risk score", pct=v.pct_abandoned_by_risk),
            v.assign(group="Grouped by star growth", pct=v.pct_abandoned_by_star_growth)])
        st.markdown(f"{summary['github_checked']:,} repos from summer 2025 checked on GitHub in Dec 2026. "
                    "Abandoned = archived, deleted, or no push since June 2026.")
        st.altair_chart(alt.Chart(long).mark_bar().encode(
            x=alt.X("quintile:O", title="2025 quintile (1 = lowest, 5 = highest)"),
            xOffset="group", y=alt.Y("pct", title="% abandoned by Dec 2026"),
            color=alt.Color("group", scale=alt.Scale(range=[BLUE, ORANGE]), title=None),
            tooltip=["group", "quintile", "pct", "repos"]).properties(height=380), width="stretch")
        st.dataframe(v, hide_index=True)
    else:
        st.info("Run ingestion/fetch_github.py and pipeline/final_build.py to fill this tab.")

with tab5:
    uri = os.environ.get("MONGODB_URI")
    if not uri and os.path.exists(".env"):
        for line in open(".env"):
            if line.startswith("MONGODB_URI="):
                uri = line.split("=", 1)[1].strip().strip('"')
    term = st.text_input("Search READMEs (MongoDB Atlas Search)", "vector database")
    if uri and term:
        from pymongo import MongoClient
        coll = MongoClient(uri)["open_source_pulse"]["repos"]
        hits = list(coll.aggregate([
            {"$search": {"index": "readme_search", "text": {"query": term, "path": ["readme", "description", "topics"]}}},
            {"$limit": 15},
            {"$project": {"_id": 0, "repo_name": 1, "language": 1, "momentum_score": 1, "risk_score": 1,
                          "archived": 1, "claude_category": 1, "score": {"$meta": "searchScore"}}}]))
        st.dataframe(pd.DataFrame(hits), width="stretch", hide_index=True)
    elif not uri:
        st.info("Set MONGODB_URI in .env to enable search.")
