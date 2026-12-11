"""Open-Source Pulse: GH Archive -> Spark -> Parquet + marts.

Runs on a Dataproc cluster (or locally for testing). One job does it all:
  1. Ingest   : every task downloads hourly GH Archive files itself (distributed download),
                parses the JSON and keeps 14 fields. Nothing goes through a laptop.
  2. Store    : clean, deduplicated events written as Parquet, partitioned by day.
  3. Transform: actor classes (bot / automation / human), repo dimension,
                repo x 4-week window marts, issue response marts, EDA tables.

Example (Dataproc):
  gcloud dataproc jobs submit pyspark spark/gharchive_job.py --cluster gap-cluster --region us-central1 \
      -- --start 2025-07-07 --days 56 --out gs://BUCKET/gap

Example (local test):
  spark-submit spark/gharchive_job.py --start 2025-08-18 --days 14 --out data/spark_out \
      --base-url http://localhost:8000
"""
import argparse
import datetime as dt
import gzip
import io
import json
import time
import urllib.request

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

AUTOMATION_EVENTS_PER_DAY = 500
WINDOW_DAYS = 28

SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("created_at_raw", T.StringType()),
    T.StructField("actor_id", T.LongType()),
    T.StructField("actor_login", T.StringType()),
    T.StructField("repo_id", T.LongType()),
    T.StructField("repo_name", T.StringType()),
    T.StructField("action", T.StringType()),
    T.StructField("pr_number", T.LongType()),
    T.StructField("pr_merged", T.BooleanType()),
    T.StructField("issue_number", T.LongType()),
    T.StructField("issue_is_pr", T.BooleanType()),
    T.StructField("repo_language", T.StringType()),
    T.StructField("repo_fork", T.BooleanType()),
])


def _int(x):
    try:
        return int(x) if x is not None else None
    except (TypeError, ValueError):
        return None


HEADERS = {"User-Agent": "open-source-pulse/1.0 (course project; python-urllib)", "Accept": "*/*"}


def download(url, attempts=4):
    """Return the file bytes, or raise the last error."""
    last = None
    for attempt in range(attempts):
        try:
            req = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.urlopen(req, timeout=120) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(3 * (attempt + 1))
    raise last


def fetch_and_parse(hour_key, base_url, stats):
    """Download one hourly file (with retries) and yield flat rows. Runs on the executors."""
    day, h = hour_key
    url = f"{base_url}/{day}-{h}.json.gz"
    try:
        data = download(url)
    except Exception:  # noqa: BLE001
        stats["failed"].add(1)
        return
    stats["files"].add(1)
    stats["bytes"].add(len(data))
    yield from parse_bytes(data, stats)


def parse_bytes(data, stats=None):
    with gzip.GzipFile(fileobj=io.BytesIO(data)) as gz:
        for line in io.TextIOWrapper(gz, encoding="utf-8"):
            try:
                e = json.loads(line)
            except ValueError:
                if stats:
                    stats["bad_lines"].add(1)
                continue
            if stats:
                stats["raw_rows"].add(1)
            actor, repo, pl = e.get("actor") or {}, e.get("repo") or {}, e.get("payload") or {}
            pr = pl.get("pull_request") or {}
            issue = pl.get("issue") or {}
            base_repo = (pr.get("base") or {}).get("repo") or {}
            merged = pr.get("merged")
            fork = base_repo.get("fork")
            yield (
                str(e.get("id")) if e.get("id") is not None else None,
                e.get("type"),
                e.get("created_at"),
                _int(actor.get("id")),
                actor.get("login"),
                _int(repo.get("id")),
                repo.get("name"),
                pl.get("action"),
                _int(pr.get("number", pl.get("number"))),
                merged if isinstance(merged, bool) else None,
                _int(issue.get("number")),
                ("pull_request" in issue) if issue else None,
                base_repo.get("language"),
                fork if isinstance(fork, bool) else None,
            )


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--start", required=True, help="first day, a Monday, YYYY-MM-DD")
    p.add_argument("--days", type=int, default=56, help="multiple of 28 for full 4-week windows")
    p.add_argument("--out", required=True, help="output root, e.g. gs://bucket/gap")
    p.add_argument("--base-url", default="https://data.gharchive.org")
    p.add_argument("--hours", type=int, nargs="*", default=list(range(24)))
    a = p.parse_args()

    spark = SparkSession.builder.appName("open-source-pulse").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    sc = spark.sparkContext
    t0 = time.time()
    metrics = {"start": a.start, "days": a.days, "window_days": WINDOW_DAYS,
               "default_parallelism": sc.defaultParallelism}

    start = dt.date.fromisoformat(a.start)
    hours = [((start + dt.timedelta(days=i)).isoformat(), h) for i in range(a.days) for h in a.hours]
    stats = {k: sc.accumulator(0) for k in ("files", "bytes", "raw_rows", "bad_lines", "failed")}
    base_url = a.base_url

    # ---------------- 0. Probe: fail in seconds, not after an hour ----------------
    probe_url = f"{base_url}/{hours[0][0]}-{hours[0][1]}.json.gz"
    probe_rows = sum(1 for _ in parse_bytes(download(probe_url, attempts=2)))
    print(f"PROBE {probe_url}: {probe_rows} rows")
    if probe_rows == 0:
        raise SystemExit(f"Probe file {probe_url} parsed to 0 rows; stopping before the full run.")

    # ---------------- 1-2. Ingest + store ----------------
    rdd = sc.parallelize(hours, numSlices=len(hours)).flatMap(lambda hk: fetch_and_parse(hk, base_url, stats))
    raw = spark.createDataFrame(rdd, SCHEMA)
    events = (raw
              .withColumn("created_at", F.to_timestamp("created_at_raw", "yyyy-MM-dd'T'HH:mm:ss'Z'"))
              .drop("created_at_raw")
              .where(F.col("event_id").isNotNull() & F.col("repo_id").isNotNull() & F.col("created_at").isNotNull())
              .dropDuplicates(["event_id"])
              .withColumn("dt", F.to_date("created_at")))
    t = time.time()
    events.write.mode("overwrite").partitionBy("dt").parquet(f"{a.out}/events")
    metrics["ingest_and_write_parquet_seconds"] = round(time.time() - t, 1)
    metrics.update({k: v.value for k, v in stats.items()})
    metrics["hour_files_expected"] = len(hours)
    print("INGEST", {k: metrics[k] for k in ("files", "failed", "raw_rows", "bytes")})
    if metrics["files"] < 0.95 * len(hours):
        raise SystemExit(f"Only {metrics['files']} of {len(hours)} hour files downloaded; stopping.")

    # Re-read the stored Parquet: every later step scans columnar files, not JSON
    ev = spark.read.parquet(f"{a.out}/events")
    t = time.time()
    metrics["clean_events"] = ev.count()
    metrics["duplicates_removed"] = metrics["raw_rows"] - metrics["clean_events"]

    # ---------------- 3. Transform ----------------
    actors = (ev.groupBy("actor_id")
              .agg(F.max_by("actor_login", "created_at").alias("login"),
                   F.count("*").alias("events"),
                   F.countDistinct("dt").alias("active_days"))
              .withColumn("is_bot", F.lower("login").rlike(r"(\[bot\]$|[-_]bot$)") | (F.lower("login") == "copilot"))
              .withColumn("is_automation", (~F.col("is_bot")) & (F.col("events") / F.col("active_days") > AUTOMATION_EVENTS_PER_DAY))
              .withColumn("is_human", ~F.col("is_bot") & ~F.col("is_automation")))
    actors.write.mode("overwrite").parquet(f"{a.out}/marts/dim_actor")
    actors = spark.read.parquet(f"{a.out}/marts/dim_actor")

    win_start = F.date_add(F.lit(a.start).cast("date"),
                           (F.floor(F.datediff("dt", F.lit(a.start).cast("date")) / WINDOW_DAYS) * WINDOW_DAYS).cast("int"))
    fe = (ev.join(actors.select("actor_id", "is_bot", "is_automation", "is_human"), "actor_id")
          .withColumn("week_start", F.date_trunc("week", "dt").cast("date"))
          .withColumn("window_start", win_start)
          .withColumn("is_contribution", F.col("is_human") & F.col("event_type").isin("PushEvent", "PullRequestEvent", "PullRequestReviewEvent"))
          .withColumn("is_maintainer_action", F.col("is_human") & (
              (F.col("event_type") == "PushEvent")
              | ((F.col("event_type") == "PullRequestEvent") & (F.col("action") == "closed") & F.coalesce(F.col("pr_merged"), F.lit(False)))
              | ((F.col("event_type") == "IssuesEvent") & (F.col("action") == "closed")))))

    dim_repo = (ev.groupBy("repo_id")
                .agg(F.max_by("repo_name", "created_at").alias("repo_name"),
                     F.max_by("repo_language", F.when(F.col("repo_language").isNotNull(), F.col("created_at"))).alias("language"),
                     F.max_by("repo_fork", F.when(F.col("repo_fork").isNotNull(), F.col("created_at"))).alias("is_fork"),
                     F.countDistinct("repo_name").alias("names_seen"),
                     F.min("created_at").alias("first_seen"), F.max("created_at").alias("last_seen"))
                .withColumn("owner", F.split("repo_name", "/").getItem(0)))
    dim_repo.write.mode("overwrite").parquet(f"{a.out}/marts/dim_repo")

    def activity_aggs():
        c = F.col
        return [
            F.count("*").alias("events"),
            F.sum((~c("is_human")).cast("int")).alias("non_human_events"),
            F.sum(((c("event_type") == "WatchEvent") & c("is_human")).cast("int")).alias("stars"),
            F.sum(((c("event_type") == "ForkEvent") & c("is_human")).cast("int")).alias("forks"),
            F.sum(((c("event_type") == "PullRequestEvent") & (c("action") == "opened")).cast("int")).alias("prs_opened"),
            F.sum(((c("event_type") == "PullRequestEvent") & (c("action") == "closed") & F.coalesce(c("pr_merged"), F.lit(False))).cast("int")).alias("prs_merged"),
            F.sum(((c("event_type") == "IssuesEvent") & (c("action") == "opened")).cast("int")).alias("issues_opened"),
            F.sum(((c("event_type") == "IssuesEvent") & (c("action") == "closed")).cast("int")).alias("issues_closed"),
            F.countDistinct(F.when(c("is_contribution"), c("actor_id"))).alias("contributors"),
            F.countDistinct(F.when(c("is_maintainer_action"), c("actor_id"))).alias("maintainers"),
        ]

    keep = "stars + forks + prs_opened + prs_merged + issues_opened + issues_closed + contributors + maintainers > 0"
    fe.groupBy("repo_id", "window_start").agg(*activity_aggs()).where(keep) \
      .write.mode("overwrite").parquet(f"{a.out}/marts/repo_window")
    fe.groupBy("repo_id", "week_start").agg(*activity_aggs()).where(keep) \
      .write.mode("overwrite").parquet(f"{a.out}/marts/repo_weekly")

    # Issues: first reply by a human who is not the author
    opened = (fe.where((F.col("event_type") == "IssuesEvent") & (F.col("action") == "opened") & F.col("issue_number").isNotNull())
              .groupBy("repo_id", "issue_number")
              .agg(F.min("created_at").alias("opened_at"), F.min_by("actor_id", "created_at").alias("opener_id")))
    replies = (fe.where((F.col("event_type") == "IssueCommentEvent") & (~F.coalesce(F.col("issue_is_pr"), F.lit(False))) & F.col("is_human"))
               .select("repo_id", "issue_number", F.col("created_at").alias("reply_at"), F.col("actor_id").alias("replier_id")))
    issues = (opened.join(replies, ["repo_id", "issue_number"], "left")
              .where(F.col("reply_at").isNull() | ((F.col("reply_at") > F.col("opened_at")) & (F.col("replier_id") != F.col("opener_id"))))
              .groupBy("repo_id", "issue_number", "opened_at", "opener_id")
              .agg(F.min("reply_at").alias("first_reply_at")))
    # issues whose only replies were by the author drop out of the filter above; add them back as unanswered
    issues = opened.join(issues.select("repo_id", "issue_number", "first_reply_at"), ["repo_id", "issue_number"], "left")
    issues = (issues
              .join(actors.select(F.col("actor_id").alias("opener_id"), F.col("is_human").alias("opener_is_human"),
                                  F.col("login").alias("opener_login")), "opener_id", "left")
              .join(dim_repo.select("repo_id", "owner"), "repo_id", "left")
              .withColumn("hours_to_first_reply", (F.col("first_reply_at").cast("long") - F.col("opened_at").cast("long")) / 3600.0)
              .withColumn("opened_by_owner", F.lower("opener_login") == F.lower("owner"))
              .withColumn("dt", F.to_date("opened_at"))
              .withColumn("window_start", win_start))
    issues.write.mode("overwrite").parquet(f"{a.out}/marts/fact_issues_slim")
    issues = spark.read.parquet(f"{a.out}/marts/fact_issues_slim")
    (issues.where("opener_is_human")
     .groupBy("repo_id", "window_start")
     .agg(F.count("*").alias("issues_tracked"),
          F.percentile_approx("hours_to_first_reply", 0.5).alias("median_hours_to_reply"),
          F.avg(F.coalesce((F.col("hours_to_first_reply") <= 48).cast("int"), F.lit(0))).alias("share_answered_48h"))
     .write.mode("overwrite").parquet(f"{a.out}/marts/issue_window"))

    # ---------------- EDA tables (small) ----------------
    fe.groupBy("dt", "event_type").agg(F.count("*").alias("events"),
                                      F.sum((~F.col("is_human")).cast("int")).alias("non_human_events")) \
      .coalesce(1).write.mode("overwrite").parquet(f"{a.out}/eda/events_by_day_type")
    nulls = ev.select(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in
                        ["actor_id", "actor_login", "repo_name", "event_type", "action", "repo_language"]]).first().asDict()
    metrics["null_counts"] = nulls
    per_repo = ev.groupBy("repo_id").count()
    metrics["events_per_repo_p50_p90_p99"] = per_repo.approxQuantile("count", [0.5, 0.9, 0.99], 0.001)
    metrics["events_per_repo_max"] = per_repo.agg(F.max("count")).first()[0]
    a_sum = actors.agg(F.count("*").alias("actors"), F.sum(F.col("is_bot").cast("int")).alias("bots"),
                       F.sum(F.col("is_automation").cast("int")).alias("automation")).first().asDict()
    metrics.update({f"actor_{k}": v for k, v in a_sum.items()})
    metrics["repos"] = spark.read.parquet(f"{a.out}/marts/dim_repo").count()
    metrics["renamed_repos"] = spark.read.parquet(f"{a.out}/marts/dim_repo").where("names_seen > 1").count()
    iss = issues.agg(F.count("*").alias("issues"), F.avg(F.col("opened_by_owner").cast("int")).alias("owner_share"),
                     F.avg((~F.coalesce(F.col("opener_is_human"), F.lit(True))).cast("int")).alias("non_human_share"),
                     F.avg(F.col("first_reply_at").isNotNull().cast("int")).alias("answered_share")).first().asDict()
    metrics.update({f"issues_{k}": v for k, v in iss.items()})
    metrics["transform_seconds"] = round(time.time() - t, 1)
    metrics["total_seconds"] = round(time.time() - t0, 1)
    metrics["executors"] = len(sc._jsc.sc().statusTracker().getExecutorInfos()) - 1

    spark.createDataFrame([(json.dumps(metrics, default=str),)], ["json"]).coalesce(1) \
         .write.mode("overwrite").text(f"{a.out}/eda/run_metrics")
    print(json.dumps(metrics, indent=2, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
