-- Q7. Do bigger projects answer human issues faster? (latest window)
-- Techniques: CASE buckets, joins, median, share.
WITH x AS (
    SELECT CASE WHEN rw.contributors >= 50 THEN '4: 50+ contributors'
                WHEN rw.contributors >= 10 THEN '3: 10-49'
                WHEN rw.contributors >= 3  THEN '2: 3-9'
                ELSE '1: 0-2' END AS size_bucket,
           iw.issues_tracked, iw.median_hours_to_reply, iw.share_answered_48h
    FROM issue_window iw
    JOIN repo_window rw USING (repo_id, window_start)
    WHERE iw.window_start = (SELECT max(window_start) FROM issue_window)
      AND rw.stars >= 5
)
SELECT size_bucket,
       count(*)                                     AS repos,
       sum(issues_tracked)                          AS human_issues,
       round(median(median_hours_to_reply), 1)      AS median_hours_to_reply,
       round(avg(share_answered_48h), 3)            AS avg_share_answered_48h
FROM x GROUP BY size_bucket ORDER BY size_bucket;
