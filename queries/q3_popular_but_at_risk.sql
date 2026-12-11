-- Q3. Popular repos (>= 50 stars this window) with the highest maintenance risk.
-- Techniques: joins (scores + repo + issue marts), CASE logic, ranking.
SELECT r.repo_name, r.language, s.stars,
       s.maintainers_prev, s.maintainers,
       round(s.median_hours_to_reply_prev, 1) AS reply_hours_prev,
       round(s.median_hours_to_reply, 1)      AS reply_hours,
       s.issues_opened, s.issues_closed,
       round(s.risk_score, 2)                 AS risk,
       CASE WHEN s.maintainers < s.maintainers_prev THEN 'losing maintainers'
            WHEN s.median_hours_to_reply > 2 * s.median_hours_to_reply_prev THEN 'slower replies'
            ELSE 'issue backlog' END            AS main_reason
FROM mart_repo_scores s
JOIN dim_repo r USING (repo_id)
WHERE s.window_start = (SELECT max(window_start) FROM mart_repo_scores)
  AND s.is_scored AND s.stars >= 50
ORDER BY s.risk_score DESC
LIMIT 15;
