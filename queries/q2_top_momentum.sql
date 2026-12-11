-- Q2. Which established repos gained the most real contribution (latest window vs. the one before)?
-- Techniques: joins across marts, date-based window comparison, filters on activity and stars.
SELECT r.repo_name, r.language,
       s.contributors_prev, s.contributors,
       s.prs_merged_prev, s.prs_merged,
       s.stars, round(s.star_growth, 2) AS star_growth,
       round(s.momentum_score, 2)       AS momentum
FROM mart_repo_scores s
JOIN dim_repo r USING (repo_id)
WHERE s.window_start = (SELECT max(window_start) FROM mart_repo_scores)
  AND s.is_scored
  AND coalesce(r.is_fork, false) = false
  AND s.stars + s.stars_prev >= 20
ORDER BY s.momentum_score DESC
LIMIT 15;
