-- Q6. Did high-risk repos (summer 2025) really go quiet by Dec 2026?
-- Joins two sources: Spark marts (GH Archive) and the GitHub REST API today.
-- Abandoned = archived, deleted, or no push since 2026-06-01.
-- Compares risk quintiles with star-growth quintiles (stars as the naive signal).
WITH base AS (
    SELECT s.repo_id, s.risk_score, s.star_growth, g.abandoned
    FROM mart_repo_scores s
    JOIN github_status g USING (repo_id)
    WHERE s.window_start = (SELECT max(window_start) FROM mart_repo_scores) AND s.is_scored
),
q AS (
    SELECT *, ntile(5) OVER (ORDER BY risk_score, repo_id) AS risk_quintile,
              ntile(5) OVER (ORDER BY star_growth, repo_id) AS star_growth_quintile
    FROM base
)
SELECT k AS quintile,
       (SELECT round(100 * avg(abandoned::INT), 1) FROM q WHERE risk_quintile = k)        AS pct_abandoned_by_risk,
       (SELECT round(100 * avg(abandoned::INT), 1) FROM q WHERE star_growth_quintile = k) AS pct_abandoned_by_star_growth,
       (SELECT count(*) FROM q WHERE risk_quintile = k)                                   AS repos
FROM range(1, 6) t(k)
ORDER BY quintile;
