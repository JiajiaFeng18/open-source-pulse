-- Q4. Which languages have the largest share of growing projects?
-- Techniques: aggregation, FILTER, window function (RANK) over aggregates.
WITH scored AS (
    SELECT r.language, s.momentum_score, s.star_growth
    FROM mart_repo_scores s JOIN dim_repo r USING (repo_id)
    WHERE s.window_start = (SELECT max(window_start) FROM mart_repo_scores)
      AND s.is_scored AND r.language IS NOT NULL AND s.stars + s.stars_prev >= 20
)
SELECT language,
       count(*)                                                     AS repos,
       round(avg((momentum_score > 0)::INT), 3)                     AS share_growing,
       round(median(momentum_score), 2)                             AS median_momentum,
       round(median(star_growth), 2)                                AS median_star_growth,
       rank() OVER (ORDER BY avg((momentum_score > 0)::INT) DESC)   AS growth_rank
FROM scored
GROUP BY language
HAVING count(*) >= 30
ORDER BY growth_rank
LIMIT 15;
