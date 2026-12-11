-- Q1. Do stars and real contributors point to the same repos?
-- Latest 4-week window, non-fork repos with >= 5 human stars.
-- Techniques: joins, window functions (RANK, ROW_NUMBER), set intersection, correlation.
WITH latest AS (SELECT max(window_start) AS w FROM repo_window),
universe AS (
    SELECT rw.repo_id, r.repo_name, rw.stars, rw.contributors
    FROM repo_window rw
    JOIN dim_repo r USING (repo_id)
    WHERE rw.window_start = (SELECT w FROM latest)
      AND coalesce(r.is_fork, false) = false
      AND rw.stars >= 5
),
ranked AS (
    SELECT *,
           row_number() OVER (ORDER BY stars DESC, repo_id)        AS star_rank,
           row_number() OVER (ORDER BY contributors DESC, repo_id) AS contributor_rank,
           rank() OVER (ORDER BY stars)                            AS rs,
           rank() OVER (ORDER BY contributors)                     AS rc
    FROM universe
)
SELECT count(*)                                                        AS universe_repos,
       count(*) FILTER (WHERE star_rank <= 50 AND contributor_rank <= 50) AS overlap_top50,
       count(*) FILTER (WHERE star_rank <= 50 AND contributors = 0)    AS top50_starred_zero_contributors,
       round(corr(rs, rc), 3)                                          AS rank_corr_stars_contributors
FROM ranked;
