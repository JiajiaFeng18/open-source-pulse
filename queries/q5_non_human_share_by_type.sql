-- Q5. How much of each event type comes from bots and automation?
-- Techniques: aggregation, ratio of sums, window share of total.
SELECT event_type,
       sum(events)                                               AS events,
       round(100.0 * sum(events) / sum(sum(events)) OVER (), 2)   AS pct_of_all_events,
       round(100.0 * sum(non_human_events) / sum(events), 1)      AS pct_non_human
FROM events_by_day_type
GROUP BY event_type
ORDER BY events DESC
LIMIT 12;
