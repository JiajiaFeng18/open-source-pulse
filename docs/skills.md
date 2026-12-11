# How Claude was used, and how it was controlled

Claude (Anthropic) was used as a pair programmer and tutor on this project. I am responsible for every line, query and number in the repo.

## Where Claude helped
- Planning the project and turning the course rubric into a day-by-day plan
- Writing first drafts of the ingestion script, the DuckDB prototype, the Spark job, the SQL queries, the MongoDB loader and the dashboard
- Explaining each tool before using it (DuckDB, Parquet, Spark, Atlas Search, MCP)
- Drafting slides and speaker notes, in plain, simple English

## Instructions I gave Claude (the "skill" I worked with)
These rules were written in a project plan that Claude read at the start of every session:

1. **Only real numbers.** Every number in slides or the README must come from a pipeline run (`summary.json`, query CSVs). No made-up or "expected" results.
2. **One step at a time.** State the goal and the acceptance check for each step before writing code; I run the code myself.
3. **Test before handing over.** Every script is first run on synthetic data that copies GH Archive's format (duplicates, bots, renamed repos, issue replies) before I run it on real data.
4. **Idempotent and restartable.** Downloads skip finished files, Parquet is overwritten not appended, reruns give the same result.
5. **Check the numbers twice.** Event and star totals must agree across layers; one number must agree between SQL and MQL; the Spark result must match the DuckDB prototype on the overlapping two weeks.
6. **No secrets anywhere.** Tokens and connection strings live only in `.env` (gitignored). Never in code, slides, recordings or chat.
7. **Explain the "why".** Every design choice goes into `DEFINITIONS.md` or the README so I can defend it.

## Places where checking Claude's work mattered
- An early version compared "this week" with "7 rows back", not "7 days back". Repos with a quiet day would have been compared with the wrong week. Fixed by joining on `week_start − 7 days`, later `window_start − 28 days`.
- The first issue reply rate (5.5%) looked like a bug. Profiling showed it was real: 60% of issues are opened by the repo owner and 43% by bots, so risk now uses only human-opened issues.
- The 2026 sample had no `PushEvent`: GitHub had trimmed its Events API payloads in Oct 2025. We moved the analysis to data before the change.

## AI inside the pipeline
- **Claude + MongoDB MCP server** (read-only) answers questions about the `repos` collection during the demo; each answer is checked against the matching DuckDB query.
- **Optional**: `serving/label_repos.py` asks Claude to label each repo's category from its README; 50 random labels are checked by hand and the accuracy is reported (`output/final/label_accuracy.json`).
