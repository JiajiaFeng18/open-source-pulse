# Definitions used in the data model

| Term | Definition |
|---|---|
| Bot | Login ends in `[bot]`, `-bot` or `_bot`, or is `Copilot` |
| Automation account | Not a bot by name, but more than 500 events per active day |
| Human | Neither bot nor automation |
| Contributor | Human who pushed code, opened or closed a pull request, or reviewed one |
| Maintainer | Human who pushed code (needs write access), merged a pull request, or closed an issue |
| First reply | First comment on an issue by a human who is not the issue's author |
| Window | 28 days (4 full weeks) starting on a Monday; the final run uses Jul 7 – Aug 3 and Aug 4 – Aug 31, 2025 |
| Abandoned (validation) | On GitHub in Dec 2026: archived, deleted / not found, or no push since 2026-06-01 |

## Scores (one row per repo per window, compared with the window exactly 28 days earlier)

- **Momentum** = ln((contributors + 1) / (contributors before + 1)) + ln((merged PRs + 1) / (merged PRs before + 1))
- **Maintenance risk** = ln((maintainers before + 1) / (maintainers + 1))
  + ln((median hours to first reply + 1) / (same before + 1))
  + (issues opened − issues closed) / (issues opened + issues closed + 1)
- **Star growth** = ln((stars + 1) / (stars before + 1)), kept out of both scores so it can be compared with them
- A repo is scored only if at least 3 people (maintainers + contributors) were active in the earlier window

People are counted as distinct users over the whole window (computed in Spark), not as sums of daily counts.
Windows are joined by date (`window_start − 28 days`), not by row position.
Reply times use only issues opened by humans.

## Comparison universe for rankings

Non-fork repos with at least 5 human stars (Q1) or at least 20 stars over both windows (Q2, Q4, GitHub check). This removes forks and most class-assignment repos, which have many pushers but few stars.

## Known limits

- Language and fork flag come from pull-request payloads, so they are only known for repos with at least one PR (filled from the GitHub API for checked repos).
- GitHub trimmed push and PR payloads in October 2025, so the pipeline uses data from before that date.
- Issues opened late in a window have less time to get a reply in that window.
