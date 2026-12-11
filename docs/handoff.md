# Session handoff · Phase 0

**Next task.** Obtain the approved CTMS Kafka Producer Contract referenced by revision 2. Ask the consumer owner for its revision/date, section 9 field tables and worked examples. Record the approved reference here. Store restricted material only in an authorized location. Compare all six topic definitions against the guide, log discrepancies for decision, then generate the field specifications and synthetic golden fixtures.

| Work item | State and next evidence |
|---|---|
| Foundation | Local branch `foundation/architecture-and-ci`. Use `git log -3 --oneline` and `git status -sb` for the current revision and edits. |
| Development stack | The push to trigger GitHub Actions was blocked by an unavailable VS Code Git credential helper. From an authenticated checkout containing this branch, run `git push --set-upstream origin foundation/architecture-and-ci`, then record the Foundation run URL and result. |
| Gateway hand-off | Obtain one synthetic manifest and confirm event identity, correction ordering and checksum scope with the gateway owner. |
| Consumer reconciliation | Obtain a synthetic run report with its timezone, reporting window and distinct-key counting rules. |
| Possible worker on LinkX | Review existing monitoring across an ordinary busy period and scheduled jobs. Record peak CPU, minimum available memory, disk growth and LinkX response latency. Agree a worker budget and stop condition before a trial. |

**Session evidence.** Earlier static checks passed for Bash syntax, smoke-script argument handling, YAML parsing, local Markdown links and Git whitespace. In the latest session, `git status -sb` and a repository file inventory confirmed the foundation branch and the absence of the approved contract in the checkout. GitHub rejected the feature-branch push during authentication. No live smoke test ran.

For the next session, record the task completed, changed files, checks and results, outstanding owner decisions and the next task. Keep credentials and bank records out of the handoff.
