# Session handoff · Phase 0

**Next task.** Run the Foundation workflow from an authenticated checkout. In parallel obtain a synthetic gateway manifest and consumer run report. Phase 0 field-spec generation is complete for the supplied consumer contract dated 2026-11-12.

**Contract comparison.** Sections 2–4 and 9 agree with revision 2 on the six topic names, partition counts, cleanup policies, key order, required identities and per-topic field counts (44, 59, 63, 49, 63, 63). Transaction and Feature both require matching transaction timestamps, including partial updates. Section 3 says the newest Kafka timestamp wins and also describes safe older replays. Ask the consumer owner to distinguish replaying an existing Kafka record from producing the old payload again with a fresh timestamp. Keep the design's version-ordering gate pending that answer. Section 4 calls missing identities quarantine cases and describes an arrival-date fallback for missing transaction timestamps. The producer must reject missing timestamps before send.

**Other owner inputs.** Confirm real bank codes, banks with month-first dates, Feature timestamp availability, expected per-topic volumes, historical backfill scope, consumer timezone, timestamp mode, drain capacity and broker access settings. B01–B35 are synthetic identifiers.

| Work item | State and next evidence |
|---|---|
| Foundation | Local branch `foundation/architecture-and-ci`. Use `git log -3 --oneline` and `git status -sb` for the current revision and edits. |
| Development stack | HTTPS push was blocked by an unavailable VS Code Git credential helper. Over SSH, git ls-remote succeeded, but GitHub explicitly denied the deploy key permission to push. From an authenticated checkout containing this branch, run `git push --set-upstream origin foundation/architecture-and-ci`, then record the Foundation run URL and result. |
| Gateway hand-off | Obtain one synthetic manifest and confirm event identity, correction ordering and checksum scope with the gateway owner. |
| Consumer reconciliation | Obtain a synthetic run report with its timezone, reporting window and distinct-key counting rules. |
| Possible worker on LinkX | Review existing monitoring across an ordinary busy period and scheduled jobs. Record peak CPU, minimum available memory, disk growth and LinkX response latency. Agree a worker budget and stop condition before a trial. |

**Session evidence.** Generated `spec/topics.json` from the supplied `docs/PRODUCER_CONTRACT.md` with `python3 scripts/generate-spec.py`. The `--check` comparison passed and `python3 -m unittest discover -s tests -v` passed for seven synthetic wire examples. Raw contract remains in the local docs directory. The previous push failed authentication and the remote feature branch was still absent on recheck. The isolated stack test remains pending.

For the next session, record the task completed, changed files, checks and results, outstanding owner decisions and the next task. Keep credentials and bank records out of the handoff.
