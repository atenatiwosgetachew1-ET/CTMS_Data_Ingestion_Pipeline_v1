# Session handoff · Phase 1

**Phase 1 model assignment.** GPT-6.2 Astra with High reasoning for validation, mapping, serialization and keys. GPT-6.2 Sol with High reasoning for test implementation. See the [model roadmap](../CTMS_AI_Model_Development_Guide.md).

**Next task.** Implement the remaining Phase 1 row validation and JSON serialization against the generated catalog. Exercise missing identities, numeric types, invalid dates, null omission and paired Transaction/Feature timestamps using synthetic records. The Kafka key builder now covers all six topics. Read the provisional partner interfaces in the [architecture checklist](architecture-and-delivery.md) when building the planner or reconciliation.

**Contract comparison.** Sections 2–4 and 9 agree with revision 2 on the six topic names, partition counts, cleanup policies, key order, required identities and per-topic field counts (44, 59, 63, 49, 63, 63). Transaction and Feature both require matching transaction timestamps, including partial updates. Section 3 says the newest Kafka timestamp wins and also describes safe older replays. Ask the consumer owner to distinguish replaying an existing Kafka record from producing the old payload again with a fresh timestamp. Keep the design's version-ordering gate pending that answer. Section 4 calls missing identities quarantine cases and describes an arrival-date fallback for missing transaction timestamps. The producer must reject missing timestamps before send.

**Other owner inputs.** Confirm real bank codes, banks with month-first dates, Feature timestamp availability, expected per-topic volumes, historical backfill scope, consumer timezone, timestamp mode, drain capacity and broker access settings. B01–B35 are synthetic identifiers.

| Work item | State and next evidence |
|---|---|
| Foundation | Local branch `foundation/architecture-and-ci`. Use `git log -3 --oneline` and `git status -sb` for the current revision and edits. |
| Development stack | Verified on the GitHub-hosted runner at commit 9dcf8a8. PostgreSQL answered the test query and all six Kafka topics passed their partition checks. [Foundation run 48778240697](https://github.com/atenatiwosgetachew1-ET/CTMS_Data_Ingestion_Pipeline_v1/actions/runs/48778240697) |
| Gateway hand-off | Use the checked-in gateway event and manifest for development. At integration, confirm event identity, correction ordering and checksum scope with the gateway owner. |
| Consumer reconciliation | Use the checked-in report for development. Confirm its counting rules and time window against consumer test-table evidence before pilot. |
| Possible worker on LinkX | Review existing monitoring across an ordinary busy period and scheduled jobs. Record peak CPU, minimum available memory, disk growth and LinkX response latency. Agree a worker budget and stop condition before a trial. |

**Session evidence.** Generated `spec/topics.json` from the supplied `docs/PRODUCER_CONTRACT.md` with `python3 scripts/generate-spec.py`. The `--check` comparison passed and `python3 -m unittest discover -s tests -v` passed for seven synthetic wire examples. Raw contract remains in the local docs directory. The owner pushed the feature branch. GitHub reported success for the offline tests, Compose configuration, isolated stack smoke check and cleanup.

**Current verification.** Four offline tests passed with `python3 -m unittest discover -s tests -v`. The catalog passed `python3 scripts/generate-spec.py --check`. The new fixture test checks manifest and chunk hashes, two input rows and one expected landed key. This work ran locally without starting services.

For the next session, record the task completed, changed files, checks and results, outstanding owner decisions and the next task. Keep credentials and bank records out of the handoff.
