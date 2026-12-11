# Session handoff · Phase 1 complete

**Phase 1 model assignment.** GPT-6.2 Astra with High reasoning for validation, mapping, serialization and keys. GPT-6.2 Sol with High reasoning for test implementation. See the [model roadmap](../CTMS_AI_Model_Development_Guide.md).

**Next phase.** Phase 2, one synthetic bank end to end. The model roadmap assigns GPT-6.2 Astra with High reasoning. Start with the existing synthetic gateway event, verify its manifest and chunk checksums, and register the submission idempotently in PostgreSQL before running the worker through the test broker.

**Phase 1 benchmark.** The hosted job for commit `b324dcc` passed the contract tests and acknowledged all 1,000,000 messages. The owner supplied the following job summary. [Foundation run 48780402097](https://github.com/atenatiwosgetachew1-ET/CTMS_Data_Ingestion_Pipeline_v1/actions/runs/48780402097)

| Measurement | Result |
|---|---:|
| Elapsed time | 81.4445 s |
| Worker CPU time | 93.6628 s |
| Acknowledged messages per elapsed second | 12,278.30 |
| Messages per worker CPU second | 10,676.60 |
| Mean serialized value size | 2,239.70 bytes |
| Peak worker RSS | 153,064 KiB (149.48 MiB) |

**Exit decision.** The measured rate is 18.1% below the guide's 15,000/s planning target. Phase 1 meets the documented-plan option in design section 17. On the same hosted runner class, time synthetic generation, Polars projection, row conversion, producer queue waits and final flush separately. Optimize the largest measured cost, then repeat with the same message mix and broker settings. Compare acknowledgement count, wall-clock rate, CPU rate and peak RSS before using the rate for capacity planning.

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

**Current verification.** The mapped validator, date normalization, orjson serializer, batch entry point, generator and broker benchmark are implemented. Twelve offline tests passed using Python 3.12 and pinned dependencies isolated in /tmp. `python3 scripts/generate-spec.py --check` passed. Tests cover 210 synthetic feeds with injected rejections, 270 generated sparse messages, golden key/value checks and contract failure cases. No benchmark or broker was started on LinkX.

For the next session, record the task completed, changed files, checks and results, outstanding owner decisions and the next task. Keep credentials and bank records out of the handoff.
