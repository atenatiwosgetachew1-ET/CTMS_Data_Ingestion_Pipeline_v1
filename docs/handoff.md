# Session handoff · Phase 4 · Qualify scale

**Resume here on `foundation/architecture-and-ci`.** Keep the production VM shared with LinkX available for repository work, lightweight checks and read-only observations. Run the synthetic stack, benchmarks and interruptions on isolated infrastructure. Scope every result to its host, workload and worker count. Phase 1 measures the direct Kafka producer. Phase 4 measures delivery with staging and PostgreSQL checkpoints. Production verification requires matching evidence from the actual consumer. See the [measurement requirements](architecture-and-delivery.md#interpreting-test-results).

**Worker rollout decision.** Continue isolated resilience tests now. When the additional machines and workers are available, repeat comparable workloads on the intended servers and run the two-host recovery drill. Worker sizing, real consumer drain and the agreed delivery window remain open Phase 4 goals. The two-container recovery rehearsal measured one host.

**Latest verified run.** Foundation run 23 passed at `c77ad7f` on `foundation/architecture-and-ci`. The clock-skew step and teardown succeeded. On one hosted runner, two database sessions exercised Python worker clocks ten minutes behind and ahead. PostgreSQL enforced its five-second pre-send lease, blocked early takeover and rejected the original attempt after expiry. The replacement committed the original and its correction. The owner’s summary for drill `15304859824d43b4b6233a677d48d663` reports three verified chunk receipts and three acknowledgements. Kafka returned 12500, 12000 and 777 in order on partition 9. Checked the run and step conclusions via the Actions APIs, the branch and revision with `git status -sb` and `git log -3 --oneline`, and the handoff with `git diff --check`. [Foundation run 23](https://github.com/atenatiwosgetachew1-ET/CTMS_Data_Ingestion_Pipeline_v1/actions/runs/49097288637)

The same runner acknowledged one million messages at 11,837/s on the Phase 1 direct Kafka path. Each Phase 4 trial committed 24 feeds and verified 48 receipts covering 24,576 acknowledged rows. One and two checkpointing workers delivered 2,331 and 3,294 rows/s respectively, or 2,233 and 3,127 rows/s including registration. The independent synthetic consumer resumed at offset 14557 on partition 7, drained two records to offset 14559 and reconciled all three acknowledgements to one landed key.

**Prior queue saturation result.** Foundation run 22 passed at `4f2a983` on `foundation/architecture-and-ci`. The hosted PostgreSQL/Kafka integration step included the one-slot native producer queue test. It observed a full queue, retried, committed one receipt for two acknowledged rows and read back 12500 then 12000 for the same key. The consumer interruption step and teardown also passed. Verified with the Actions run and jobs APIs, `git status -sb`, `git log -3 --oneline` and `git diff --check`. [Foundation run 22](https://github.com/atenatiwosgetachew1-ET/CTMS_Data_Ingestion_Pipeline_v1/actions/runs/49095260134)

**Owner-supplied GitHub summaries.** Each Phase 4 trial used four synthetic banks and six topics on one runner, committed 24 feeds, verified 48 chunk receipts and acknowledged 24,576 rows. Both synthetic consumers resumed with two records pending and landed 12500, 12000 and 777 in order for one key. Reconciliation matched three acknowledgements. The pasted summaries omit workflow run numbers, so the consumer drill IDs identify the measurements below.

| Consumer drill ID | Partition and offsets (start → resume → final) | Phase 1 direct Kafka msg/s | Phase 4 worker-only rows/s (one / two workers) | Phase 4 including registration rows/s (one / two workers) |
| --- | --- | ---: | ---: | ---: |
| `3672fc5a542e4923b81eafa8b1b64b3d` | 0 · 14596 → 14597 → 14599 | 22,513 | 3,228 / 3,718 | 3,109 / 3,577 |
| `9d1dbc1f80bb4bc4a735b2a425640e3c` | 7 · 14556 → 14557 → 14559 | 17,824 | 2,768 / 3,667 | 2,671 / 3,506 |

**Clock-skew drill on `foundation/architecture-and-ci`.** Foundation now exercises two database sessions with opposing ten-minute Python worker clock offsets on one runner. It checks the five-second reservation against PostgreSQL time, refuses an early takeover, denies the expired owner's authorization before takeover and its delivery attempt after takeover, then requires the replacement's receipt, committed submission counts and ordered Kafka readback. The README includes the isolated invocation. Local checks passed with `python3 -m unittest discover -s tests -v` (14 offline tests), module compilation, drill CLI help, catalog drift check, workflow YAML parsing, shell syntax validation and `git diff --check`.

**Consumer lag implementation on `foundation/architecture-and-ci`.** The new Foundation drill and README use one checkpointing worker and one paced synthetic consumer on an isolated runner. Across eight versions of a B01 transaction the producer delivers four one-row chunks per round and the consumer lands one record. The drill checks the group's committed offset and the broker end after every round, then removes the read cap. Success requires 24 pending records after round eight, zero after drain, 32 verified chunk receipts, the same ordered values in Kafka and the synthetic sink, and matching reconciliation across all eight submissions.

**Local verification.** `python3 -m unittest discover -s tests -v` passed all 14 offline tests using the existing temporary libraries. Python compilation, `python3 -m benchmarks.consumer_lag --help`, `python3 scripts/generate-spec.py --check`, workflow YAML and shell syntax, and `git diff --check` passed. Offline simulations checked eight backlog samples, the final checkpoint, four invalid offset cases and both consumer drills' reconciliation shapes.

**Next executable task.** Verify the hosted **Grow and drain a synthetic consumer backlog across checkpointed chunks** step and record the sampled lag, final checkpoint, drain time, receipt count and reconciliation. Phase 4 remains open for representative peak capacity, real consumer drain, broker headroom, the delivery window and the two-host rollout drill.

## Earlier session records

**Phase 3 model assignment.** GPT-6.2 Astra with High reasoning for the control plane and completeness, with Extra High for unresolved concurrency and recovery review.

**Phase 2 exit.** Commit `34d3333` passed the hosted six-topic PostgreSQL/Kafka integration step, including duplicate events, corruption, quarantine, delivery failure and readback. The repeated benchmark acknowledged 1,000,000 messages in 69.9746 seconds at 14,290.90/s, with 80.3972 worker CPU seconds (12,438.25 messages/CPU second), 2,239.70 mean value bytes and 133,728 KiB peak worker RSS. This is 4.7% below the planning target. Retain both measurements for comparison. Partner test-table verification remains open. [Foundation run 48782267092](https://github.com/atenatiwosgetachew1-ET/CTMS_Data_Ingestion_Pipeline_v1/actions/runs/48782267092)

**Phase 3 progress.** Version gates, pre-send reservations and automatic work discovery are implemented. Fourteen offline tests, the catalog drift check, module compilation and CLI help passed. The new two-session lock, expiry, stale-attempt and correction cases await hosted PostgreSQL/Kafka execution. Run the Foundation workflow for this change. Next implement feed expectations, deadline reporting and consumer reconciliation across 210 synthetic feeds. Chunk-level recovery, operator controls and the full Phase 3 acceptance run remain pending.

**Phase 2 implementation.** The planner records immutable descriptors, event identities and ordered chunks atomically. The worker verifies staged input again before sending, writes quarantine pointers and field diagnostics, and commits only after callback and input counts agree. The demo processes synthetic B01 using loopback Compose endpoints. The hosted integration suite checks all six topics plus duplicate notification, checksum corruption, invalid-row and failed-delivery scenarios.

**Phase 2 local evidence.** Fourteen offline tests passed with `python3 -m unittest discover -s tests -v`. `python3 scripts/generate-spec.py --check` and Python compilation passed. Dependencies were loaded in /tmp. Integration tests require the isolated runner.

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
