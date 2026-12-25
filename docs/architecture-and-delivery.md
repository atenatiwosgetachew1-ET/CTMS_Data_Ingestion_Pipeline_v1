# CTMS producer architecture and delivery checklist

**Decision, 11 December 2026.** This VM serves the production LinkX platform. Use it for repository work and lightweight static checks. Prove the producer with synthetic data on an isolated runner. Consider a bounded CTMS worker here only after measuring representative LinkX demand, including heavy graph queries and scheduled jobs, and agreeing CPU, memory, disk and latency limits with the owner. Stop the worker if LinkX exceeds its agreed limits. Give even the first worker the same three external interfaces that later workers will use — a PostgreSQL connection, a durable staging URI and Kafka bootstrap configuration. Adding capacity then means starting another copy of the worker image. The shared services and twice-daily consumers must independently sustain the aggregate rate.

The [producer design, revision 2](../CTMS_Producer_Design_Guide.pdf) defines the data path, ordering rules, resource estimates and acceptance criteria. The [AI development guide](../CTMS_AI_Model_Development_Guide.md) defines the implementation and review workflow. The supplied November 12 producer contract is the wire specification. Its sections 3, 4 and 9 supply the ordered keys, required fields and field types in the [generated catalog](../spec/topics.json).

## Starting envelope

| Resource | Observed on December 11 | Decision |
|---|---|---|
| Compute | Ubuntu 24.04.4 LTS, x86-64 KVM, 4 vCPUs, Xeon E5-2680 v4 | Start with one Python 3.12 worker process. Benchmark additional processes separately. |
| Memory | 7.8 GiB total, 4.8 GiB available at inspection, zero swap | Guide Tier A assumes 16 GB. Cap the development broker at 1 GiB and PostgreSQL at 384 MiB. Start producer buffering at 64 MiB and use streaming record batches. Measure total RSS including native allocations. |
| Disk | Single 200 GiB virtual disk, root filesystem 193 GiB with 166 GiB available. Guest reports rotational media. | Physical media and sustained IOPS unknown. Keep synthetic fixtures small. At the guide's 100 GB/day staging estimate, three days already exceed this disk. Arrange shared staging before pilot. |
| Runtime and connectivity | Python 3.12 present. GitHub main reachable. Broker path, throughput, RTT and clock offset unmeasured. | Use CI or a Compose-capable development host for the broker smoke test. Obtain infrastructure measurements before a capacity commitment. |

Start with structured logs and counters. During a representative burst record other services' peak memory, available disk, CPU steal, process RSS, delivery latency and sustained acknowledged rows/s. Reduce batch and queue size if memory or disk pressure grows. A bounded librdkafka queue can still fill during broker outages. Pause reads, poll callbacks and resume only as space returns.

## Data path and ownership

1. **Gateway → planner.** Normalize submissions to an event ID, bank, category, business date, submission ID/version, manifest URI, SHA-256 and expected count. Persist small direct-stream inputs to durable staging before acknowledging receipt. Pin immutable object versions and mapping revisions. In one PostgreSQL transaction deduplicate events, validate submission identity and register ordered chunks. A repeated ID with a different checksum requires investigation.
2. **Planner → workers.** Store submissions, chunks, attempt tokens, lease expiry, feed expectations and audit events in PostgreSQL 15+. Claim eligible chunks using row locks and SKIP LOCKED. Serialize version admission under a per-bank/topic lock. Split by row group for proven unique keys. For repeated keys group by a stable key hash and preserve source order. Use bounded Polars/PyArrow batches within each chunk. Every worker reads the same manifest by URI.
3. **Worker → Kafka.** Generate topic-specific rules from contract section 9. Normalize bank-specific dates, validate identities and null tokens, check matching transaction/feature timestamps and quarantine bad rows with a reason and source pointer. Serialize one flat UTF-8 JSON object with orjson. Preserve numeric types, case-sensitive trimmed key components and approved omission semantics. Exclude tombstones, custom timestamps and extra headers. Keep contract functions independent of network and storage.
4. **Kafka → consumer → reconciliation.** PySpark/Hudi runs at 07:00 and 19:00. Confirm timezone and proposed 06:30/18:30 cutoffs. Track all 210 bank/category feeds per business date, including explicit zero submissions. An absent manifest stays missing after its deadline. Import each identified consumer run once. Compare distinct landed keys per bank/topic/date, invalid dates and rejects against the same reporting window, accounting for updates across chunks. Record discrepancies and keep affected submissions open until explained.

| Existing topic | Key after bank_id and pipe separator | Partitions | Cleanup |
|---|---|---:|---|
| ctms.master.account | account_number | 6 | compact |
| ctms.master.customer_individual | customer_id | 6 | compact |
| ctms.master.customer_corporate | customer_id | 6 | compact |
| ctms.fact.transactions | transaction_id | 12 | 7 days |
| ctms.fact.features | transaction_id | 12 | 7 days |
| ctms.fact.related_parties | account_number then related_party_id, separated by a pipe | 12 | 7 days |

The consumer team owns production topics and settings. Use confluent-kafka with acks=all, idempotence, murmur2_random, bounded queues and zstd. Configure endpoints and security at deployment. Count successful delivery callbacks per attempt. Move PENDING → LEASED → PRODUCING → COMMITTED only after checksum validation, input accounting (read = sent + quarantined), flush completion, zero unresolved sends and acknowledged = sent. Commit counts and attempt state atomically. VERIFIED requires a matching consumer report.

## Provisional gateway and consumer interfaces

Producer development uses two synthetic partner interfaces. Replace the fixture readers with partner adapters when samples become available. The November 12 wire contract still governs Kafka output.

| Boundary | Development assumption | Confirmation for integrated testing |
|---|---|---|
| Gateway | An at-least-once event identifies a complete immutable manifest. Its SHA-256 covers the exact manifest bytes. Each listed chunk has its own byte checksum and row count. An explicit empty manifest means zero rows. The fixture uses relative paths and JSON Lines as staged input. | Compare one real hand-off format, identity scope, ordering, checksum scope, completion signal and storage access with the gateway owner. |
| Consumer | A report identifies one run and a half-open UTC test window. Per bank/topic/business date it counts distinct keys touched and landed during that run, plus quarantine and invalid-date row counts. Two updates to one key contribute one landed key. Missing reports or feed entries leave verification pending. | Match a test-table run to the same producer window, confirm whether counts cover changes or entire table partitions, and agree how to identify consumed offsets. |
| Corrections | Process versions in order for each bank/topic. Block replay of an older version once a newer version starts. Hold identifiers containing the pipe delimiter for review because they can produce colliding keys. | Confirm timestamp mode, repeated-send behavior and allowed identity characters before pilot. |

[The fixture set](../tests/fixtures/partner) contains a gateway event, manifest, staged rows and expected consumer report. The report is a development expectation. Only evidence from the actual consumer qualifies a real submission for VERIFIED.

## Interpreting test results

| Question | Evidence to record |
| --- | --- |
| Did this build handle the tested input and failure correctly? | Record the commit, Foundation run and step, fixture, and injected failure. Compare expected keys, values and order with records read from Kafka. Check durable chunk receipts and group offsets where relevant. Identify whether landed rows came from a synthetic sink or the actual consumer. |
| How fast was this run? | Name the runner and worker count. Report Phase 1 direct Kafka acknowledgements separately from Phase 4 staged delivery with database checkpoints. Label worker-only time and registration-plus-delivery time. Recovery times also need start and end events. |
| Can the proposed servers meet the delivery window? | On the isolated target infrastructure, repeat the same commit, fixture, chunk sizes, rate limits and worker counts for comparison. Then measure representative peak volumes, payload mix, concurrent load and consumer drain. Record CPU and memory limits, storage, network and broker topology alongside acknowledgements, lag, receipts and reconciliation. Use those measurements for worker sizing and window commitments. |

Node-18 shares live resources with LinkX. Its read-only capacity observations describe the host. Throughput and recovery figures from GitHub describe the GitHub runner. Verify loss of a whole worker host during the planned rollout on two separate machines.

## Failure boundaries

- PostgreSQL owns leases and uses its own time for expiry. Renew and finalize conditionally on the current attempt token. Lost ownership stops new sends. A database token alone cannot revoke Kafka requests already buffered by a paused or partitioned process.
- Until the old sender is conclusively terminated and its outstanding deliveries resolved, park the affected bank/topic lane and block retries and newer versions. Retain a manual recovery path for ambiguous delivery. Exercise a suspended sender waking after expiry as a release gate. Kafka idempotence within a producer session permits duplicates across process restarts. Replay only while version ordering remains safe.
- Preserve immutable manifests through verification and the agreed replay margin. Store quarantined material encrypted with restricted access. Retry transient infrastructure failures with bounded backoff. Park checksum conflicts. Pause on systemic rejects (guide starting threshold 1–2%). Audit operator pauses, corrections and replays as new versions.
- Use write-scoped topic credentials, encrypted staging and off-node PostgreSQL backups. Redact field values from logs. Restore PostgreSQL and manifests together in isolation, then reconcile acknowledged and landed data before resuming lanes.

## Adding a node

- [ ] **Future worker rollout · recovery across machines.** When the additional servers are available and workers on two distinct development hosts can reach the same staging files, PostgreSQL and Kafka, run the checkpoint recovery drill as part of commissioning those workers. Record both host identities, the replacement worker's starting chunk, the recovery time and Kafka record order. Use the successful single-host rehearsal as the baseline. [Drill instructions](../README.md#run-the-checkpoint-recovery-drill-on-two-development-hosts) · [Foundation run 18](https://github.com/atenatiwosgetachew1-ET/CTMS_Data_Ingestion_Pipeline_v1/actions/runs/49014400259)

1. Put PostgreSQL and staging behind stable private endpoints reachable from both nodes. A local Compose volume supports synthetic work. Before scale-out, copy fixtures to shared storage, verify checksums and restore control state behind the configured endpoint. Test the loss of the first node before entrusting it with pilot data.
2. Deploy the same versioned worker image and contract revision with a unique worker ID, service credentials, time synchronization, process limits and the same shared endpoints. A worker discovers eligible work through PostgreSQL. Keep planner/reconciler singleton scheduling or protect each job with database locks.
3. Start one process. Confirm heartbeats, leases, per-bank fairness, send acknowledgements and consumer reconciliation. Drain by stopping new claims and finishing outstanding callbacks before termination. Test node A dying mid-chunk and node B recovering under the ordering rules.
4. Measure a fixed synthetic workload at one and two nodes. Let R be sustained acknowledged rows/s per worker at the target payload mix. For volume V and window W seconds, start with ceil(V / (W × R × 0.75)) workers. The 25% reserve is a proposed operating margin. Repeat at target concurrency and include skew, retries and one worker outage.
5. Guide assumptions of 35 × 11M transactions and one feature each yield about 770M messages/day before other feeds. A four-hour window needs about 53.5k/s and a two-hour window 107k/s. At 1.5 KB/message and 5:1 compression, budget roughly 231 GB/day on the wire and 4.85 TB of seven-day replicated fact data at RF=3 before overhead. Measure actual compression, ingress and consumer drain. The guide's 15k/s per process is a benchmark hypothesis.
6. Investigate sustained worker CPU above 70%, pending age above 30 minutes or more than two missed cutoff days per week. Add workers when worker capacity limits throughput. At staging utilization above 70% expand storage or shorten verified retention. At PostgreSQL CPU or connection use above 60% inspect queries and pooling. If partition skew, quotas, broker storage, network or consumer lag limits the rate, throttle admission and resolve that constraint with its owner. Additional workers cannot provide database high availability or shorten a saturated consumer run.

## Super-admin configuration and rollout

**Owner decision.** Build the super-admin UI last, once the additional resources are available. Design CTMS operating settings for changes without a code release. The existing PostgreSQL-backed operator commands already support global and per-bank send limits and scoped pause/resume. Reuse those control paths when adding an authenticated admin API. The daily scheduler currently accepts one deadline for a business date. Per-feed schedule profiles and the UI are future work.

| Planned setting or view | Recommended behavior |
| --- | --- |
| Workload and delivery targets | Start with normal-day, peak-burst and catch-up scenarios. For each bank/topic record expected rows, typical payload bytes, busiest arrival interval, cutoff, timezone and delivery deadline. Show inherited defaults and explicit overrides. Apply revised expectations to future business dates so previous lateness reports remain reproducible. |
| Operating controls | Apply rate changes to new send allowances and pauses to new send authorizations. Apply changes to chunk sizing to newly generated manifests. When worker infrastructure exists, allow changes to desired concurrency within the capacity qualified for the target environment. Show when each change takes effect. |
| Measured results | Display actual arrival, acknowledged throughput, broker headroom, consumer lag, drain and reconciliation from timestamped evidence. Show the configured target alongside the observed result. Keep consumer-owned Kafka settings and wire-contract changes under their existing ownership. |

Recommended implementation: keep validated, versioned configuration in PostgreSQL. Record the actor, reason, scope, old and new values and effective time. Restore a prior configuration as a new revision. For capacity qualification, divide peak rows by available delivery seconds and test whether both checkpointed delivery and actual consumer drain meet the window with agreed headroom. Set production defaults after measuring the intended infrastructure.

### Workload profile worksheet

Use the [editable CSV worksheet](workload-profiles.csv) for synthetic replay before operational figures are available. The provisional Ethiopian evening profile (ET-v1) covers three fictional banks, six contract topics and three alternative scenarios. Each row labels its inputs as assumptions. Replace them with aggregate evidence as it becomes available, keeping the profile revision used for each run.

| Scenario | Gateway input | Consumer input |
| --- | --- | --- |
| Normal day | Count new rows per feed in a typical delivery window and measure mean serialized value bytes per row. | Identify the consumer run covering that window, its start and the deadline for landed data. |
| Peak burst | Select the busiest shared interval across banks. Count each feed's arrivals during that same interval so the total represents concurrent demand. | Confirm the Kafka acknowledgement cutoff for inclusion in the intended run and the deadline for availability in the destination table. |
| Catch-up | At a common recovery instant, count rows awaiting production. Add new arrivals expected before the same cutoff. | At that instant, count already acknowledged records awaiting landing. Record the time available to drain accumulated and incoming work. |

Use offset-qualified timestamps with dates, and record the schedule timezone. The producer interval runs from availability of staged input or service recovery to its acknowledgement deadline. The consumer interval runs from when it can consume to the agreed landing deadline. Reference a gateway aggregate and a corresponding consumer run or test-table report. Identify forecast assumptions when measured counts are unavailable.

For feeds sharing a window, sum **new rows + pending producer rows** to get producer demand. Consumer demand adds **already acknowledged but unlanded rows** to that total, assuming all forecast input is valid. Divide each total by its own available seconds to obtain the minimum average rows/s for that stage. Estimate serialized value bytes by multiplying each feed's producer demand by its mean value size before summing. Replay staggered arrivals and overlapping deadlines on the target cluster since an average can hide a late burst.

#### Provisional Ethiopian evening profile

The National Bank of Ethiopia reports substantial digital payment activity across channels. That supports exercising transaction-heavy submissions. The quantities below are engineering choices for CTMS replay. National payment totals count a different population from CTMS feed rows. [NBE Financial Stability Report, payment systems section](https://nbe.gov.et/wp-content/uploads/2024/11/Financial-Stability-Report_NOV2024.pdf#page=57)

Use 24-hour East Africa Time (`Africa/Addis_Ababa`, UTC+03:00) and ISO Gregorian dates. The fixture date is interchangeable. For this evening scenario, adopt the design guide's proposed 18:30 acknowledgement cutoff and 19:00 consumer start, and assume a 20:00 landing deadline. These times describe CTMS replay on a synthetic business date. [Addis Ababa time zone](https://www.timeanddate.com/time/zone/ethiopia/addis-ababa)

For an ordinary evening, B03 supplies 100,000 transactions, one Feature per transaction, 2,000 account updates, 1,000 individual and 100 corporate customer updates, and 900 related-party rows. Multiply those counts by two for B02 and four for B01 to exercise unequal bank sizes. Assume 1,500 serialized value bytes per row across feeds until samples are available. The full 35-bank worst-case envelope in [Adding a node](#adding-a-node) is a separate scale test.

| Alternative evening scenario | Producer rows | Send window ends at 18:30 | Required send rows/s | Consumer rows | Required landed rows/s, 19:00–20:00 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Normal day, all inputs staged at 17:30 | 1,428,000 | 60 min | 397 | 1,428,000 | 397 |
| Peak burst, twice the ordinary rows staged together at 18:00 | 2,856,000 | 30 min | 1,587 | 2,856,000 | 794 |
| Catch-up, service resumes at 18:15 | 2,856,000 | 15 min | 3,174 | 3,570,000 | 992 |

Rates round the required stage averages up to whole rows/s before headroom. At catch-up, 1,428,000 new rows are ready alongside 1,428,000 older unsent rows. Another 714,000 older rows already have Kafka acknowledgements and still require landing. Start with a scaled-down synthetic replay that preserves bank/topic proportions and backlog states. Size the workers after full-window tests on the intended servers. Calibrate using aggregate manifest arrivals, serialized byte counts, broker acknowledgements and the corresponding consumer landing reports from an ordinary and a busy window.

## Phase checklist

Weeks follow design section 17 and assume one to two engineers. Record commit, fixture revision, deployment shape, measured results and reviewer for each exit gate. Overlapping weeks depend on the preceding evidence.

- [x] **0 · Weeks 1–2 · Producer development foundation.** The hosted stack passed, the contract catalog loads and the provisional interfaces above are recorded. Proceed with synthetic inputs. Carry partner and infrastructure confirmations into integration and pilot readiness.
- [x] **1 · Weeks 2–4 · Validate the contract.** The six-topic tests passed and the original hosted benchmark acknowledged one million synthetic messages at 12,278/s with 149.48 MiB peak worker RSS. The [Phase 1 handoff](handoff.md) records the baseline and profiling plan. A later single-worker run at `3007ec3` reached 18,380/s on one million messages with 134.43 MiB peak worker RSS, exceeding the 15,000/s planning target in that trial. [Foundation run 9](https://github.com/atenatiwosgetachew1-ET/CTMS_Data_Ingestion_Pipeline_v1/actions/runs/48869074746)
- [x] **2 · Weeks 4–6 · Deliver one synthetic bank.** Commit `34d3333` passed the hosted PostgreSQL/Kafka six-topic check, including duplicate registration, corruption, delivery failure and readback against synthetic expectations. Actual consumer test-table verification remains required before real bank data. [Foundation run 48782267092](https://github.com/atenatiwosgetachew1-ET/CTMS_Data_Ingestion_Pipeline_v1/actions/runs/48782267092)
- [x] **3 · Weeks 6–9 · Prove control and completeness.** At `2b0d536`, the GitHub-hosted PostgreSQL/Kafka suite passed checkpoint recovery, ambiguous-delivery blocking, scoped pauses and the stale-sender drill. Kafka readback showed that the correction stayed last after the expired worker resumed. The full-day test checked arrival and reconciliation outcomes for all 210 synthetic feeds, including the late, missing, corrected and empty cases. [Foundation run 13](https://github.com/atenatiwosgetachew1-ET/CTMS_Data_Ingestion_Pipeline_v1/actions/runs/48982534236)
- [ ] **4 · Weeks 9–11 · Qualify scale.** Hosted evidence covers worker, database, broker and synthetic consumer interruptions, queue saturation, clock skew and the three 1:50 ET-v1 workload scenarios. Normal-day, peak-burst and catch-up each reconciled 18 feeds with zero final lag on a single GitHub runner. The remaining gate is full-window measurement on the intended infrastructure, including worker count, recovery time, broker headroom, actual consumer drain and reconciliation, agreed deadlines and zero unexplained loss or order reversals. Schedule cross-machine recovery with the [future worker rollout](#adding-a-node). [Foundation run 27](https://github.com/atenatiwosgetachew1-ET/CTMS_Data_Ingestion_Pipeline_v1/actions/runs/49479696347)
- [ ] **5 · Weeks 11–13 · Pilot.** With approval, select 2–3 banks spanning size and format variation. Run alongside existing processing for at least a week. Exit with daily reconciliation, reviewed rejection reports and operations acceptance. Synthetic cohort review tooling exists; see [pilot and onboarding review](../README.md#synthetic-pilot-and-onboarding-review).
- [ ] **6 · Weeks 13–18 · Onboard waves.** Add 5–8 banks per wave, profile mappings and cutoff performance. Require three consecutive green reconciliation days before the next wave. Exit with all 35 banks and six categories reporting against agreed deadlines. The same synthetic review checks a 5–8 bank wave over three days.
- [ ] **7 · Weeks 14–19 · Coordinate historical loads.** Obtain consumer approval for chronological slices and handling of keys already updated by live traffic. Reserve live capacity, throttle below measured drain and stop if retention headroom falls below the agreed margin. Exit each slice only after consumer verification. Synthetic month-by-month admission exists; see [backfill admission](../README.md#synthetic-historical-backfill-admission). Executing a real backfill needs human approval.
- [ ] **8 · Weeks 18–20 · Hand over.** Drill database/staging restore, rollback and operator pause/resume. Agree recovery time and acceptable data loss with operations and test against both. Finalize dashboards, on-call ownership, secret rotation and capacity records. Exit on signed operational acceptance. A synthetic database and staging restore drill runs on Foundation; see the [draft runbooks](runbooks.md).

## Development and review

Use the AI guide's Astra High profile for architecture, contract correctness, partitioning and recovery. Use Sol Medium for bounded implementation, CI and documentation, and Sol High for multi-component tests. Escalate unresolved stale-worker, replay and security reviews to Astra Extra High or the available equivalent. Keep synthetic fixtures in feature branches. Attach test results and an independent diff review to each PR. Human owners approve contract changes, migrations, pilot access and backfill.

## Evidence still needed from the node owner

During a representative ingestion window capture the following read-only observations. Record the shared service metrics alongside the worker measurements. Confirm storage and network service levels with the VM provider because the guest sees virtual devices.

```bash
free -h
vmstat 1 10
df -h .
ip -s link
timedatectl status
docker compose version
```

For the capacity decision, also record peak staging bytes, acknowledged rows/s and consumer drain per run from the synthetic benchmark. Idle machine inventory cannot supply those figures.
