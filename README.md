# CTMS Data Ingestion Pipeline

The producer will deliver bank submissions from the gateway to six existing CTMS Kafka topics and reconcile delivery with the PySpark/Hudi consumers. Start with the [architecture and phased delivery checklist](docs/architecture-and-delivery.md).

## Phase 4 worker comparison

### Synthetic Feature prerequisites

For each new nonempty Feature submission, the gateway event supplies `transaction_dependencies`. List the complete set of Transaction submissions required for validation, including applicable corrections. Use each immutable gateway submission ID and its version. For example, a Feature depending on an original submission and one correction carries this event field.

```json
{
  "transaction_dependencies": [
    {"submission_id": "B01-transactions-original", "version": 1},
    {"submission_id": "B01-transactions-correction", "version": 2}
  ]
}
```

The Feature may arrive first. Both direct claims and queue discovery wait until every named same-bank Transaction submission has committed. The worker then validates the original staged rows against the bank's committed transaction timestamps. Missing references and conflicting timestamps retain their separate quarantine reasons. The declarations identify the required checkpoints. The validator reads the current committed timestamp for each key. Retries of a gateway event must repeat the same dependencies. Previously registered descriptors retain their original semantics, and empty submissions can omit the list.

The daily feed report shows `waiting_for_transaction` and the IDs of waiting submissions. On the isolated stack, an operations monitor can run `python3 -m ctms_producer.pipeline.feeds --isolated-dev 2026-11-01 --check-overdue` for a scheduled day. It prints affected feeds and exits 1 if any are waiting past their configured deadline. Passing the deadline leaves staged data eligible for later delivery. The synthetic gateway treats the declared list as complete for this Feature version. Confirm that guarantee and the cutoff with the gateway owner before pilot.

### One and two workers

On the isolated development stack, run `python3 -m benchmarks.phase4 --isolated-dev` for one worker or add `--workers 2` for two worker processes on the same host. Foundation runs both trials after the direct Kafka benchmark. Each trial stages 24,576 full-width synthetic rows from B01–B04 across all six topics, with 1,024 rows per submission and 512 per chunk. Each worker handles whole banks so Transaction submissions finish before their corresponding Feature submissions. The workers share a global limit of 15,000 messages/s and bank rates are unlimited. Each trial uses a fresh PostgreSQL schema and temporary staging directory.

The summary reports registration time (including checksum verification), aggregate worker CPU seconds, time with both workers active, and acknowledgement rates. The worker rate uses the interval from the first worker starting delivery to the last worker finishing. The registration-through-delivery rate also includes starting the worker processes. Fixture generation and schema setup precede both timers. Each trial requires 24 committed submissions, 48 matching chunk receipts, 24,576 acknowledged rows, zero rejections and zero field diagnostics. The two-worker trial also checks that their delivery intervals overlap. Consumer drain and two-node scaling have separate Phase 4 gates.

## Local development

### Kafka broker interruption drill

On the isolated CTMS Compose stack, run `python3 -m benchmarks.broker_interruption --isolated-dev`. This stops the stack's Kafka service after the first chunk commits and keeps PostgreSQL running. The sender must exit with its second chunk parked. Both the original submission and its correction must remain unavailable for automatic delivery.

The drill restarts the same broker container, checks the run's Kafka offsets for the single acknowledged update, and releases the parked attempt only after the sender has exited and the failed update is confirmed absent. It then retries chunk 1 and delivers the correction. The Foundation summary records the partition, the observed sequence (12500, 12000, 777) and elapsed time from the broker restart request through the final commit. The distinct-host worker drill is scheduled with the future worker rollout.

### PostgreSQL interruption drill

On the isolated Compose stack, run `python3 -m benchmarks.postgres_interruption --isolated-dev`. The drill stops PostgreSQL after Kafka acknowledges chunk 1 and before its receipt is written. It checks the Kafka sequence during the outage, restarts the same database container and opens a fresh connection. The original chunk 0 receipt and the active chunk 1 attempt must survive. The original submission stays in `producing`, the correction stays pending, and both direct claims and queue discovery must block. The second Kafka readback must show exactly 12500 followed by 12000 for the test key.

The summary reports the unresolved ordinal, checkpointed row count, Kafka sequence and time from the restart request to a usable database connection. The second record already landed, so this scenario requires reconciliation before an operator can resume the affected lane.

### Database and staging restore drill

On the isolated Compose stack, run `python3 -m benchmarks.restore_drill --isolated-dev`. The drill delivers one synthetic submission, then backs up its control-plane schema with `pg_dump --format=custom --schema` and copies the staging tree. Next it delivers a correction, so Kafka moves past the backup. It then drops the schema, deletes the staging tree and restores both from the backup. It pauses delivery globally before any worker can reserve work.

The restored submissions and chunk receipts must match the backup exactly. Kafka readback must show one acknowledged record that the restored receipts do not describe. The gateway re-stages and re-registers the lost correction, and it must stay ineligible until the pause is lifted. After resuming, Kafka must read 12500, 12000, 777, 777: the same version again, never an older one after a newer one.

The summary reports dump size, backup time, restore-and-fence time, time from restore start to redelivery, records beyond the backup and the control events. The operator procedure is in the [runbooks](docs/runbooks.md#restore-postgresql-and-staging-from-backup).

### Consumer interruption drill

On the isolated Compose stack, run `python3 -m benchmarks.consumer_interruption --isolated-dev`. The first consumer lands one update in a synthetic PostgreSQL sink, commits its Kafka group offset and exits abruptly. The producer delivers a correction while that consumer is down. A fresh consumer in the same group resumes at the broker-stored offset and drains the closed partition window. Foundation checks the landed sequence (12500, 12000, 777), compares the actual key digests and imports a report covering the two committed submissions and one distinct landed key.

The summary records the starting, resumed and final offsets, backlog at restart and reconciliation status. This drill covers interruption immediately after a successful group checkpoint. A crash between a sink write and an offset commit and production PySpark/Hudi recovery require separate evidence.

### ET-v1 scaled catch-up

For the three-bank Ethiopian planning scenario, run `python3 -m benchmarks.et_catchup --isolated-dev` on the isolated development stack. The replay reads the catch-up rows from the [planning worksheet](docs/workload-profiles.csv) at 1:50 scale. One checkpointing worker first delivers the previously acknowledged cohort while the synthetic consumer holds its starting offsets. At recovery, 14,280 records are already in Kafka, 28,560 are staged and pending, and 28,560 new rows are due. The consumer must land 71,400 unique key/value pairs across 18 feeds and reconcile three submissions per feed. Foundation reports recovery-send and synthetic-drain durations. Repeated text supplies the worksheet's serialized value sizes. Network compression, wall-clock deadlines and production consumer capacity require separate measurements.

Foundation repeats ET-v1 on the same runner with two worker processes and the same fixture ID. The second trial uses identical Kafka keys and values, a fresh schema and a fresh consumer group. B01 accounts for four sevenths of the rows and runs in one batch. B02 and B03 share the other batch. Delivery must overlap in both recovery cohorts. The recovery timer starts after checking the initial Kafka and PostgreSQL counts and ends when the last new submission commits. It includes registration of the new cohort and opening the cohort delivery connections. Both trials use this timer and report recovery rows/s. To reproduce the pair, take the first trial's `fixture_id` and pass `--workers 2 --fixture-id ID` on the second invocation.

### ET-v1 normal-day and peak-burst arrivals

Use `python3 -m benchmarks.et_catchup --isolated-dev --scenario normal-day` or select `--scenario peak-burst`. Foundation runs each on one checkpointing worker, using its own schema and consumer group. Each trial starts the consumer at the broker end and registers one new submission per bank/topic. At 1:50 scale the normal evening has 28,560 new rows and the simultaneous peak has 57,120. Each must reconcile all 18 feeds, verify its chunk receipts and drain to zero lag. The send timer includes registration and worker startup, and the sink drain is timed separately. These replays use the worksheet volumes with all inputs staged at the start of delivery.

### Repeat the hosted baseline on an isolated worker server

Use the ET-v1 replay with the six disposable development topics and a development database that permits temporary drill schemas. The trial verifies every record added to its topic windows, so reserve those topics for the trial while it runs. With the local Compose stack the command uses loopback defaults. For separately hosted development services, set `CTMS_DRILL_DSN` and `CTMS_DRILL_BROKER` in the worker host's environment through the usual configuration channel. The coordinator, spawned delivery processes and synthetic consumer use those endpoints. The Kafka clients use the development stack's plaintext listener configuration.

The following four commands use the fixture IDs and worker assignments from Foundation run 27. Run them sequentially from the checkout on the isolated worker host. Each trial creates a fresh schema and consumer group and reports its measured interval in JSON.

```bash
python3 -m benchmarks.et_catchup --isolated-dev --scenario normal-day --fixture-id b5b74ac73a174e45a6b25161aa28b779
python3 -m benchmarks.et_catchup --isolated-dev --scenario peak-burst --fixture-id 2c337875f8cf4539be7c14836e2949f4
python3 -m benchmarks.et_catchup --isolated-dev --fixture-id 28dc6127a91a4aff93c7e30f8a8eb296
python3 -m benchmarks.et_catchup --isolated-dev --workers 2 --fixture-id 28dc6127a91a4aff93c7e30f8a8eb296
```

Keep the JSON with the tested commit, worker host and resource limits, location of staging, PostgreSQL and Kafka, concurrent load and broker disk/network measurements for the same interval. Check receipts, matched feeds and final lag before comparing elapsed times. Both worker processes in the fourth trial run on the same host. The two-host recovery drill and real consumer verification have their own evidence. [Hosted baseline](https://github.com/atenatiwosgetachew1-ET/CTMS_Data_Ingestion_Pipeline_v1/actions/runs/49479696347)

### Sustained consumer lag

On the isolated Compose stack, run `python3 -m benchmarks.consumer_lag --isolated-dev`. On one runner, a checkpointing worker delivers four one-row chunks per round for eight successive versions of a synthetic transaction. The consumer lands one record per round and commits its Kafka group offset. The broker end offset and group checkpoint must show backlogs of 3, 6, 9, 12, 15, 18, 21 and 24 records. The drill then lifts the read limit and checks for zero lag, all 32 chunk receipts, ordered Kafka and sink values, and a matched report for one distinct key. The summary records the offsets and time to drain the final 24 records. This measures a controlled backlog on the synthetic sink.

### Worker clock skew

On the isolated development stack, install the drill dependency with `python3 -m pip install time-machine==3.2.0` and run `python3 -m benchmarks.clock_skew --isolated-dev`. The drill uses two PostgreSQL sessions in one Python process. It shifts the original worker's Python wall clock ten minutes behind and the replacement's ten minutes ahead during their respective calls. PostgreSQL measures the five-second pre-send lease on its own clock. The drill checks early takeover, expired authorization and stale completion, then verifies the replacement's receipts and the ordered Kafka values 12500, 12000 and 777. Foundation publishes the result under **Worker clock skew and lease expiry**.

### Run the checkpoint recovery drill on two development hosts

Use the same revision on both hosts with the project dependencies installed, a common writable staging directory and a disposable PostgreSQL database and Kafka cluster reachable from both. Set `CTMS_DRILL_DSN` and `CTMS_DRILL_BROKER` on both hosts to the shared development endpoints. Provision the synthetic topics first. The broker must advertise a listener reachable from both hosts. Foundation rehearses the same drill using two sequential containers, a shared staging mount and the loopback Compose services on one Linux runner.

Generate a fresh UUID with `python3 -c 'import uuid; print(uuid.uuid4())'` and set `DRILL_ID` to that value on both hosts. On host A run

```bash
python3 -m benchmarks.recovery --isolated-dev node-a /mnt/ctms-dev-stage "$DRILL_ID"
```

Host A exits with status 75 after verifying the bytes of chunk 1, while it still holds the pre-send reservation. Chunk 0 already has a durable receipt. Once that worker has exited, run the replacement on host B

```bash
python3 -m benchmarks.recovery --isolated-dev node-b /mnt/ctms-dev-stage "$DRILL_ID"
```

The replacement waits for PostgreSQL's ordinary reservation expiry, claims a fresh attempt, and checks that its receipt starts at ordinal 1. It reads the Kafka offset window for the run's unique key and checks that 12500 and 12000 each arrived once in that order on one partition. Recovery seconds use the database clock from the loss marker to the replacement's final checkpoint, including any delay starting host B. A successful run removes its private database schema. The staging files remain under the run UUID for inspection. Retain the result with the host identities for the two-node gate. Loss after Kafka acceptance and before its database receipt follows the ambiguous-delivery recovery procedure below.

On the shared LinkX production VM, start with [agent instructions](AGENTS.md) and the [session handoff](docs/handoff.md).

On an isolated development machine with Docker Engine and Compose v2 supporting `up --wait`, run `bash scripts/check-dev.sh --isolated-dev`. This starts a disposable single-broker Kafka environment, creates the six development topics and checks PostgreSQL. Host clients use Kafka at `127.0.0.1:19092` and PostgreSQL at `127.0.0.1:15432`. Use synthetic fixtures. Run `docker compose stop` to release memory after development.

## Wire contract

The [field catalog](spec/topics.json) records ordered key components, mandatory fields and field types for all six topics. In a Python 3.12 development environment with `python3 -m pip install -r requirements.txt`, run `python3 -m unittest discover -s tests -v` to check the synthetic examples offline. With the supplied consumer contract at `docs/PRODUCER_CONTRACT.md`, run `python3 scripts/generate-spec.py --check` to check for drift. After an approved contract change, regenerate with `python3 scripts/generate-spec.py` and review the diff.

## Phase 1 producer

Construct `TopicEncoder` from a topic's generated spec, the expected submission bank, the allowed bank registry and an explicit reference date for past-only fields. Pass a bank's approved source-to-contract mapping as `aliases` and enable `month_first` only for a bank with that source convention. Feature encoding requires transaction timestamps indexed by the case-preserving pair `(bank_id, transaction_id)`.

`encode` returns a UTF-8 key, a flat JSON value and field-level diagnostics, or raises `Quarantine` with a reason. Optional invalid numbers, dates and coordinates are omitted and reported. Numeric strings convert only when representable without changing their decimal value. Supply decimal source amounts as strings or Decimal before conversion to a binary float. Use `encode_batch` with a bounded Polars frame to receive one success or rejection per row in source order. Load mixed-type source columns losslessly before constructing a frame.

On a dedicated development host, start the disposable topics with `bash scripts/check-dev.sh --isolated-dev`, then run `python3 -m benchmarks.phase1 --isolated-dev`. The default trial generates and sends one million synthetic messages across 35 banks and six topics. It reports acknowledged throughput, worker CPU seconds, peak RSS and average value size. The GitHub Foundation job runs this trial on its hosted runner. If throughput is below the guide's 15,000/s planning target, profile generation, Polars projection, row conversion and broker delivery separately, then move the dominant conversion into column expressions and repeat on the same runner class.

## Phase 2 synthetic hand-off

With the isolated Compose stack running, exercise the checked-in gateway event:

```bash
python3 -m ctms_producer.pipeline.demo --isolated-dev tests/fixtures/partner/gateway-event.json
python3 -m unittest discover -s tests/integration -v
```

The demo registers B01's first submission for a topic, checks the staged bytes and row counts, and claims it in PostgreSQL before delivery. Repeating the demo returns the existing state. Quarantined rows retain the chunk and line pointer. Features use timestamps from previously committed Transactions. Each synthetic chunk must fit in worker memory. The Phase 3 development schema admits multiple versions and upgrades existing Phase 2 submissions as version 1. A failed or interrupted send leaves the submission parked or producing for review, since some messages may already have reached Kafka.

The integration suite creates a fresh database schema per case and reads the Kafka offsets written during its run. Run it against a dedicated, idle development stack. It checks six topics, exact key/value order per key, duplicate events, invalid input and delivery failure. The consumer report fixture supplies the expected distinct-key count for the transaction feed. Partner test-table verification remains a pilot gate.

## Phase 3 worker reservations

For this synthetic gateway, each bank/topic assigns contiguous positive versions starting at 1 across business dates. A version can arrive early. Its worker becomes eligible after the preceding version commits. Agree the source sequence with the gateway owner before integration. Repeated keys within a submission stay in source order on one worker.

On the isolated stack, `python3 -m ctms_producer.pipeline.demo --isolated-dev --next tests/fixtures/partner` discovers an eligible submission and works through its chunks in manifest order. Use the same immutable staging root on every worker. PostgreSQL enforces a 60-second pre-send reservation for the next chunk. Each chunk's flush, delivery counts, quarantine entries and key digests must agree before the worker records its receipt. After a checkpoint another worker can reserve the next ordinal. Transaction timestamp references become visible to Feature submissions when the entire Transaction submission commits.

### Recover an interrupted chunk

A worker interrupted during staging can be replaced after its pre-send reservation expires. Run the normal worker again. It skips ordinals with committed receipts. A worker interrupted after send authorization can leave the submission `producing` or `parked`. Inspect `state`, `active_chunk`, `attempt` and `failure` on the submission, and inspect `chunk_receipts` for its completed ordinals. Older parked submissions without a recorded ordinal require separate investigation.

For the isolated stack, first retire the previous sender, resolve its outstanding Kafka requests, and reconcile the affected partition offsets and staged rows. If the evidence establishes that **zero messages from the unfinished chunk reached Kafka**, release that exact attempt and run a worker again:

```bash
python3 -m ctms_producer.pipeline.recovery --isolated-dev SUBMISSION_ID ORDINAL ATTEMPT_UUID \
  --sender-retired --confirmed-unsent --evidence "reference to sender and broker checks"
```

The operator supplies the evidence. PostgreSQL audits a successful release in `chunk_recoveries`. A failed match on the attempt, ordinal or version leaves the lane as it was. Keep partially landed or indeterminate deliveries blocked for consumer-assisted resolution. Preserve their staging and broker evidence.

## Pause and resume delivery

On the isolated development stack, initialize or upgrade the schema and use the updated worker on every node. The demo also initializes the schema. Operators can target a single bank/topic pair, an entire bank, a topic across banks, or all delivery.

```bash
docker compose exec -T postgres psql -U ctms -d ctms -v ON_ERROR_STOP=1 < ctms_producer/pipeline/schema.sql
python3 -m ctms_producer.pipeline.controls --isolated-dev pause B01 ctms.master.account --reason "Review source correction"
python3 -m ctms_producer.pipeline.controls --isolated-dev status B01 ctms.master.account
python3 -m ctms_producer.pipeline.controls --isolated-dev resume B01 ctms.master.account
```

Use `pause B01` for all topics at B01, `pause ctms.master.account` for that topic at every bank, or `pause global` for all delivery. Use the same target with `status` and `resume`. Each pause also covers future registrations. For example, resuming B01 while the account topic is paused makes its other topics eligible and keeps its account submissions pending.

The status field `scope_paused` reports the selected control's own setting. `paused` includes any broader pause covering the entire selection. Inspect a specific lane for narrower exceptions. `active_pauses` lists the applicable paused bank/topic pairs, where `*` means all. `producing` counts authorized submissions in the selection, including any awaiting recovery.

A pause blocks new reservations and invalidates matching pre-send tokens. A chunk already authorized to send can finish. Once all applicable pauses clear, workers can acquire fresh reservations under the usual version gate. PostgreSQL records each change of state with its scope, time, database user and optional reason in `lane_control_events`.

## Deploy a producer worker

Every command takes either `--isolated-dev` (loopback Compose stack, synthetic banks, schema applied on demand) or `--env` (settings from the environment, with no fallback to development values). Deployed commands refuse to run until the control-plane schema is migrated.

| Variable | Needed by | Meaning |
| --- | --- | --- |
| `CTMS_PG_DSN` or `CTMS_PG_DSN_FILE` | all | PostgreSQL connection string. Prefer the `_FILE` form with a mounted secret. The synthetic development password is rejected. |
| `CTMS_BANKS` | all | Comma-separated registry of bank identifiers this deployment accepts. |
| `CTMS_STAGING_ROOT` | all | Existing absolute path of the staging tree shared with the gateway. |
| `CTMS_KAFKA_BOOTSTRAP` | worker | Kafka bootstrap servers. |
| `CTMS_KAFKA_SECURITY_PROTOCOL` | worker | `SASL_SSL`, `SSL` or `SASL_PLAINTEXT`. `PLAINTEXT` also needs `CTMS_ALLOW_PLAINTEXT_KAFKA=1`. |
| `CTMS_KAFKA_SASL_MECHANISM`, `CTMS_KAFKA_USERNAME`, `CTMS_KAFKA_PASSWORD` or `CTMS_KAFKA_PASSWORD_FILE` | worker with SASL | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`, with the write-scoped credential issued by the consumer team. |
| `CTMS_KAFKA_SSL_CA_LOCATION` | optional | CA bundle file for the broker certificates. |
| `CTMS_WORKER_ID` | optional | Stable worker name for logs; defaults to host name and process ID. |
| `CTMS_LOG_LEVEL` | optional | `DEBUG`, `INFO` (default), `WARNING` or `ERROR`. |
| `CTMS_METRICS_PORT` | optional | Serve Prometheus metrics at `/metrics` on this port. |

```bash
python3 -m ctms_producer.pipeline.migrate --env status   # exit 1 while anything is pending or changed
python3 -m ctms_producer.pipeline.migrate --env apply    # one transaction under an exclusive lock
python3 -m ctms_producer.service --env                   # long-running worker
docker build -t ctms-producer . && docker run --stop-timeout 60 --env-file worker.env ctms-producer
```

The worker logs one JSON object per line with identifiers, counts and durations only; row values and exception messages are never logged. SIGTERM stops it at the next chunk boundary, leaving the submission pending for any worker to resume. Metrics include acknowledged and rejected rows, committed chunks and chunk time per bank and topic, committed submissions, delivery failures, worker errors, last commit time and `ctms_worker_up`. `health --format prometheus` writes the control-plane checks as gauges for the node-exporter textfile collector. Schema changes follow [the migration rules](ctms_producer/pipeline/migrations/README.md).

## Check producer health

```bash
python3 -m ctms_producer.pipeline.health --isolated-dev
```

The command reads the control plane in one read-only snapshot and reports seven checks. They are paused scopes, producing submissions with no chunk receipt for 10 minutes, parked submissions, and pending work older than 60 minutes. They also cover committed submissions rejecting over 2% in the last 7 days, feeds whose latest consumer report is not `matched`, and recent manual chunk recoveries. It exits 1 when any check has rows; `--format prometheus` prints one gauge per check and always exits 0. Override thresholds with `--stall-minutes`, `--pending-minutes`, `--rejection-rate` and `--lookback-days`. The [runbooks](docs/runbooks.md#check-producer-health) give the first action for each check.

## Limit Kafka send rates

On the isolated stack with the current schema, set the combined allowance for all workers and, optionally, a lower allowance for a bank. Rates use messages per second across all topics. Each configured token bucket starts full and can hold one second of credit. Both the global and bank buckets must have credit for a send. The default is unlimited.

```bash
python3 -m ctms_producer.pipeline.limits --isolated-dev global --set 1500
python3 -m ctms_producer.pipeline.limits --isolated-dev B01 --set 100
python3 -m ctms_producer.pipeline.limits --isolated-dev B01
python3 -m ctms_producer.pipeline.limits --isolated-dev B01 --clear
python3 -m ctms_producer.pipeline.limits --isolated-dev global --clear
```

These example values apply to the synthetic stack. PostgreSQL uses its own clock and debits both buckets in a separate, short transaction before the worker enqueues messages. A worker requests up to 32 permits at once and discards unused permits after 100 ms or at the end of the chunk. Live changes apply to subsequent grants. A queue-full retry reuses the permit for that message. The single-worker encoder benchmark measures its own direct Kafka path.

## Phase 3 daily feed arrivals

On the isolated synthetic stack, schedule the 35 banks and six catalog topics for a business date with an explicit arrival deadline. This example uses UTC. The production timezone and cutoffs require owner confirmation.

```bash
python3 -m ctms_producer.pipeline.feeds --isolated-dev 2026-11-01 --deadline 2026-11-01T18:30:00+00:00
python3 -m ctms_producer.pipeline.feeds --isolated-dev 2026-11-01
```

Both commands print the current 210-row report. Repeating the same schedule is safe. An absent feed moves from `expected` to `missing` at its deadline. A registered empty manifest has a submission ID and zero expected rows. Arrival timeliness uses the first registered submission for that date, while the delivery state and row count follow the highest version. A correction can therefore be pending on a feed that first arrived on time. Historical submissions with insufficient receipt-time evidence report `unknown`.

## Phase 3 consumer reconciliation

On the isolated stack, import a closed consumer run with
`python3 -m ctms_producer.pipeline.reconciliation --isolated-dev tests/fixtures/partner/consumer-report.json`.
The example describes a historical window. For a fresh demo, give the report a new run ID and offset-qualified bounds around the actual delivery. The integration test reproduces the fixture's historical times.

Each report row identifies a bank, topic and business date. The synthetic comparison uses a start-inclusive, end-exclusive window. The worker records key digests and producer-side rejection and date counts in the same transaction as successful delivery. Repeated keys count once across chunks and submission versions in that window. An unexplained consumer quarantine or invalid date is a discrepancy even if the producer also rejected source rows. The producer removes or rejects the affected data before sending.

Only deliveries wholly inside the window supply complete evidence. Overlapping sends, uncertain attempts, legacy deliveries without timestamps, and feeds without any covered submission cannot substantiate a match. An explicit committed zero-row submission can. The import prints per-feed evidence and exits with status 1 if a reported feed has a mismatch or insufficient evidence. Reimporting the same run returns its original comparison. Conflicting reuse of a run ID fails. The daily feed report includes the latest reported window and covered version. Feeds omitted from a report receive no result for that window. Confirm window and counting rules with the consumer team before pilot.

The hosted integration test `test_full_business_day` exercises all 35 banks and six topics across the 07:00 and 19:00 synthetic reporting windows. It builds the consumer counts from Kafka readback and checks every feed's final arrival, delivery, and report coverage, including a correction omitted from the second report.

## Synthetic pilot and onboarding review

These commands prepare the Phase 5 and 6 evidence review using synthetic banks only. Real pilot banks require owner approval and actual consumer evidence.

On the isolated stack, review a cohort with
`python3 -m ctms_producer.pipeline.rollout --isolated-dev pilot 2026-11-07 B01 B02`.
A `pilot` names 2–3 distinct banks and covers 7 days ending on the given date. A `wave` names 5–8 banks and `fleet` all 35. Both cover 3 days. The review builds the expected bank × topic × day grid independently, so absent schedules, submissions and reports count against the cohort. Each feed must be scheduled, arrive by its deadline, commit with zero rejections and invalid dates, and have every submitted version covered by a matching consumer comparison. The command prints per-day issues and exits with status 1 until every reviewed day is complete and the last three are clean. A passing result means the cohort is ready for human review. It does not approve the next stage.

## Synthetic historical backfill admission

This command exercises the Phase 7 pacing rules. Running a real backfill requires consumer approval of ordering, pacing and verification, and human approval to execute.

Give the coordinator one synthetic bank's complete, chronological history as a JSON array of gateway events whose manifests are staged beside it. Each lane's versions must be consecutive from 1. Run
`python3 -m ctms_producer.pipeline.backfill --isolated-dev plan.json --backlog 0 --drain-per-second 500 --retention-seconds 604800 --reserve-seconds 86400`
with current observations. Each invocation admits at most one complete calendar month by registering its submissions. While it decides, it holds the bank's exclusive registration lock, so ordinary gateway registration for that bank waits. Other banks proceed.

The coordinator holds (exit status 1) when:

- the bank has submissions outside the plan, a month is only partly registered, or a later month was registered first;
- an admitted month is not yet committed with zero rejections and invalid dates and matched by a covering consumer comparison for every version;
- the bank has no send limit below a configured global limit, which reserves live capacity, or the drain rate is zero;
- sending at the bank limit and then draining the existing backlog plus the month at the given rate, plus the reserve, would reach the retention period.

Retrying rechecks the staged descriptors of registered submissions. Once every month has reconciled cleanly, the result is `complete`. The hosted backfill tests cover each hold, the retention boundary, month-by-month admission and the registration lock.

## GitHub workflow

Work on a feature branch, run the development check, and open a pull request to main. The Foundation workflow runs the same smoke check on a GitHub runner. Attach the relevant phase gate evidence and obtain human review before merge.
