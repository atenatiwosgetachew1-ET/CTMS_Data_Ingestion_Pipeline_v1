# CTMS operator runbooks · draft for Phase 8

These procedures apply to the CTMS producer only. The gateway's staging writes and the consumer's Kafka topics and sinks belong to the partner teams. Each step names the evidence to keep. Recovery time and acceptable data loss targets are **not yet agreed** with operations; record measured values against them once they exist.

Drill status: the [restore drill](../README.md#database-and-staging-restore-drill) runs on the synthetic GitHub stack. It is single-host evidence until repeated on the intended servers.

## Pause and resume delivery

Use the [pause and resume commands](../README.md#pause-and-resume-delivery) with a `--reason`. A pause blocks new reservations and invalidates unused pre-send tokens. A chunk already authorized to send can finish, so wait until `status` shows `producing: 0` for the scope before treating it as quiet. Every change is recorded in `lane_control_events` with its time, database user and reason.

## Restore PostgreSQL and staging from backup

A restore rolls the control plane back to the backup point. Kafka does not roll back. Any record acknowledged after the backup is in Kafka but absent from the restored receipts. Treat Kafka readback as the record of what was sent.

1. **Stop every worker** and confirm their processes have exited. A paused database cannot revoke requests already buffered in a live producer.
2. **Restore PostgreSQL and staging from the same backup point.** Restore the control-plane database with `pg_restore --exit-on-error` and the staging tree from its matching copy. Record the backup identity and the start time.
3. **Fence delivery before starting any worker:** `controls pause global --reason "restore: reconcile before resuming"`. Confirm `paused: true`.
4. **Check the restored state.** Record counts of submissions by state and of chunk receipts. Note every submission in `producing` or `parked`.
5. **Reconcile against Kafka.** For each lane active since the backup, read Kafka from the restored receipts' positions and list acknowledged records the restored receipts do not describe. Use the consumer team's landing evidence where it exists.
6. **Do not release an in-flight chunk from the restored state** unless Kafka readback proves none of its records landed. `recovery.release_unsent` records an evidence reference but cannot check Kafka itself; the operator must. Re-sending a chunk that already landed after a newer version was delivered would reverse version order at the consumer.
7. **Ask the gateway to re-notify** submissions registered after the backup point. Registration is idempotent by submission ID, and re-sending the same version produces duplicates of the same version, which the consumer must treat as idempotent.
8. **Resume** with a reason that cites the reconciliation evidence, then watch the first commits and the daily reconciliation.

Evidence to keep: the backup identity, restore start and finish times, the restored state counts, the Kafka readback ranges and findings, the pause and resume events, and the consumer team's confirmation.

## Check producer health

Run `python3 -m ctms_producer.pipeline.health --env` (or `--isolated-dev` on the synthetic stack). It reads the control plane in one read-only snapshot and prints the rows that need attention for each check. It exits 1 if any check has rows, so a scheduler or monitor can alert on the exit code, and a dashboard can chart the same queries from `ctms_producer/pipeline/health.py`.

| Check | Default threshold | Meaning and first action |
| --- | --- | --- |
| `paused_scopes` | any | An operator pause is in force. Confirm the reason is still current before resuming. |
| `stalled_producing` | 10 min without a new chunk receipt | A sender owns the submission but is not progressing. Confirm the worker is alive. If it is gone, follow [recover an interrupted chunk](../README.md#recover-an-interrupted-chunk) with Kafka readback. |
| `parked` | any | Delivery stopped on an error. Read `failure`, fix the cause and reconcile before releasing. |
| `aged_pending` | 60 min since registration | Work is not being picked up. Check pauses, the version gate, `waiting_for_transaction` and worker capacity. |
| `high_rejection` | over 2% of a committed submission, last 7 days | Possible systemic source problem; the design guide's starting threshold is 1–2%. Review quarantine reasons with the bank before the next delivery. |
| `consumer_not_matched` | latest report not `matched`, last 7 days | The consumer's landing evidence disagrees or is insufficient. Compare with `reconciliation` output and contact the consumer team. |
| `recent_recoveries` | last 7 days | Manual releases of unsent chunks. Confirm each cites valid evidence. |

Per-day arrival and deadline status remains in `python3 -m ctms_producer.pipeline.feeds --isolated-dev <date>`. The thresholds are starting values for operations to confirm.

## Roll back a producer release

Workers are stateless: all delivery state is in PostgreSQL and staging. The image is built from `Dockerfile` with pinned `requirements.txt`. Schema changes are versioned migrations recorded in `schema_migrations` with checksums (see [migration rules](../ctms_producer/pipeline/migrations/README.md)).

1. **Pause** the scopes the release affects, or `global`, with a reason naming the release.
2. **Stop the new workers** with SIGTERM. Each finishes its current chunk and exits; `controls status` must then show `producing: 0` for the scope.
3. **Start the previous image** with the same environment.
4. **Keep the schema.** Migrations are additive, so the previous release ignores new columns and tables, and receipts written by the new release remain valid evidence. Deployed commands accept versions applied by a newer release; `migrate status` lists them as `unknown`, and `migrate apply` from the older release refuses to run. Never delete `schema_migrations` rows.
5. **Check health**, then **resume** with a reason citing the rollback.

The contract revision (`spec/topics.json`) must not change in a producer-only rollback; a contract change is a consumer-coordinated release.

## Rotate credentials

Workers read the PostgreSQL DSN and Kafka password from `CTMS_PG_DSN_FILE` and `CTMS_KAFKA_PASSWORD_FILE` (or the plain variables). They read them once at start, so a rotation is a rolling restart.

1. **Issue the new credential alongside the old one.** PostgreSQL: a new password or role. Kafka: a new write-scoped credential from the consumer team, who own the topics. Staging: new read access from the gateway team.
2. **Update the mounted secret files**, then **restart workers one at a time** with SIGTERM. Each stops at a chunk boundary and its submission resumes on another worker.
3. **Confirm** each restarted worker logs `worker_started`, its `ctms_worker_up` is 1, and a chunk commits for each affected scope.
4. **Revoke the old credential**, then confirm no worker or job still connects with it.

## Still to write before operational acceptance

- Recovery time and data-loss targets agreed with operations, and drill results measured against them on the intended servers.
- Backup schedule, retention and off-host copy for PostgreSQL and staging, owned with the gateway team.
- A rotation drill on the intended servers with real secret mounts.
- Alert rules and routing for `ctms_worker_up`, delivery failures, last commit age and the health gauges; dashboards on the same metrics; on-call ownership.
