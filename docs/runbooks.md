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

## Still to write before operational acceptance

- Recovery time and data-loss targets agreed with operations, and drill results measured against them on the intended servers.
- Backup schedule, retention and off-host copy for PostgreSQL and staging, owned with the gateway team.
- Release rollback for the producer, secret rotation, dashboards, alert routes and on-call ownership.
