# Working in CTMS

Start with `git status -sb`, [the session handoff](docs/handoff.md) and the current gate in [the delivery checklist](docs/architecture-and-delivery.md). Preserve existing work. Consult the supplied design and AI development guides for the task at hand.

Before starting each new phase, tell the user the phase name, its recommended model and reasoning effort from the AI development guide, and any task-specific model assignment. Describe the active model setting only when it is known.

This checkout shares a production VM with LinkX. Repository edits, lightweight static checks and read-only capacity observations are appropriate here. Direct Compose, integration tests, benchmarks and failure drills to an isolated development host or GitHub-hosted runner. Coordinate any proposed on-host services, package installations, resource limits and rollback with the owner before changing the host. Keep LinkX configuration, credentials, ports and data outside CTMS work.

Use synthetic fixtures. Derive field names, keys and test expectations from the approved consumer contract. Track unresolved contract decisions in the handoff. Production Kafka topics belong to the consumer team.

For every throughput or recovery result, name the host environment, worker topology and workload. GitHub Actions exercises the synthetic development stack. Report Phase 1 direct Kafka throughput separately from Phase 4 checkpointing worker throughput. Check expected values against Kafka readback, database receipts and consumer window evidence as appropriate. Actual consumer verification requires the consumer team's landing evidence.

Keep Phase 4 open until representative measurements on the intended worker infrastructure support sizing and the delivery window. Commission cross-machine recovery when workers on two separate development servers are available. Record a two-container run on one runner as single-host evidence. Follow the [measurement requirements](docs/architecture-and-delivery.md#interpreting-test-results).

At session end update the handoff with the branch, changes, commands actually run, results, open decisions and next executable task. Mark phase gates complete only when the evidence in the delivery checklist exists.
