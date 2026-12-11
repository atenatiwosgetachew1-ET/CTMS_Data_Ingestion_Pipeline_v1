# CTMS Data Ingestion Pipeline

The producer will deliver bank submissions from the gateway to six existing CTMS Kafka topics and reconcile delivery with the PySpark/Hudi consumers. Start with the [architecture and phased delivery checklist](docs/architecture-and-delivery.md).

## Local development

On the shared LinkX production VM, start with [agent instructions](AGENTS.md) and the [Phase 0 handoff](docs/handoff.md).

On an isolated development machine with Docker Engine and Compose v2 supporting `up --wait`, run `bash scripts/check-dev.sh --isolated-dev`. This starts a disposable single-broker Kafka environment, creates the six development topics and checks PostgreSQL. Host clients use Kafka at `127.0.0.1:19092` and PostgreSQL at `127.0.0.1:15432`. Use synthetic fixtures. Run `docker compose stop` to release memory after development.

## GitHub workflow

Work on a feature branch, run the development check, and open a pull request to main. The Foundation workflow runs the same smoke check on a GitHub runner. Attach the relevant phase gate evidence and obtain human review before merge. The worker, planner and consumer reconciliation are planned components.
