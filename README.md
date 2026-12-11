# CTMS Data Ingestion Pipeline

The producer will deliver bank submissions from the gateway to six existing CTMS Kafka topics and reconcile delivery with the PySpark/Hudi consumers. Start with the [architecture and phased delivery checklist](docs/architecture-and-delivery.md).

## Local development

On the shared LinkX production VM, start with [agent instructions](AGENTS.md) and the [Phase 0 handoff](docs/handoff.md).

On an isolated development machine with Docker Engine and Compose v2 supporting `up --wait`, run `bash scripts/check-dev.sh --isolated-dev`. This starts a disposable single-broker Kafka environment, creates the six development topics and checks PostgreSQL. Host clients use Kafka at `127.0.0.1:19092` and PostgreSQL at `127.0.0.1:15432`. Use synthetic fixtures. Run `docker compose stop` to release memory after development.

## Wire contract

The [field catalog](spec/topics.json) records ordered key components, mandatory fields and field types for all six topics. In a Python 3.12 development environment with `python3 -m pip install -r requirements.txt`, run `python3 -m unittest discover -s tests -v` to check the synthetic examples offline. With the supplied consumer contract at `docs/PRODUCER_CONTRACT.md`, run `python3 scripts/generate-spec.py --check` to check for drift. After an approved contract change, regenerate with `python3 scripts/generate-spec.py` and review the diff.

## Phase 1 producer

Construct `TopicEncoder` from a topic's generated spec, the expected submission bank, the allowed bank registry and an explicit reference date for past-only fields. Pass a bank's approved source-to-contract mapping as `aliases` and enable `month_first` only for a bank with that source convention. Feature encoding requires transaction timestamps indexed by the case-preserving pair `(bank_id, transaction_id)`.

`encode` returns a UTF-8 key, a flat JSON value and field-level diagnostics, or raises `Quarantine` with a reason. Optional invalid numbers, dates and coordinates are omitted and reported. Numeric strings convert only when representable without changing their decimal value. Supply decimal source amounts as strings or Decimal before conversion to a binary float. Use `encode_batch` with a bounded Polars frame to receive one success or rejection per row in source order. Load mixed-type source columns losslessly before constructing a frame.

On a dedicated development host, start the disposable topics with `bash scripts/check-dev.sh --isolated-dev`, then run `python3 -m benchmarks.phase1 --isolated-dev`. The default trial generates and sends one million synthetic messages across 35 banks and six topics. It reports acknowledged throughput, worker CPU seconds, peak RSS and average value size. The GitHub Foundation job runs this trial on its hosted runner. If throughput is below the guide's 15,000/s planning target, profile generation, Polars projection, row conversion and broker delivery separately, then move the dominant conversion into column expressions and repeat on the same runner class.

## GitHub workflow

Work on a feature branch, run the development check, and open a pull request to main. The Foundation workflow runs the same smoke check on a GitHub runner. Attach the relevant phase gate evidence and obtain human review before merge. The worker, planner and consumer reconciliation are planned components.
