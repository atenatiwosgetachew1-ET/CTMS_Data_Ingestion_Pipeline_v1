# CTMS AI Model Selection & Development Guide

**Date:** 11 December 2026  
**Scope:** CTMS Producer and Kafka Layer — Design Guide, Revision 2  
**Purpose:** Choose the appropriate AI coding model and reasoning effort throughout implementation.

## 1. Default model strategy

Use Codex with a Git repository and a local Docker Compose development environment. Select models manually at task boundaries.

| Model | Effort | Use |
|---|---|---|
| GPT-6.2 Astra | High | Architecture, distributed correctness, difficult implementation and debugging |
| GPT-6.2 Astra | Extra High | Critical design reviews, race conditions, recovery and security when High is insufficient |
| GPT-6.2 Sol | Medium | Default for well-specified features, tests, configuration and documentation |
| GPT-6.2 Sol | High | Multi-file implementation and complex integration tests |
| GPT-6 Luna | Low | Small, mechanical edits and repetitive tasks, if available |

Start with Astra High for project planning, then use Sol Medium for routine implementation. Escalate when correctness is uncertain or tests repeatedly fail. Extra High is not necessary for every task. Model names and available settings depend on the Codex account and workspace; use the closest available equivalent if necessary.

## 2. Phase-by-phase model roadmap

The weeks and phase names follow Revision 2, section 17. Model assignments are recommendations, not requirements from the design guide.

| Phase / weeks | Work | Model / effort | Exit gate |
|---|---|---|---|
| 0 / 1–2 | Contract alignment, repository, local environment | Astra High for design; Sol Medium for setup | Open questions recorded; local dependencies running |
| 1 / 2–4 | Validator, field mapping, serializer and keys | Astra High; Sol High for test implementation | Contract-derived tests across six topics pass |
| 2 / 4–6 | One bank end to end: gateway hand-off, workers, Kafka | Astra High | Synthetic submission reaches consumer and is verified |
| 3 / 6–9 | PostgreSQL leases, feed registry, reconciliation, quarantine | Astra High; Extra High for concurrency review | Crash/retry and completeness tests pass |
| 4 / 9–11 | Scale, resilience, ordering, backpressure | Astra High; Extra High for difficult failures | Measured throughput and recovery meet agreed targets |
| 5 / 11–13 | Pilot with 2–3 real banks | Sol High; Astra High for anomalies | Pilot reconciliation and operational approval |
| 6 / 13–18 | Bank onboarding waves | Sol Medium/High | Each wave passes mapping and reconciliation checks |
| 7 / 14–19 | Coordinated historical backfill | Astra High; Extra High for replay review | Consumer-approved ordering, pacing and verification |
| 8 / 18–20 | Hardening, security, runbooks, handover | Astra High for review; Sol Medium for docs | Acceptance criteria and operational sign-off |

## 3. Component-level routing

| Component | Implementation | Review |
|---|---|---|
| Repository, linting, CI, Docker Compose | Sol Medium | Sol Medium |
| Contract-derived field specifications | Sol High | Astra High |
| Polars validation and JSON serialization | Astra High | Astra High |
| Kafka producer configuration and callbacks | Astra High | Astra High |
| PostgreSQL schema, leases and worker state | Astra High | Astra Extra High if race conditions remain |
| Submission ordering, retry and idempotency | Astra High | Astra Extra High |
| Feed registry and reconciliation | Astra High | Astra High |
| Quarantine and replay | Astra High | Astra High |
| Metrics, dashboards and alerts | Sol Medium | Sol High |
| Load generator and benchmark scripts | Sol High | Astra High |
| Security and failure recovery | Astra High | Astra Extra High if warranted |
| Runbooks and onboarding documentation | Sol Medium | Sol Medium |

## 4. Non-negotiable engineering constraints

Derived from Revision 2, sections 3–14. Verify against the actual CTMS Kafka Producer Contract before implementation.

- Preserve the six existing Kafka topics; do not create or reconfigure production topics.
- Produce one flat JSON object per message, exact contract field names and topic-specific keys; numeric values must not be quoted.
- Validate mandatory identity and date fields before sending; quarantine invalid rows with reason codes.
- Use the contract's null/omission semantics; never emit null-value tombstones.
- Enforce submission version ordering per bank and topic, including retries and repeated keys. Review lease expiry and stale-worker races explicitly.
- Keep durable chunk state and audit information in PostgreSQL; use stateless workers.
- Track completeness for 35 banks × 6 categories; reconcile with consumer reports rather than treating Kafka acknowledgement as end-to-end success.
- Coordinate historical backfill with the consumer team; protect retention and consumer drain capacity.
- Use Python 3.12, confluent-kafka, Polars, PyArrow and orjson as specified in the design, with PostgreSQL and appropriate staging storage.
- Treat the estimated 770 million messages/day and resource sizing as planning assumptions, not demonstrated capacity.

## 5. Repeatable AI development workflow

1. Give Astra High the relevant design section, actual contract, repository context and a bounded task. Request a plan, invariants, open questions and acceptance tests.
2. Review the plan yourself. Resolve ambiguities with the responsible team; do not let AI invent contract fields or infrastructure details.
3. Implement one approved task with the model from the routing table. Use a feature branch and small commits.
4. Run lint, type checks, unit tests and relevant integration tests locally. Use synthetic data and a disposable Kafka broker.
5. Request a fresh review of the diff using Astra for critical components. Ask for concrete defects and reproducing tests, not general approval.
6. Fix findings, rerun tests and record evidence. Merge only after human review.
7. Update the task tracker, design decisions and handoff notes before switching models or starting a new session.

## 6. Copy-ready prompts

### Planning — Astra High

```text
Read the CTMS Producer Design Guide Rev2, the actual Kafka Producer Contract,
and the existing repository. Plan Phase [N], task [name]. Identify contract
requirements, invariants, dependencies, failure modes, open questions and
acceptance tests. Separate confirmed facts from assumptions. Do not edit code
yet. Do not propose changes to existing production Kafka topics.
```

### Implementation — selected model from section 3

```text
Implement only the approved task [name] on the current feature branch.
Follow the contract and approved design. Inspect existing code first.
Add tests for normal, boundary and failure cases. Run relevant checks.
Do not introduce unrelated refactors, new dependencies or production changes
without approval. Report changed files, test commands and actual results,
remaining risks and any assumptions. Never claim unexecuted tests passed.
```

### Critical review — Astra High / Extra High

```text
Review the current diff against the CTMS contract and design. Focus on silent
data loss, ordering, stale leases, duplicate delivery, retries, malformed
records, acknowledgement accounting, security and reconciliation. For each
finding give severity, file/line, failure scenario and a reproducing test.
Distinguish confirmed defects from hypotheses. Do not modify code yet.
```

### Model handoff — Sol Medium

```text
Summarize the current task, relevant contract sections, design decisions,
changed files, test commands/results, unresolved issues and next action.
Write a concise handoff that another coding model can use without guessing.
```

## 7. Escalation and release rules

- Escalate Sol to Astra when changes cross subsystem boundaries, a contract ambiguity appears, or failures persist after a focused debugging attempt.
- Escalate High to Extra High only for difficult unresolved issues or high-impact reviews; compare the additional findings against the extra usage.
- Stop and seek human approval for contract changes, production access, schema migrations, real bank onboarding and backfill execution.
- Never paste real customer records, credentials or sensitive bank information into an unapproved AI environment. Use synthetic or authorized sanitized fixtures.
- No AI model can certify production readiness without measured load tests, consumer-side verification, security review and operational sign-off.

## 8. References and limitations

- Project source: `CTMS_Producer_Design_Guide_Rev2.pdf`, especially sections 3–14 and 17.
- OpenAI model selection: https://developers.openai.com/api/docs/guides/model-selection
- OpenAI reasoning effort: https://developers.openai.com/api/docs/guides/reasoning
- Codex availability: https://help.openai.com/en/articles/20001275-chatgpt-work-and-codex

This is a model-routing guide, not a replacement for the producer contract or an implementation. The actual contract, repository and production environment have not been independently validated for this guide. The model choices and effort levels are proposed defaults; adjust them based on availability, test results and usage limits.
