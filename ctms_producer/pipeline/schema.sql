CREATE TABLE IF NOT EXISTS submissions (
    id text PRIMARY KEY,
    bank text NOT NULL,
    topic text NOT NULL,
    business_date date NOT NULL,
    descriptor jsonb NOT NULL,
    state text NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending','producing','committed','parked')),
    acknowledged bigint NOT NULL DEFAULT 0,
    rejected bigint NOT NULL DEFAULT 0,
    field_issues jsonb NOT NULL DEFAULT '{}',
    failure text
);
CREATE TABLE IF NOT EXISTS gateway_events (
    id text PRIMARY KEY,
    submission_id text NOT NULL REFERENCES submissions(id)
);
CREATE TABLE IF NOT EXISTS chunks (
    submission_id text NOT NULL REFERENCES submissions(id),
    ordinal integer NOT NULL,
    uri text NOT NULL,
    sha256 text NOT NULL,
    expected_rows integer NOT NULL,
    PRIMARY KEY (submission_id, ordinal)
);
CREATE TABLE IF NOT EXISTS quarantine (
    submission_id text NOT NULL,
    ordinal integer NOT NULL,
    line_number integer NOT NULL,
    reason text NOT NULL,
    field_name text,
    PRIMARY KEY (submission_id, ordinal, line_number),
    FOREIGN KEY (submission_id, ordinal) REFERENCES chunks(submission_id, ordinal)
);
CREATE TABLE IF NOT EXISTS transaction_dates (
    bank text NOT NULL,
    transaction_id text NOT NULL,
    stamp text NOT NULL,
    PRIMARY KEY (bank, transaction_id)
);

-- Existing Phase 2 rows have submission_version=1 in their immutable descriptor.
ALTER TABLE submissions ADD COLUMN IF NOT EXISTS version bigint
    GENERATED ALWAYS AS ((descriptor->>'submission_version')::bigint) STORED;
CREATE UNIQUE INDEX IF NOT EXISTS submissions_lane_version
    ON submissions(bank, topic, version);

-- A declared submission may arrive later. Only its same-bank Transaction checkpoint satisfies the dependency.
CREATE OR REPLACE VIEW waiting_for_transaction AS
SELECT f.id FROM submissions f
WHERE f.topic='ctms.fact.features' AND f.state='pending'
  AND EXISTS (
      SELECT 1 FROM jsonb_to_recordset(f.descriptor->'transaction_dependencies')
          AS dep(submission_id text, version bigint)
      WHERE NOT EXISTS (
          SELECT 1 FROM submissions tx WHERE tx.id=dep.submission_id AND tx.version=dep.version
            AND tx.bank=f.bank AND tx.topic='ctms.fact.transactions' AND tx.state='committed'
      )
  );
ALTER TABLE submissions DROP CONSTRAINT IF EXISTS submissions_bank_topic_key;
ALTER TABLE submissions ADD COLUMN IF NOT EXISTS attempt uuid;
ALTER TABLE submissions ADD COLUMN IF NOT EXISTS reserved_until timestamptz;

-- Preserve unknown receipt times on rows registered before the feed registry.
ALTER TABLE submissions ADD COLUMN IF NOT EXISTS registered_at timestamptz;
ALTER TABLE submissions ALTER COLUMN registered_at SET DEFAULT clock_timestamp();

CREATE TABLE IF NOT EXISTS feed_expectations (
    business_date date NOT NULL,
    bank text NOT NULL,
    topic text NOT NULL,
    deadline timestamptz NOT NULL,
    PRIMARY KEY (business_date, bank, topic)
);

ALTER TABLE submissions ADD COLUMN IF NOT EXISTS delivery_started_at timestamptz;
ALTER TABLE submissions ADD COLUMN IF NOT EXISTS delivery_finished_at timestamptz;
ALTER TABLE submissions ADD COLUMN IF NOT EXISTS invalid_date_rows bigint;

CREATE TABLE IF NOT EXISTS delivered_keys (
    submission_id text NOT NULL REFERENCES submissions(id),
    key_digest bytea NOT NULL,
    PRIMARY KEY (submission_id, key_digest)
);

CREATE TABLE IF NOT EXISTS consumer_runs (
    run_id text PRIMARY KEY,
    window_start timestamptz NOT NULL,
    window_end timestamptz NOT NULL CHECK (window_end > window_start),
    report jsonb NOT NULL,
    imported_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS consumer_feed_results (
    run_id text NOT NULL REFERENCES consumer_runs,
    bank text NOT NULL,
    topic text NOT NULL,
    business_date date NOT NULL,
    result jsonb NOT NULL,
    PRIMARY KEY (bank, topic, business_date, run_id)
);

CREATE TABLE IF NOT EXISTS delivery_lanes (
    bank text NOT NULL,
    topic text NOT NULL,
    paused boolean NOT NULL DEFAULT false,
    PRIMARY KEY (bank, topic)
);
INSERT INTO delivery_lanes (bank, topic)
SELECT DISTINCT bank, topic FROM submissions ON CONFLICT DO NOTHING;

-- '*' denotes all banks or all topics. Preserve existing lane pauses on upgrade.
INSERT INTO delivery_lanes (bank, topic)
SELECT bank, '*' FROM delivery_lanes
UNION SELECT '*', topic FROM delivery_lanes
UNION SELECT '*', '*'
ORDER BY 1, 2
ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS lane_control_events (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    bank text NOT NULL,
    topic text NOT NULL,
    paused boolean NOT NULL,
    changed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    database_actor text NOT NULL DEFAULT current_user,
    reason text,
    FOREIGN KEY (bank, topic) REFERENCES delivery_lanes
);

-- NULL also identifies older producing submissions without chunk-level evidence.
ALTER TABLE submissions ADD COLUMN IF NOT EXISTS active_chunk integer;
CREATE TABLE IF NOT EXISTS chunk_receipts (
    submission_id text NOT NULL,
    ordinal integer NOT NULL,
    attempt uuid NOT NULL,
    acknowledged bigint NOT NULL,
    rejected bigint NOT NULL,
    finished_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (submission_id, ordinal),
    FOREIGN KEY (submission_id, ordinal) REFERENCES chunks
);
-- Feature workers may see transaction references only after the whole submission commits.
CREATE TABLE IF NOT EXISTS staged_transaction_dates (
    submission_id text NOT NULL REFERENCES submissions,
    transaction_id text NOT NULL,
    stamp text NOT NULL,
    PRIMARY KEY (submission_id, transaction_id)
);
CREATE TABLE IF NOT EXISTS chunk_recoveries (
    attempt uuid PRIMARY KEY,
    submission_id text NOT NULL,
    ordinal integer NOT NULL,
    evidence text NOT NULL,
    database_actor text NOT NULL DEFAULT current_user,
    recovered_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (submission_id, ordinal) REFERENCES chunks
);

CREATE TABLE IF NOT EXISTS delivery_rate_limits (
    scope text PRIMARY KEY,
    messages_per_second integer NOT NULL CHECK (messages_per_second > 0),
    tokens numeric NOT NULL CHECK (tokens BETWEEN 0 AND messages_per_second),
    refilled_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
