-- Synthetic test harness tables in Lakebase (not part of the framework). Apply after setup/lakebase_ddl.sql. Idempotent.

-- Fault injection for the test harness (hot-path gap): prices whose Kafka timestamp falls in [start_ts, end_ts) are consumed
-- but not evaluated, so etf_reconcile must find and recover them.
CREATE TABLE IF NOT EXISTS etf_ops.etf_fault_injection (
  kind      text        NOT NULL CHECK (kind IN ('skip_evaluation')),
  start_ts  timestamptz NOT NULL,
  end_ts    timestamptz NOT NULL,
  note      text,
  PRIMARY KEY (kind, start_ts)
);

-- One row per demo session (written by reset_state): reconcile recomputes from the session start, because the hot
-- path's rolling state is reset at that point.
CREATE TABLE IF NOT EXISTS etf_ops.etf_session_marker (
  started_at  timestamptz PRIMARY KEY DEFAULT clock_timestamp(),
  note        text
);

