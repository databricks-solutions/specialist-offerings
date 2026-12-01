-- Lakebase (Postgres) operational state for the ETF hot path. Idempotent.
-- Schemas: etf (hot-path state), etf_ops (config + batch log).
CREATE SCHEMA IF NOT EXISTS etf;
CREATE SCHEMA IF NOT EXISTS etf_ops;

-- Versioned facts, insert-only. A restatement is a new row with a later arrival_time.
-- Kafka partition/offset break ties on identical timestamps and make replays no-ops.
CREATE TABLE IF NOT EXISTS etf.etf_facts (
  etf_id              text        NOT NULL,
  fact_type           text        NOT NULL,          -- INAV | NAV | CA
  effective_time      timestamptz NOT NULL,
  arrival_time        timestamptz NOT NULL,          -- Kafka broker timestamp
  kafka_partition     int         NOT NULL,
  kafka_offset        bigint      NOT NULL,
  value               double precision,              -- iNAV / NAV per share
  ca_type             text,                          -- corporate action type (CA facts)
  source_publish_time timestamptz,
  fact_event_id       text        NOT NULL,
  is_restatement      boolean     NOT NULL DEFAULT false,
  batch_id            bigint,
  inserted_at         timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (etf_id, fact_type, effective_time, arrival_time, kafka_partition, kafka_offset)
);

-- Rolling hot-path feature state per ETF and venue. last_offset guards against applying a retried batch twice
-- (prices are keyed by ETF, so one ETF's events are in one partition and offsets are ordered).
CREATE TABLE IF NOT EXISTS etf.etf_feature_state (
  etf_id            text        NOT NULL,
  venue             text        NOT NULL,
  last_bid          double precision,
  last_ask          double precision,
  last_quote_time   timestamptz,
  ewma_spread_bps   double precision,
  ewma_premium_bps  double precision,
  ewma_var_resid    double precision,               -- EWMA of model residual^2 (dynamic threshold)
  n_resid           bigint      NOT NULL DEFAULT 0,
  idx_hist          jsonb,                          -- IDX row only: recent index ticks [[kafka_ms, event_ms, level], ...]
  n_obs             bigint      NOT NULL DEFAULT 0,
  last_partition    int,
  last_offset       bigint,
  updated_at        timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (etf_id, venue)
);
-- Start of each venue's current unbroken run of observed quotes (stale-quote rule). Idempotent.
ALTER TABLE etf.etf_feature_state ADD COLUMN IF NOT EXISTS observed_since timestamptz;

-- Dedup / suppression state per deterministic alert ID (ETF + alert type + 5-min bucket).
CREATE TABLE IF NOT EXISTS etf.etf_alert_state (
  alert_id          text        PRIMARY KEY,
  etf_id            text        NOT NULL,
  alert_type        text        NOT NULL,
  bucket_start      timestamptz NOT NULL,
  first_fired       timestamptz NOT NULL,
  last_fired        timestamptz NOT NULL,
  occurrence_count  int         NOT NULL DEFAULT 1,
  max_priority      int         NOT NULL,          -- 1=Critical .. 4=Low
  cooldown_until    timestamptz NOT NULL,
  last_event_seq    int         NOT NULL DEFAULT 0,
  last_batch_id     bigint      NOT NULL DEFAULT -1,     -- guard: a retried batch doesn't re-apply
  venue             text,
  explain_pending   boolean     NOT NULL DEFAULT false,  -- raised, SHAP updated event not yet written (survives retries)
  explain_attempts  int         NOT NULL DEFAULT 0,
  explain_input     jsonb,                               -- model input row of the representative event
  raised_payload    jsonb,                               -- the raised event, template for the SHAP updated event
  updated_at        timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS etf_alert_state_explain ON etf.etf_alert_state (updated_at) WHERE explain_pending;

-- Outbox: alert events written as pending in the same transaction as the suppression upsert,
-- published to etf-alerts, then marked published. Pending rows are retried first by the next batch.
CREATE TABLE IF NOT EXISTS etf.etf_alert_outbox (
  event_id          text        PRIMARY KEY,       -- alert_id:replay_id:event_seq
  alert_id          text        NOT NULL,
  event_seq         int         NOT NULL,
  event_type        text        NOT NULL,          -- raised | updated | retracted
  payload           jsonb       NOT NULL,
  trigger_kafka_ts  timestamptz,                   -- Kafka timestamp of the triggering price
  status            text        NOT NULL CHECK (status IN ('pending', 'published')),
  batch_id          bigint,
  created_at        timestamptz NOT NULL DEFAULT clock_timestamp(),
  published_at      timestamptz
);
CREATE INDEX IF NOT EXISTS etf_alert_outbox_pending ON etf.etf_alert_outbox (created_at) WHERE status = 'pending';

-- Slow-moving context features, computed from Silver prices and upserted by the publish_context job.
CREATE TABLE IF NOT EXISTS etf.etf_context_features (
  etf_id            text        PRIMARY KEY,
  vol_30m_bps       double precision,
  volume_ratio      double precision,
  ca_flag           boolean,
  holiday_flag      boolean,
  as_of             timestamptz,
  updated_at        timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- Versioned thresholds and rules.
CREATE TABLE IF NOT EXISTS etf_ops.etf_rules_config (
  version   int     NOT NULL,
  rule      text    NOT NULL,
  param     text    NOT NULL,
  value     double precision NOT NULL,
  active    boolean NOT NULL DEFAULT true,
  PRIMARY KEY (version, rule, param)
);
INSERT INTO etf_ops.etf_rules_config (version, rule, param, value) VALUES
  (1, 'PREMIUM_DISLOCATION', 'abs_premium_bps', 75),
  (1, 'SPREAD_BLOWOUT',      'ratio_to_ewma',   4),
  (1, 'SPREAD_BLOWOUT',      'min_spread_bps',  25),
  (1, 'STALE_QUOTE',         'max_age_s',       30),
  (1, 'FAT_FINGER',          'abs_dev_from_mid_bps', 200),
  (1, 'MODEL_ANOMALY',       'residual_z',      5),
  (1, 'MODEL_ANOMALY',       'anomaly_score',   0.65),
  (1, 'SUPPRESSION',         'bucket_minutes',  5),
  (1, 'SUPPRESSION',         'cooldown_s',      120)
ON CONFLICT DO NOTHING;

-- Telemetry (design: Lakebase, not Kafka). Written by etf_hot after the alert events are published; synced to Delta
-- by Lakebase CDF (CDF config etf_telemetry -> lb_<table>_history). Replica identity FULL is required by the sync.
CREATE SCHEMA IF NOT EXISTS etf_telemetry;

-- One row per scored price event: features, scores, facts version used. Insert keyed on event_id (ON CONFLICT DO
-- NOTHING), so a retried batch adds nothing.
CREATE TABLE IF NOT EXISTS etf_telemetry.etf_inference_log (
  event_id              text NOT NULL,
  etf_id                text,
  venue                 text,
  msg_type              text,
  event_time            timestamptz,
  kafka_ts              timestamptz,
  kafka_partition       int,
  kafka_offset          bigint,
  px                    double precision,
  premium_bps           double precision,
  nav_premium_bps       double precision,
  spread_bps            double precision,
  spread_ratio          double precision,
  dispersion_bps        double precision,
  inav_age_s            double precision,
  index_move_bps        double precision,
  ewma_premium_bps      double precision,
  trade_dev_bps         double precision,
  beta                  double precision,
  vol_30m_bps           double precision,
  volume_ratio          double precision,
  ca_flag               boolean,
  inav_value            double precision,
  inav_effective_time   timestamptz,
  inav_arrival_time     timestamptz,
  nav_value             double precision,
  nav_effective_time    timestamptz,
  nav_arrival_time      timestamptz,
  expected_premium_bps  double precision,
  residual_bps          double precision,
  residual_z            double precision,
  anomaly_score         double precision,
  score_fallback        boolean,
  candidates            text,
  batch_id              bigint,
  scoring_mode          text,
  model_version         text,
  rules_version         int,
  inserted_at           timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (event_id)
);
ALTER TABLE etf_telemetry.etf_inference_log REPLICA IDENTITY FULL;

-- One row per micro-batch attempt (latency and per-step timings in ms).
CREATE TABLE IF NOT EXISTS etf_telemetry.etf_batch_log (
  pipeline        text        NOT NULL,
  batch_id        bigint      NOT NULL,
  attempt_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
  scoring_mode    text,
  n_prices        int,
  n_facts         int,
  n_candidates    int,
  n_events        int,
  n_raised        int,
  n_explained     int,
  n_retried       int,
  n_skipped       int,                          -- prices not evaluated (fault injection)
  min_kafka_ts    timestamptz,
  max_kafka_ts    timestamptz,
  sink_entry      timestamptz,                  -- ForEachBatch function entered (before toPandas)
  sink_start      timestamptz,                  -- after toPandas
  ms_to_pandas    double precision,
  ms_retry        double precision,
  ms_facts        double precision,
  ms_features     double precision,
  ms_score        double precision,
  ms_decide       double precision,
  ms_publish      double precision,
  ms_shap         double precision,
  ms_log          double precision,
  score_fallback  boolean,
  score_error     text,
  explain_error   text,
  published_at    timestamptz,
  log_error       text,                         -- inference-log insert failure (telemetry only)
  PRIMARY KEY (pipeline, batch_id, attempt_at)
);
ALTER TABLE etf_telemetry.etf_batch_log REPLICA IDENTITY FULL;
