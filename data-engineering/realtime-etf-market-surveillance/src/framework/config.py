"""Shared constants for the ETF demo (one definition used by producer, pipelines, model and jobs)."""

VENUES = ["XNAS", "ARCX", "BATS"]
INDEX_ID = "IDX"                      # market index ticks travel on the prices topic (msg_type INDEX)
FACT_TYPES = ["INAV", "NAV", "CA"]
MSG_TYPES = ["QUOTE", "TRADE", "INDEX"]

TOPIC_PRICES, TOPIC_FACTS, TOPIC_ALERTS = "etf-prices", "etf-facts", "etf-alerts"   # telemetry is in Lakebase, not Kafka

# Iceberg reads via external metadata (no data copy): ST and MV table properties.
ICEBERG_PROPS = {
    "pipelines.externalMetadata.enabled": "true",
    "delta.columnMapping.mode": "name",
    "delta.enableRowTracking": "true",
    "delta.universalFormat.enabledFormats": "iceberg",
    "delta.enableIcebergCompatV3": "true",
}

# Model inputs. The expected-premium regression sees these; the anomaly model sees ANOMALY_FEATURES.
MODEL_FEATURES = ["index_move_bps", "beta", "beta_x_index_bps", "ewma_premium_bps", "inav_age_s",
                  "spread_bps_f", "vol_30m_bps"]
# residual is scaled by the ETF's 30-min volatility so volatile ETFs aren't anomalous by default
ANOMALY_FEATURES = ["residual_scaled", "spread_ratio_f", "dispersion_bps_f", "abs_trade_dev_bps"]
# model input frame (served model signature)
INPUT_COLUMNS = MODEL_FEATURES + ["premium_bps_f", "spread_ratio_f", "dispersion_bps_f", "abs_trade_dev_bps"]

EWMA_SPREAD_ALPHA = 0.05
EWMA_PREMIUM_ALPHA = 0.01
EWMA_RESID_ALPHA = 0.02
RESID_VAR_INIT = 25.0      # bps^2
RESID_VAR_FLOOR = 4.0
WARMUP_OBS = 50            # no model alerts before this many residuals per (ETF, venue)
IDX_HIST_SECS = 180        # index history kept in state (covers iNAV age incl. late facts)
INAV_MAX_AGE_S = 120       # an older iNAV is stale: no premium (and no premium/model alerts) until a fresh one

PRIORITY = {1: "Critical", 2: "High", 3: "Medium", 4: "Low"}

# Inference-log record (one per scored event), inserted into Lakebase etf_telemetry.etf_inference_log after publish
# (keyed on event_id, ON CONFLICT DO NOTHING) and synced to Delta by Lakebase CDF (lb_etf_inference_log_history).
INFERENCE_FIELDS = [
    ("event_id", "string"), ("etf_id", "string"), ("venue", "string"), ("msg_type", "string"),
    ("event_time", "timestamp"), ("kafka_ts", "timestamp"), ("kafka_partition", "int"), ("kafka_offset", "bigint"),
    ("px", "double"), ("premium_bps", "double"), ("nav_premium_bps", "double"), ("spread_bps", "double"),
    ("spread_ratio", "double"), ("dispersion_bps", "double"), ("inav_age_s", "double"), ("index_move_bps", "double"),
    ("ewma_premium_bps", "double"), ("trade_dev_bps", "double"), ("beta", "double"),
    ("vol_30m_bps", "double"), ("volume_ratio", "double"), ("ca_flag", "boolean"),
    ("inav_value", "double"), ("inav_effective_time", "timestamp"), ("inav_arrival_time", "timestamp"),
    ("nav_value", "double"), ("nav_effective_time", "timestamp"), ("nav_arrival_time", "timestamp"),
    ("expected_premium_bps", "double"), ("residual_bps", "double"), ("residual_z", "double"),
    ("anomaly_score", "double"), ("score_fallback", "boolean"),
    ("candidates", "string"),                     # comma-separated alert types fired by this event
    ("batch_id", "bigint"), ("scoring_mode", "string"), ("model_version", "string"), ("rules_version", "int"),
]

# etf_reconcile
INGESTION_LATE_TOLERANCE_S = 5.0    # fact arrival - source publish time beyond this = our ingestion was late
REPLAY_HORIZON_H = 24               # windows older than this need a manual retrospective review
RECONCILE_LOOKBACK_MIN = 15         # prices replayed before a window to warm rolling feature state
RECONCILE_COMPLETE_LAG_S = 180      # only windows whose data is complete in Silver (1-min trigger + margin)
REPLAY_TYPES = ("recovery", "data_correction")
