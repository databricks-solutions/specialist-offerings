"""Dashboard dataset SQL (bare table names; catalog/schema come from the dashboard settings).
Sessions = producer runs of the synthetic benchmark (view etf_sessions, created by jobs/pipeline_control.py)."""
SESS = "JOIN etf_sessions s ON {t} BETWEEN s.started_at AND s.ended_at + INTERVAL 2 MINUTES"
DS = {
"ds_alerts": f"""
SELECT s.run_id, h.event_id, h.alert_id, h.event_type, h.alert_type, h.etf_id, coalesce(h.venue, '(all venues)') AS venue,
  CASE h.priority WHEN 1 THEN '1-Critical' WHEN 2 THEN '2-High' WHEN 3 THEN '3-Medium' ELSE '4-Low' END AS priority_label,
  h.event_time, date_trunc('MINUTE', h.event_time) AS minute, s.run_id AS session,
  CAST(floor((unix_seconds(h.trigger_kafka_ts) - unix_seconds(s.started_at)) / 60) AS INT) AS minute_of_session, h.scoring_mode,
  round(h.scores.premium_bps, 1) AS premium_bps, round(h.scores.expected_premium_bps, 1) AS expected_premium_bps,
  round(h.scores.residual_z, 1) AS residual_z, round(h.scores.anomaly_score, 3) AS anomaly_score,
  array_join(h.reason_codes, '; ') AS reasons, array_join(h.shap_reason_codes, '; ') AS shap_reasons,
  CASE WHEN h.event_type = 'raised' AND h.replay_type IS NULL THEN 1 ELSE 0 END AS is_raised,
  CASE WHEN h.event_type = 'raised' AND h.replay_type IS NULL THEN (unix_millis(h.publish_kafka_ts) - unix_millis(h.trigger_kafka_ts)) / 1000.0 END AS raised_latency_s,
  CASE WHEN h.event_type = 'raised' AND h.replay_type IS NULL THEN CASE WHEN unix_millis(h.publish_kafka_ts) - unix_millis(h.trigger_kafka_ts) < 10000 THEN 1.0 ELSE 0.0 END END AS raised_under_10s,
  h.model_version, h.facts_version.INAV.value AS inav_used, h.facts_version.INAV.effective_time AS inav_effective_time,
  coalesce(h.replay_type, 'hot path') AS source, h.replay_reason
FROM gold_alert_history h {SESS.format(t='h.trigger_kafka_ts')}
ORDER BY h.event_time DESC""",
"ds_latency": f"""
SELECT s.run_id, s.run_id AS session, date_trunc('MINUTE', i.kafka_ts) AS minute,
  CAST(floor((unix_seconds(i.kafka_ts) - unix_seconds(s.started_at)) / 60) AS INT) AS minute_of_session, i.scoring_mode, count(*) AS events,
  round(percentile_approx((unix_millis(i.inserted_at) - unix_millis(i.kafka_ts)) / 1000.0, 0.5), 2) AS p50_s,
  round(percentile_approx((unix_millis(i.inserted_at) - unix_millis(i.kafka_ts)) / 1000.0, 0.99), 2) AS p99_s
FROM etf_inference_log i {SESS.format(t='i.kafka_ts')}
GROUP BY ALL ORDER BY minute_of_session""",
"ds_restated": """
SELECT f.etf_id, f.effective_time, round(f.value, 4) AS inav_value, f.fact_event_id, f.restates,
  f.kafka_ts AS arrived_at, f.__START_AT AS valid_from, f.__END_AT AS valid_until,
  f.__SYSTEM_START_AT AS believed_from, f.__SYSTEM_END_AT AS believed_until,
  CASE WHEN f.__SYSTEM_END_AT IS NULL THEN 'current belief' ELSE 'superseded' END AS status
FROM silver_etf_facts f
WHERE f.fact_type = 'INAV' AND EXISTS (SELECT 1 FROM silver_etf_facts r WHERE r.restates IS NOT NULL
  AND r.etf_id = f.etf_id AND r.effective_time = f.effective_time)
ORDER BY f.etf_id, f.effective_time, f.__SYSTEM_START_AT""",
"ds_replays": f"""
SELECT s.run_id, h.alert_id, h.event_id, h.event_type, h.replay_type, h.replay_reason, h.alert_type, h.etf_id,
  coalesce(h.venue, '(all venues)') AS venue, h.priority, h.replay_window_start, h.replay_window_end,
  h.facts_version_old.INAV.value AS inav_before, h.facts_version.INAV.value AS inav_after, h.original_event_id,
  h.replay_trigger_arrival, h.publish_kafka_ts,
  round((unix_millis(h.publish_kafka_ts) - unix_millis(h.replay_trigger_arrival)) / 1000.0, 1) AS replay_latency_s,
  CASE WHEN h.event_type = 'retracted' THEN 1 ELSE 0 END AS is_retracted,
  CASE WHEN h.event_type = 'raised' AND h.replay_type = 'recovery' THEN 1 ELSE 0 END AS is_recovered,
  CASE WHEN h.event_type = 'raised' AND h.replay_type = 'data_correction' THEN 1 ELSE 0 END AS is_raised_on_correction,
  CASE WHEN h.event_type = 'updated' THEN 1 ELSE 0 END AS is_updated
FROM gold_alert_history h {SESS.format(t='h.trigger_kafka_ts')}
WHERE h.replay_type IS NOT NULL
ORDER BY h.publish_kafka_ts DESC""",
"ds_replay_runs": """
SELECT replay_type, reason, etf_id, fact_type, window_start, window_end, trigger_arrival, n_gap_events, run_at,
  n_raised, n_updated, n_retracted, n_unchanged, n_asknown_mismatch, model_version, rules_version, replay_id
FROM etf_replay_runs ORDER BY run_at DESC, window_start""",
}
