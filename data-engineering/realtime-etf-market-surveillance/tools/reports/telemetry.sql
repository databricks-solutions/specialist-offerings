-- Telemetry: Lakebase -> Delta (Lakebase CDF). Completeness and sync lag (insert in Lakebase -> CDC row in Delta).
SELECT s.run_id, count(*) AS delta_rows, count(DISTINCT i.event_id) AS distinct_events,
       round(percentile_approx((unix_millis(i.synced_at) - unix_millis(i.inserted_at)) / 1000.0, 0.5), 2) AS sync_lag_p50_s,
       round(percentile_approx((unix_millis(i.synced_at) - unix_millis(i.inserted_at)) / 1000.0, 0.99), 2) AS sync_lag_p99_s,
       round(max((unix_millis(i.synced_at) - unix_millis(i.inserted_at)) / 1000.0), 2) AS sync_lag_max_s
FROM etf_surveillance.etf.etf_inference_log i
JOIN etf_surveillance.etf.etf_sessions s ON i.kafka_ts BETWEEN s.started_at AND s.ended_at + INTERVAL 2 MINUTES
GROUP BY ALL ORDER BY 1;

-- Batch log: telemetry failures and SHAP (explain=true) calls.
SELECT s.run_id, count(*) AS batches, sum(CASE WHEN log_error IS NOT NULL THEN 1 ELSE 0 END) AS telemetry_failures,
       sum(n_raised) AS raised, sum(n_explained) AS explained, sum(CASE WHEN n_explained > 0 THEN 1 ELSE 0 END) AS batches_with_shap,
       sum(CASE WHEN explain_error IS NOT NULL THEN 1 ELSE 0 END) AS shap_failures, sum(n_skipped) AS prices_skipped_gap,
       sum(CASE WHEN score_fallback THEN 1 ELSE 0 END) AS rules_only_batches
FROM etf_surveillance.etf.etf_batch_log b
JOIN etf_surveillance.etf.etf_sessions s ON b.sink_start BETWEEN s.started_at AND s.ended_at + INTERVAL 2 MINUTES
GROUP BY ALL ORDER BY 1;
