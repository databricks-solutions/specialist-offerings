-- Source event -> alert published on etf-alerts (both Kafka broker timestamps, same Event Hubs namespace), per session.
-- phase: warmup = first 60 s of the session; burst = producer burst windows (from +120 s, 60 s every 600 s); else steady.
WITH a AS (
  SELECT s.run_id, h.scoring_mode,
         CASE WHEN h.trigger_kafka_ts < s.started_at + INTERVAL 60 SECONDS THEN 'warmup'
              WHEN unix_seconds(h.trigger_kafka_ts) - unix_seconds(s.started_at) >= 120
                   AND (unix_seconds(h.trigger_kafka_ts) - unix_seconds(s.started_at) - 120) % 600 < 60 THEN 'burst'
              ELSE 'steady' END AS phase,
         (unix_millis(h.publish_kafka_ts) - unix_millis(h.trigger_kafka_ts)) / 1000.0 AS latency_s
  FROM etf_surveillance.etf.gold_alert_history h
  JOIN etf_surveillance.etf.etf_sessions s
    ON h.trigger_kafka_ts BETWEEN s.started_at AND s.ended_at + INTERVAL 2 MINUTES
  WHERE h.event_type = 'raised' AND h.replay_type IS NULL
)
SELECT run_id, scoring_mode, phase, count(*) AS raised_alerts,
       round(percentile_approx(latency_s, 0.50), 2) AS p50_s, round(percentile_approx(latency_s, 0.95), 2) AS p95_s,
       round(percentile_approx(latency_s, 0.99), 2) AS p99_s, round(max(latency_s), 2) AS max_s,
       round(avg(CASE WHEN latency_s < 10 THEN 1.0 ELSE 0.0 END) * 100, 2) AS pct_under_10s
FROM a GROUP BY ALL ORDER BY run_id, scoring_mode, phase;

-- Every scored price event (not just alerts): price arrival -> its batch's inference log on Kafka. An upper bound on
-- decision time (the log is published after the alerts and SHAP).
WITH e AS (
  SELECT s.run_id, i.scoring_mode,
         CASE WHEN i.kafka_ts < s.started_at + INTERVAL 60 SECONDS THEN 'warmup'
              WHEN unix_seconds(i.kafka_ts) - unix_seconds(s.started_at) >= 120
                   AND (unix_seconds(i.kafka_ts) - unix_seconds(s.started_at) - 120) % 600 < 60 THEN 'burst'
              ELSE 'steady' END AS phase,
         (unix_millis(i.inserted_at) - unix_millis(i.kafka_ts)) / 1000.0 AS latency_s
  FROM etf_surveillance.etf.etf_inference_log i
  JOIN etf_surveillance.etf.etf_sessions s ON i.kafka_ts BETWEEN s.started_at AND s.ended_at + INTERVAL 2 MINUTES
)
SELECT run_id, scoring_mode, phase, count(*) AS events,
       round(percentile_approx(latency_s, 0.50), 2) AS p50_s, round(percentile_approx(latency_s, 0.99), 2) AS p99_s,
       round(max(latency_s), 2) AS max_s, round(avg(CASE WHEN latency_s < 10 THEN 1.0 ELSE 0.0 END) * 100, 3) AS pct_under_10s
FROM e GROUP BY ALL ORDER BY run_id, scoring_mode, phase;

-- Per-step time inside the sink (ms), per session and scoring mode.
SELECT s.run_id, b.scoring_mode, count(*) AS batches, round(avg(n_prices)) AS avg_prices, max(n_prices) AS max_prices,
       round(percentile_approx(ms_facts, 0.5), 1) AS facts_p50, round(percentile_approx(ms_features, 0.5), 1) AS features_p50,
       round(percentile_approx(ms_score, 0.5), 1) AS score_p50, round(percentile_approx(ms_score, 0.99), 1) AS score_p99,
       round(percentile_approx(ms_decide, 0.5), 1) AS decide_p50,
       round(percentile_approx(CASE WHEN n_events > 0 THEN ms_publish END, 0.5), 1) AS publish_p50_when_alerts,
       round(percentile_approx(CASE WHEN n_raised > 0 THEN ms_shap END, 0.5), 1) AS shap_p50_when_raised,
       round(percentile_approx(ms_log, 0.5), 1) AS log_p50,
       round(percentile_approx(ms_retry + ms_facts + ms_features + ms_score + ms_decide + ms_publish + ms_shap + coalesce(ms_log, 0), 0.99), 1) AS sink_total_p99,
       sum(CASE WHEN score_fallback THEN 1 ELSE 0 END) AS fallback_batches
FROM etf_surveillance.etf.etf_batch_log b
JOIN etf_surveillance.etf.etf_sessions s ON b.sink_start BETWEEN s.started_at AND s.ended_at + INTERVAL 2 MINUTES
WHERE n_prices > 0 GROUP BY ALL ORDER BY 1, 2;

-- Breakdown of raised-alert latency (price arrival -> alert on Kafka), joined to the alert's batch:
-- wait = until the newest record of the batch; spark = newest record -> sink function entered (Spark job, Kafka fetch,
-- validation, scheduling); to_pandas; then the sink steps.
WITH s AS (SELECT * FROM etf_surveillance.etf.etf_sessions),
b AS (SELECT t.* FROM etf_surveillance.etf.etf_batch_log t
      QUALIFY row_number() OVER (PARTITION BY t.batch_id, date_trunc('DAY', t.sink_start) ORDER BY t.sink_start DESC) = 1),
a AS (
  SELECT s.run_id, h.alert_id,
         unix_millis(h.publish_kafka_ts) - unix_millis(h.trigger_kafka_ts) AS total_ms,
         unix_millis(b.max_kafka_ts) - unix_millis(h.trigger_kafka_ts) AS wait_ms,
         unix_millis(b.sink_entry) - unix_millis(b.max_kafka_ts) AS spark_ms,
         b.ms_to_pandas, b.ms_retry, b.ms_facts, b.ms_features, b.ms_score, b.ms_decide, b.ms_publish
  FROM etf_surveillance.etf.gold_alert_history h
  JOIN s ON h.trigger_kafka_ts BETWEEN s.started_at AND s.ended_at + INTERVAL 2 MINUTES
  JOIN b ON b.batch_id = h.batch_id AND b.sink_start BETWEEN s.started_at AND s.ended_at + INTERVAL 5 MINUTES
  WHERE h.event_type = 'raised' AND h.replay_type IS NULL)
SELECT run_id, count(*) AS raised_alerts,
       percentile_approx(total_ms, 0.5) AS total_p50, percentile_approx(total_ms, 0.99) AS total_p99,
       percentile_approx(wait_ms, 0.5) AS wait_p50, percentile_approx(spark_ms, 0.5) AS spark_p50,
       percentile_approx(spark_ms, 0.99) AS spark_p99,
       round(percentile_approx(ms_to_pandas, 0.5)) AS to_pandas_p50, round(percentile_approx(ms_to_pandas, 0.99)) AS to_pandas_p99,
       round(percentile_approx(ms_retry, 0.5)) AS retry_p50, round(percentile_approx(ms_facts, 0.5)) AS facts_p50,
       round(percentile_approx(ms_features, 0.5)) AS features_p50, round(percentile_approx(ms_score, 0.5)) AS score_p50,
       round(percentile_approx(ms_score, 0.99)) AS score_p99, round(percentile_approx(ms_decide, 0.5)) AS decide_p50,
       round(percentile_approx(ms_publish, 0.5)) AS publish_p50
FROM a GROUP BY ALL ORDER BY 1;
