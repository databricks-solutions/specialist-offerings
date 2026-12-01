-- etf_reconcile: windows found and outcomes per run type and reason (manifest), per session.
SELECT s.run_id, r.replay_type, r.reason, count(*) AS windows, sum(n_gap_events) AS gap_events,
       sum(n_raised) AS raised, sum(n_updated) AS updated, sum(n_retracted) AS retracted, sum(n_unchanged) AS unchanged,
       sum(n_asknown_mismatch) AS asknown_mismatch
FROM etf_surveillance.etf.etf_replay_runs r
JOIN etf_surveillance.etf.etf_sessions s ON r.trigger_arrival BETWEEN s.started_at AND s.ended_at + INTERVAL 2 MINUTES
GROUP BY ALL ORDER BY 1, 2, 3;

-- Replay events on etf-alerts (as read back into Gold) and replay latency: triggering fact arrival (or the last
-- unevaluated price, for recovery) -> replay event on Kafka.
SELECT s.run_id, h.replay_type, h.replay_reason, h.event_type, count(*) AS events,
       count(DISTINCT h.alert_id) AS alerts,
       round(percentile_approx((unix_millis(h.publish_kafka_ts) - unix_millis(h.replay_trigger_arrival)) / 1000.0, 0.5), 1) AS latency_p50_s,
       round(percentile_approx((unix_millis(h.publish_kafka_ts) - unix_millis(h.replay_trigger_arrival)) / 1000.0, 0.95), 1) AS latency_p95_s,
       round(max((unix_millis(h.publish_kafka_ts) - unix_millis(h.replay_trigger_arrival)) / 1000.0), 1) AS latency_max_s
FROM etf_surveillance.etf.gold_alert_history h
JOIN etf_surveillance.etf.etf_sessions s ON h.trigger_kafka_ts BETWEEN s.started_at AND s.ended_at + INTERVAL 2 MINUTES
WHERE h.replay_type IS NOT NULL
GROUP BY ALL ORDER BY 1, 2, 3, 4;

-- Retractions vs ground truth: an alert raised on a bad iNAV (before its restatement) should be retracted, unless a
-- genuine planted anomaly on the same ETF falls in the same alert bucket (then the corrected run still alerts, and the
-- alert is rightly kept, possibly updated). Buckets are 5 minutes (rules: SUPPRESSION.bucket_minutes).
WITH ff AS (SELECT * FROM etf_surveillance.etf.etf_injected_fact_faults WHERE fault = 'BAD_INAV_RESTATED'),
raised AS (SELECT h.* FROM etf_surveillance.etf.gold_alert_history h WHERE h.event_type = 'raised' AND h.replay_type IS NULL
             AND h.alert_type IN ('PREMIUM_DISLOCATION', 'MODEL_ANOMALY')),
on_bad AS (SELECT DISTINCT r.alert_id, r.etf_id, r.bucket_start, ff.run_id FROM raised r JOIN ff
             ON r.etf_id = ff.etf_id AND abs(unix_millis(r.facts_version.INAV.effective_time) - unix_millis(ff.effective_time)) <= 1
            AND abs(r.facts_version.INAV.value - ff.bad_value) < 1e-4),
retr AS (SELECT DISTINCT alert_id FROM etf_surveillance.etf.gold_alert_history WHERE event_type = 'retracted'),
upd AS (SELECT DISTINCT alert_id FROM etf_surveillance.etf.gold_alert_history WHERE event_type = 'updated' AND replay_type = 'data_correction'),
x AS (SELECT on_bad.*, retr.alert_id IS NOT NULL AS retracted, upd.alert_id IS NOT NULL AS updated_by_correction,
             EXISTS (SELECT 1 FROM etf_surveillance.etf.etf_injected_anomalies an WHERE an.run_id = on_bad.run_id
                     AND an.etf_id = on_bad.etf_id AND an.start_time < on_bad.bucket_start + INTERVAL 5 MINUTES
                     AND an.end_time >= on_bad.bucket_start) AS genuine_anomaly_in_bucket
      FROM on_bad LEFT JOIN retr USING (alert_id) LEFT JOIN upd USING (alert_id))
SELECT run_id, count(*) AS alerts_on_bad_inav, sum(CASE WHEN retracted THEN 1 ELSE 0 END) AS retracted,
       sum(CASE WHEN NOT retracted AND genuine_anomaly_in_bucket THEN 1 ELSE 0 END) AS kept_genuine_anomaly_in_bucket,
       sum(CASE WHEN NOT retracted AND genuine_anomaly_in_bucket AND updated_by_correction THEN 1 ELSE 0 END) AS of_which_updated,
       sum(CASE WHEN NOT retracted AND NOT genuine_anomaly_in_bucket THEN 1 ELSE 0 END) AS not_retracted_unexplained
FROM x GROUP BY ALL;
