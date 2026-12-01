-- Detection quality vs injected ground truth. An anomaly is detected if a raised alert of a matching type exists for
-- the same ETF (and venue, for venue-level types) with event time in [start - 5 s, end + 60 s].
-- Model = all alert types; rules-only baseline = same alerts without MODEL_ANOMALY.
WITH an AS (SELECT * FROM etf_surveillance.etf.etf_injected_anomalies),
al AS (SELECT h.*, s.run_id FROM etf_surveillance.etf.gold_alert_history h
       JOIN etf_surveillance.etf.etf_sessions s ON h.trigger_kafka_ts BETWEEN s.started_at AND s.ended_at + INTERVAL 2 MINUTES
       WHERE h.event_type = 'raised' AND h.replay_type IS NULL),
types AS (
  SELECT * FROM VALUES ('DISLOCATION', 'PREMIUM_DISLOCATION'), ('DISLOCATION', 'MODEL_ANOMALY'),
    ('CROSSED', 'CROSSED_MARKET'), ('STALE_VENUE', 'STALE_QUOTE'), ('SPREAD_BLOWOUT', 'SPREAD_BLOWOUT'),
    ('SPREAD_BLOWOUT', 'MODEL_ANOMALY'), ('FAT_FINGER', 'FAT_FINGER'), ('FAT_FINGER', 'MODEL_ANOMALY') AS t(kind, alert_type)
),
m AS (
  SELECT an.anomaly_id, an.kind, al.alert_id, al.alert_type
  FROM an JOIN types t ON an.kind = t.kind
  JOIN al ON al.run_id = an.run_id AND al.alert_type = t.alert_type AND al.etf_id = an.etf_id
         AND (an.venue IS NULL OR al.venue IS NULL OR al.venue = an.venue)
         AND al.event_time BETWEEN an.start_time - INTERVAL 5 SECONDS AND an.end_time + INTERVAL 60 SECONDS
)
SELECT an.run_id, an.kind, count(DISTINCT an.anomaly_id) AS injected,
       count(DISTINCT m.anomaly_id) AS detected_any,
       count(DISTINCT CASE WHEN m.alert_type <> 'MODEL_ANOMALY' THEN m.anomaly_id END) AS detected_rules_only,
       count(DISTINCT CASE WHEN m.alert_type = 'MODEL_ANOMALY' THEN m.anomaly_id END) AS detected_by_model,
       round(100.0 * count(DISTINCT m.anomaly_id) / count(DISTINCT an.anomaly_id), 1) AS recall_pct,
       round(100.0 * count(DISTINCT CASE WHEN m.alert_type <> 'MODEL_ANOMALY' THEN m.anomaly_id END)
             / count(DISTINCT an.anomaly_id), 1) AS recall_rules_only_pct
FROM an LEFT JOIN m ON an.anomaly_id = m.anomaly_id GROUP BY an.run_id, an.kind ORDER BY an.run_id, an.kind;

-- Precision per alert type: raised alerts that match an injected anomaly. Alerts explained by an injected facts
-- fault (bad iNAV before its restatement, or a late iNAV) are counted separately: they are the corrections cases.
WITH an AS (SELECT * FROM etf_surveillance.etf.etf_injected_anomalies),
ff AS (SELECT * FROM etf_surveillance.etf.etf_injected_fact_faults),
al AS (SELECT h.*, s.run_id FROM etf_surveillance.etf.gold_alert_history h
       JOIN etf_surveillance.etf.etf_sessions s ON h.trigger_kafka_ts BETWEEN s.started_at AND s.ended_at + INTERVAL 2 MINUTES
       WHERE h.event_type = 'raised' AND h.replay_type IS NULL),
x AS (
  SELECT al.run_id, al.alert_id, al.alert_type,
         EXISTS (SELECT 1 FROM an WHERE an.run_id = al.run_id AND an.etf_id = al.etf_id
                   AND al.event_time BETWEEN an.start_time - INTERVAL 5 SECONDS AND an.end_time + INTERVAL 60 SECONDS) AS true_pos,
         EXISTS (SELECT 1 FROM ff WHERE ff.run_id = al.run_id AND ff.etf_id = al.etf_id
                   AND al.event_time BETWEEN ff.effective_time AND ff.effective_time + make_dt_interval(0, 0, 0, ff.delay_s + 15)) AS fact_fault
  FROM al
)
SELECT run_id, alert_type, count(*) AS raised, sum(CASE WHEN true_pos THEN 1 ELSE 0 END) AS true_positive,
       sum(CASE WHEN NOT true_pos AND fact_fault THEN 1 ELSE 0 END) AS due_to_fact_fault,
       sum(CASE WHEN NOT true_pos AND NOT fact_fault THEN 1 ELSE 0 END) AS false_positive,
       round(100.0 * avg(CASE WHEN true_pos THEN 1.0 ELSE 0.0 END), 1) AS precision_pct
FROM x GROUP BY ALL ORDER BY run_id, alert_type;
