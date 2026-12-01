-- Delivery: duplicates on the topic (at-least-once) vs after dedup on event_id, and one raised event per alert_id.
SELECT (SELECT count(*) FROM etf_surveillance.etf.bronze_etf_alerts) AS messages_on_topic,
       (SELECT count(DISTINCT get_json_object(raw_value, '$.event_id')) FROM etf_surveillance.etf.bronze_etf_alerts) AS distinct_event_ids,
       (SELECT count(*) FROM etf_surveillance.etf.gold_alert_history) AS gold_events,
       (SELECT count(*) FROM (SELECT alert_id FROM etf_surveillance.etf.gold_alert_history WHERE event_type = 'raised' AND replay_type IS NULL
                              GROUP BY alert_id HAVING count(*) > 1)) AS alerts_with_multiple_raised;

-- Batches retried or recovered (pending events re-published at the start of a later batch).
SELECT count(*) AS batches, sum(n_retried) AS events_republished, count(DISTINCT batch_id) AS distinct_batch_ids,
       count(*) - count(DISTINCT batch_id) AS batch_attempts_retried
FROM etf_surveillance.etf.etf_batch_log;

-- Every valid price event produced by the producer reached the hot path exactly once (inference log vs Silver).
SELECT (SELECT count(*) FROM etf_surveillance.etf.silver_etf_prices WHERE etf_id <> 'IDX') AS silver_prices,
       (SELECT count(DISTINCT event_id) FROM etf_surveillance.etf.etf_inference_log) AS scored_distinct,
       (SELECT count(*) - count(DISTINCT event_id) FROM etf_surveillance.etf.etf_inference_log) AS scored_more_than_once;
