-- Correlation correctness: the facts version the hot path used (inference log) vs an independent recompute from
-- bitemporal Silver (gold_enriched_events, fact arrival <= price arrival). Target: 100% match.
SELECT count(*) AS events,
       sum(CASE WHEN i.inav_effective_time <=> e.inav_effective_time AND i.inav_arrival_time <=> e.inav_arrival_time
                THEN 1 ELSE 0 END) AS inav_match,
       sum(CASE WHEN i.nav_effective_time <=> e.nav_effective_time AND i.nav_arrival_time <=> e.nav_arrival_time
                THEN 1 ELSE 0 END) AS nav_match,
       round(100.0 * avg(CASE WHEN i.inav_effective_time <=> e.inav_effective_time
                               AND i.inav_arrival_time <=> e.inav_arrival_time
                               AND i.nav_effective_time <=> e.nav_effective_time
                               AND i.nav_arrival_time <=> e.nav_arrival_time THEN 1.0 ELSE 0.0 END), 4) AS pct_match,
       sum(CASE WHEN e.event_id IS NULL THEN 1 ELSE 0 END) AS missing_in_gold
FROM etf_surveillance.etf.etf_inference_log i
LEFT JOIN etf_surveillance.etf.gold_enriched_events e ON i.event_id = e.event_id;

-- How many price events would have used different facts if judged on current beliefs (corrections exposure).
SELECT count(*) AS events,
       sum(CASE WHEN k.inav_fact_event_id <=> c.inav_fact_event_id THEN 0 ELSE 1 END) AS inav_differs,
       sum(CASE WHEN k.inav_effective_time = c.inav_effective_time AND NOT (k.inav_fact_event_id <=> c.inav_fact_event_id)
                THEN 1 ELSE 0 END) AS due_to_restatement,
       sum(CASE WHEN NOT (k.inav_effective_time <=> c.inav_effective_time) THEN 1 ELSE 0 END) AS due_to_late_fact
FROM etf_surveillance.etf.gold_enriched_events k
JOIN etf_surveillance.etf.gold_enriched_events_corrected c USING (event_id);
