-- Audit as-of test on the 12-month history: for the first planted wrong iNAV in March 2026, the value believed
-- for its business time, at a system time before and after its restatement arrived. Expected: bad, then good.
WITH f AS (SELECT * FROM etf_surveillance.etf.etf_history_faults WHERE fault = 'BAD_INAV_RESTATED'
             AND effective_time BETWEEN '2026-03-02' AND '2026-03-31' ORDER BY effective_time LIMIT 1),
probe AS (
  SELECT f.etf_id, f.effective_time AS business_time, f.bad_value, f.good_value, s.label, s.system_time
  FROM f LATERAL VIEW inline(array(
    named_struct('label', 'before the restatement arrived', 'system_time', f.effective_time + make_interval(0,0,0,0,0,0, f.delay_s / 2)),
    named_struct('label', 'after the restatement arrived',  'system_time', f.effective_time + make_interval(0,0,0,0,0,0, f.delay_s + 5)))) s)
SELECT p.etf_id, p.business_time, p.label, p.system_time,
       max_by(v.value, v.effective_time) AS believed_value, max_by(v.fact_event_id, v.effective_time) AS believed_version,
       round(p.bad_value, 4) AS planted_bad, round(p.good_value, 4) AS planted_good
FROM probe p JOIN etf_surveillance.etf.silver_fact_versions_history v
  ON v.etf_id = p.etf_id AND v.fact_type = 'INAV' AND v.effective_time <= p.business_time
 AND v.believed_from <= p.system_time AND (v.believed_until IS NULL OR v.believed_until > p.system_time)
GROUP BY ALL ORDER BY p.system_time;

-- History answer key vs Silver: every planted fault found, restated by the right record, late arrivals as planted.
SELECT f.fault, count(*) AS planted, count(v.fact_event_id) AS found_in_silver,
       sum(CASE WHEN f.fault <> 'LATE_INAV' AND v.believed_until IS NOT NULL AND v.restated_by = f.restated_by THEN 1 ELSE 0 END) AS restated_correctly,
       sum(CASE WHEN f.fault = 'LATE_INAV' AND abs(unix_millis(v.believed_from) - unix_millis(f.effective_time) - f.delay_s * 1000) < 1000 THEN 1 ELSE 0 END) AS late_arrival_matches
FROM etf_surveillance.etf.etf_history_faults f
LEFT JOIN etf_surveillance.etf.silver_fact_versions_history v ON v.fact_event_id = f.fact_event_id
GROUP BY f.fault ORDER BY f.fault;
