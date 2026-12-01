-- Bitemporal audit on silver_etf_facts: for each injected restatement, what we knew vs what we know now.
-- "What did we know at time T about effective time t": business range contains t AND system range contains T.
WITH r AS (
  SELECT f.etf_id, f.effective_time, f.fact_event_id AS bad_id, f.restated_by, f.bad_value, f.good_value, f.delay_s
  FROM etf_surveillance.etf.etf_injected_fact_faults f WHERE f.fault = 'BAD_INAV_RESTATED'
)
SELECT r.etf_id, r.effective_time, r.delay_s, r.bad_value, r.good_value,
       known.value AS known_5s_after, known.__SYSTEM_START_AT AS known_since, known.__SYSTEM_END_AT AS known_until,
       now_.value AS believed_now
FROM r
LEFT JOIN etf_surveillance.etf.silver_etf_facts known
  ON known.etf_id = r.etf_id AND known.fact_type = 'INAV'
 AND known.__START_AT <= r.effective_time AND (known.__END_AT IS NULL OR known.__END_AT > r.effective_time)
 AND known.__SYSTEM_START_AT <= r.effective_time + INTERVAL 5 SECONDS
 AND (known.__SYSTEM_END_AT IS NULL OR known.__SYSTEM_END_AT > r.effective_time + INTERVAL 5 SECONDS)
LEFT JOIN etf_surveillance.etf.silver_etf_facts now_
  ON now_.etf_id = r.etf_id AND now_.fact_type = 'INAV'
 AND now_.__START_AT <= r.effective_time AND (now_.__END_AT IS NULL OR now_.__END_AT > r.effective_time)
 AND now_.__SYSTEM_END_AT IS NULL
ORDER BY r.effective_time;

-- Full version history of one restated fact (pick an etf_id / effective_time from the query above).
-- SELECT etf_id, fact_type, value, __START_AT, __END_AT, __SYSTEM_START_AT, __SYSTEM_END_AT
-- FROM etf_surveillance.etf.silver_etf_facts WHERE etf_id = :etf AND fact_type = 'INAV'
--   AND __START_AT BETWEEN :t - INTERVAL 30 SECONDS AND :t + INTERVAL 30 SECONDS ORDER BY __START_AT, __SYSTEM_START_AT;
