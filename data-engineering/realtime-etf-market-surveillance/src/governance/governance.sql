-- Unity Catalog governance for the surveillance tables. Idempotent; run by the etf_governance job (SQL task).
--
-- Pattern: entitlements are rows in a table, policy functions read them for current_user(), and consumers (people,
-- BI tools, Genie, apps) query governed views in the `surveillance` schema. The base tables in `etf` (written and read
-- by the pipelines and jobs) are granted to no one but their owner, so policies never change what the pipelines
-- compute. Access changes are row changes: no DDL, no redeploy.
--
-- Personas (adapt to your organisation): desk_trader (own desk's ETFs), auditor (all ETFs, read-only), engineer
-- (everything). Function bodies need literal object names (no parameters or IDENTIFIER()), so the catalog name
-- `etf_surveillance` is written out below: replace it if you deploy to another catalog.

CREATE SCHEMA IF NOT EXISTS etf_surveillance.surveillance
  COMMENT 'Governed consumption layer for ETF surveillance: views over Gold and the reference-data versions, filtered per persona. Query these, not etf.*';

-- ------------------------------------------------------------------ entitlements (access changes are row changes)
CREATE TABLE IF NOT EXISTS etf_surveillance.surveillance.entitlements (
  principal STRING NOT NULL COMMENT 'User email or service principal application ID, as returned by current_user()',
  persona   STRING NOT NULL COMMENT 'desk_trader | auditor | engineer',
  desk      STRING          COMMENT 'Desk for a desk_trader; null otherwise')
COMMENT 'Who may see what: one row per principal. The policy functions read this table.';

CREATE TABLE IF NOT EXISTS etf_surveillance.surveillance.desk_etfs (
  desk   STRING NOT NULL COMMENT 'Trading desk',
  etf_id STRING NOT NULL COMMENT 'ETF on that desk''s list')
COMMENT 'Which ETFs each desk covers. Example data: DESK_A = ETF001-025, DESK_B = ETF026-050 (the synthetic universe).';

-- Example desk lists for the synthetic universe; replace with your desks' coverage.
MERGE INTO etf_surveillance.surveillance.desk_etfs t
USING (SELECT IF(n <= 25, 'DESK_A', 'DESK_B') AS desk, concat('ETF', lpad(CAST(n AS STRING), 3, '0')) AS etf_id
       FROM (SELECT explode(sequence(1, 50)) AS n)) s
ON t.etf_id = s.etf_id
WHEN MATCHED AND t.desk <> s.desk THEN UPDATE SET desk = s.desk
WHEN NOT MATCHED THEN INSERT (desk, etf_id) VALUES (s.desk, s.etf_id);

-- The deploying user is entitled as engineer, so the person who runs this can see what they built.
MERGE INTO etf_surveillance.surveillance.entitlements t
USING (SELECT current_user() AS principal) s ON t.principal = s.principal
WHEN NOT MATCHED THEN INSERT (principal, persona, desk) VALUES (s.principal, 'engineer', NULL);

-- ------------------------------------------------------------------ policy functions
CREATE OR REPLACE FUNCTION etf_surveillance.surveillance.f_persona()
RETURNS STRING
COMMENT 'The caller''s persona from the entitlements table (null = no access)'
RETURN (SELECT max(persona) FROM etf_surveillance.surveillance.entitlements WHERE principal = current_user());

CREATE OR REPLACE FUNCTION etf_surveillance.surveillance.f_etf_visible(p_etf_id STRING)
RETURNS BOOLEAN
COMMENT 'Row rule: engineers and auditors see every ETF; a desk trader sees only the ETFs on their desk''s list'
RETURN EXISTS (
  SELECT 1 FROM etf_surveillance.surveillance.entitlements e
  LEFT JOIN etf_surveillance.surveillance.desk_etfs d ON d.desk = e.desk AND d.etf_id = p_etf_id
  WHERE e.principal = current_user()
    AND (e.persona IN ('engineer', 'auditor') OR (e.persona = 'desk_trader' AND d.etf_id IS NOT NULL)));

-- ------------------------------------------------------------------ governed views
CREATE OR REPLACE VIEW etf_surveillance.surveillance.alerts_current (
  alert_id COMMENT 'Alert identifier (stable across corrections)',
  etf_id COMMENT 'ETF', venue COMMENT 'Venue (null for ETF-level alerts)',
  alert_type COMMENT 'PREMIUM_DISLOCATION, MODEL_ANOMALY, CROSSED_MARKET, SPREAD_BLOWOUT, STALE_QUOTE, FAT_FINGER',
  priority COMMENT '1 Critical, 2 High, 3 Medium, 4 Low',
  status COMMENT 'Latest event: raised, updated (SHAP explanation or correction) or retracted',
  premium_bps COMMENT 'Premium of the price vs the iNAV it was scored against, in basis points',
  expected_premium_bps COMMENT 'Premium the model expected, in basis points',
  anomaly_score COMMENT 'Model anomaly score', reason_codes COMMENT 'Why the rule or model fired',
  shap_reason_codes COMMENT 'Model explanation (SHAP), added soon after the alert is raised',
  inav_value COMMENT 'iNAV the price was scored against', inav_effective_time COMMENT 'Effective time of that iNAV',
  model_version COMMENT 'Model version used', rules_version COMMENT 'Rules version used',
  event_time COMMENT 'Event time of the triggering price', price_arrival COMMENT 'When the triggering price arrived',
  first_published COMMENT 'When the alert was first published', last_published COMMENT 'When its latest event was published',
  seconds_to_alert COMMENT 'Price arrival to alert published, in seconds (raised alerts)',
  n_events COMMENT 'Events published for this alert', n_corrections COMMENT 'Correction (replay) events for this alert',
  correction_type COMMENT 'Latest correction type: data_correction or recovery (null = none)',
  correction_reason COMMENT 'restatement, ingestion_late or hot_path_gap (null = none)')
COMMENT 'One row per alert, its latest state. Filtered to the ETFs the caller may see.'
AS SELECT alert_id, etf_id, venue, alert_type, priority, event_type, scores.premium_bps, scores.expected_premium_bps,
          scores.anomaly_score, reason_codes, shap_reason_codes, facts_version.INAV.value, facts_version.INAV.effective_time,
          model_version, rules_version, event_time, trigger_kafka_ts, first_published, publish_kafka_ts,
          (unix_millis(first_published) - unix_millis(trigger_kafka_ts)) / 1000.0, n_events, n_replay_events,
          replay_type, replay_reason
   FROM etf_surveillance.etf.gold_alert_current
   WHERE etf_surveillance.surveillance.f_etf_visible(etf_id);

CREATE OR REPLACE VIEW etf_surveillance.surveillance.alert_events
COMMENT 'Every event published for every alert (raised, updated, retracted), including corrections with their reason. Filtered per caller.'
AS SELECT alert_id, event_id, event_type, event_seq, etf_id, venue, alert_type, priority, scores, reason_codes,
          shap_reason_codes, model_version, rules_version, facts_version, facts_version_old, event_time,
          trigger_kafka_ts AS price_arrival, publish_kafka_ts AS published_at, replay_id, replay_type AS correction_type,
          replay_reason AS correction_reason, original_event_id, replay_window_start, replay_window_end
   FROM etf_surveillance.etf.gold_alert_history
   WHERE etf_surveillance.surveillance.f_etf_visible(etf_id);

CREATE OR REPLACE VIEW etf_surveillance.surveillance.corrections
COMMENT 'One row per reconciled window: what changed after a restatement, a late fact or a hot-path gap, and the outcome counts. Filtered per caller.'
AS SELECT replay_id, replay_type AS correction_type, reason AS correction_reason, etf_id, fact_type, window_start,
          window_end, trigger_arrival, n_gap_events, run_at, model_version, rules_version, n_raised, n_updated,
          n_retracted, n_unchanged
   FROM etf_surveillance.etf.etf_replay_runs
   WHERE etf_surveillance.surveillance.f_etf_visible(etf_id);

CREATE OR REPLACE VIEW etf_surveillance.surveillance.fact_versions
COMMENT 'Every version of the reference data (iNAV, NAV, corporate actions), live and the loaded history, on two timelines. As of business time B and system time S, the believed value is the latest version with effective_time <= B, believed_from <= S and (believed_until IS NULL OR believed_until > S). Filtered per caller.'
AS SELECT etf_id, fact_type, __START_AT AS effective_time, value, ca_type, fact_event_id, restates,
          __SYSTEM_START_AT AS believed_from, __SYSTEM_END_AT AS believed_until, 'live' AS source
   FROM etf_surveillance.etf.silver_etf_facts WHERE etf_surveillance.surveillance.f_etf_visible(etf_id)
   UNION ALL
   SELECT etf_id, fact_type, effective_time, value, ca_type, fact_event_id, restates, believed_from, believed_until,
          'history' AS source
   FROM etf_surveillance.etf.silver_fact_versions_history WHERE etf_surveillance.surveillance.f_etf_visible(etf_id);

-- ------------------------------------------------------------------ tags
-- Keys are prefixed etf_ so they never collide with governed (account-level) tag policies.
ALTER SCHEMA etf_surveillance.surveillance SET TAGS ('etf_project' = 'etf_surveillance', 'etf_layer' = 'consumption');
ALTER TABLE etf_surveillance.etf.gold_alert_history SET TAGS ('etf_layer' = 'gold', 'etf_access' = 'engineer_only');
ALTER TABLE etf_surveillance.etf.gold_alert_current SET TAGS ('etf_layer' = 'gold', 'etf_access' = 'engineer_only');
ALTER TABLE etf_surveillance.etf.silver_etf_facts SET TAGS ('etf_layer' = 'silver', 'etf_access' = 'engineer_only');

-- ------------------------------------------------------------------ grants (example; adapt group names)
-- GRANT USE CATALOG ON CATALOG etf_surveillance TO `surveillance-desk`;
-- GRANT USE SCHEMA, SELECT ON SCHEMA etf_surveillance.surveillance TO `surveillance-desk`;
-- Grant nothing on etf_surveillance.etf: consumers read the governed views only.
