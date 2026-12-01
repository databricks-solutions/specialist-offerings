# Data model

Names below use the defaults: catalog `etf_surveillance`, schema `etf`, Lakebase database `databricks_postgres`.

## Kafka topics (`framework/config.py`)

| Topic | Key | Value (JSON) | Producer → consumer |
|---|---|---|---|
| `etf-prices` | ETF | Price message | Market data → `etf_hot` |
| `etf-facts` | ETF | Fact message | Reference data → `etf_hot` |
| `etf-alerts` | `alert_id` | Alert event | `etf_hot`, `etf_reconcile` → `etf_history` and downstream consumers |

The Kafka timestamp of each message (broker append time) is its **arrival time**. That is the system time of the
bitemporal facts, and the start of the alert latency measure.

**Price message** (`framework/validate.py` `PRICE_SCHEMA`):

| Field | Type | Notes |
|---|---|---|
| `event_id` | string | Unique per message |
| `etf_id` | string | `IDX` for the market index |
| `venue` | string | One of `config.VENUES` (null for index ticks) |
| `msg_type` | string | `QUOTE`, `TRADE` or `INDEX` |
| `bid`, `ask`, `bid_size`, `ask_size` | double/long | Quotes |
| `trade_price`, `trade_size` | double/long | Trades |
| `event_time` | ISO-8601 string | Source event time |

**Fact message** (`FACT_SCHEMA`):

| Field | Type | Notes |
|---|---|---|
| `fact_event_id` | string | Unique per version |
| `etf_id` | string | |
| `fact_type` | string | `INAV`, `NAV` or `CA` |
| `effective_time` | ISO-8601 string | Business time the value is valid from |
| `value` | double | |
| `ca_type` | string | Corporate actions only |
| `source_publish_time` | ISO-8601 string | When the source published it (late-ingestion detection) |
| `restates` | string | `fact_event_id` of the version this one corrects (null for a first version) |

**Validation codes**, warn-only (failing rows go to the DLQ with their codes):
- **Prices:** `MALFORMED_JSON`, `MISSING_FIELD`, `UNKNOWN_MSG_TYPE`, `UNKNOWN_VENUE`, `BAD_INDEX_ID`,
  `BAD_EVENT_TIME`, `FUTURE_EVENT_TIME`, `BAD_QUOTE`, `BAD_TRADE_PRICE`.
- **Facts:** `MALFORMED_JSON`, `MISSING_FIELD`, `UNKNOWN_FACT_TYPE`, `BAD_EFFECTIVE_TIME`, `FUTURE_EFFECTIVE_TIME`,
  `BAD_VALUE`.
- **History files** additionally: `MISSING_ARRIVAL_TIME`.

**Alert event**: one message per event, schema `ALERT_SCHEMA` in `etf_history.py`.

| Field | Meaning |
|---|---|
| `event_id` | `alert_id:-:seq` for hot-path events, `alert_id:replay_id:1` for replays. Deduplicate on it |
| `alert_id` | Stable alert identity: hash of ETF, alert type, venue and suppression bucket start |
| `event_type` | `raised`, `updated` (SHAP explanation, or a correction that changes priority) or `retracted` |
| `event_seq` | Sequence of the event within the alert |
| `alert_type`, `priority`, `etf_id`, `venue` | 1 Critical … 4 Low |
| `scores` | `premium_bps`, `expected_premium_bps`, `residual_z`, `anomaly_score` |
| `reason_codes`, `shap_reason_codes` | Why the rule or model fired; SHAP explanation |
| `model_version`, `rules_version`, `scoring_mode`, `model_unavailable` | What produced the decision |
| `facts_version` | The iNAV and NAV used (effective time, arrival time, value) |
| `linked_event_ids`, `occurrences_in_batch`, `bucket_start`, `event_time`, `trigger_kafka_ts`, `batch_id` | The triggering price(s) and batch |
| `replay_id`, `replay_type`, `replay_reason` | Corrections only: `data_correction` (`restatement`, `ingestion_late`) or `recovery` (`hot_path_gap`) |
| `original_event_id`, `replay_window_start`, `replay_window_end`, `replay_trigger_arrival`, `facts_version_old` | Corrections only: what the replay corrects |

## Delta tables (Unity Catalog)

**Written by `etf_hot`**

| Table | Grain | Notes |
|---|---|---|
| `bronze_etf_prices`, `bronze_etf_facts` | Kafka record | Raw value + Kafka coordinates, reset-guarded, clustered by Kafka date |

**Written by `etf_history`**

| Table | Grain | Notes |
|---|---|---|
| `bronze_etf_alerts` | Kafka record | Raw alert events |
| `etf_prices_dlq`, `etf_facts_dlq` | Rejected record | Reason codes, Kafka coordinates (facts DLQ: live and history, `source` column) |
| `silver_etf_prices` | Price `event_id` | Validated, deduplicated, clustered by `etf_id`. `_ingested_at` = when the record landed in Bronze |
| `silver_etf_facts` | Fact version × system-time interval | **Bitemporal**: `__START_AT`/`__END_AT` (business time), `__SYSTEM_START_AT`/`__SYSTEM_END_AT` (system time). Iceberg-readable |
| `bronze_etf_facts_history` | History file record | Auto Loader on the landing volume |
| `silver_fact_versions_history` | Fact version | Loaded history with `believed_from`/`believed_until` |
| `etf_completeness` | Producer run / history file | Control totals vs landed vs rejected, `status` |
| `gold_alert_history` | Alert event `event_id` | Every original and replay event. Iceberg-readable |
| `gold_alert_current` | `alert_id` | Latest event per alert, with counts. Iceberg-readable |
| `etf_inference_log` | Scored price | Features, scores, facts versions used (from Lakebase telemetry) |
| `etf_batch_log` | `etf_hot` micro-batch attempt | Per-step timings in ms |

**Written by `etf_gold`**

| Table | Grain | Notes |
|---|---|---|
| `gold_enriched_events` | Price | iNAV/NAV/CA versions **as known** at arrival. REPLACE WHERE (prices landed in the last 2 h replaced per refresh). Iceberg-readable |
| `gold_enriched_events_corrected` | Price | Versions **as currently believed**. REPLACE WHERE (prices landed in the last 48 h replaced per refresh). Iceberg-readable |

**Written by jobs**

| Table | Writer | Grain |
|---|---|---|
| `etf_replay_runs` | `etf_reconcile` | Reconciled window (`replay_id`): type, reason, window, versions, outcome counts |
| `etf_corrections_impact`, `etf_reproducibility` | `etf_corrections_impact` | Per alert / per run (cross-check) |
| `etf_master` | `etf_train` | ETF reference (beta, etc.) |
| `etf_gold_refresh_log` | `etf_gold_refresh` (`gold_refresh.py`) | Successful refresh × Gold table: `covered_through` (every price that landed before it is in the table), update, override used |
| `lb_etf_inference_log_history`, `lb_etf_batch_log_history` | Lakebase CDF | CDC rows of the Lakebase telemetry tables |
| `etf_producer_stats`, `etf_injected_anomalies`, `etf_injected_fact_faults`, `etf_history_faults`, view `etf_sessions` | Synthetic harness | Ground truth and session windows |

**Governed views (`surveillance` schema)**

| View | Notes |
|---|---|
| `alerts_current`, `alert_events`, `corrections`, `fact_versions` | Row-filtered per persona |
| `entitlements`, `desk_etfs` | Tables the policy functions read |

## Lakebase tables (`src/setup/lakebase_ddl.sql`)

| Table | Key | Purpose |
|---|---|---|
| `etf.etf_facts` | `fact_event_id` | Fact versions the hot path has seen (insert-only) |
| `etf.etf_feature_state` | `etf_id`, `venue` | Rolling features (EWMAs, last quotes, observed-since) |
| `etf.etf_alert_state` | `alert_id` | Latest priority, cooldown, explain-pending flag and attempts |
| `etf.etf_alert_outbox` | `event_id` | Every alert event, `pending` → `published` |
| `etf.etf_context_features` | `etf_id` | Context features from `publish_context` |
| `etf_ops.etf_rules_config` | `version`, `rule`, `param` | Versioned thresholds |
| `etf_telemetry.etf_inference_log` | `event_id` | One row per scored price |
| `etf_telemetry.etf_batch_log` | Batch attempt | Step timings |
| `etf_ops.etf_fault_injection`, `etf_ops.etf_session_marker` | | Synthetic harness only (`src/synthetic/lakebase_harness_ddl.sql`) |

## Bitemporal queries

The value believed **at system time S** for **business time B** (for example, what the desk believed at 14:05
about the iNAV effective at 14:00) is the row of `silver_etf_facts` with:

```sql
__START_AT <= B AND (__END_AT IS NULL OR __END_AT > B)
AND __SYSTEM_START_AT <= S AND (__SYSTEM_END_AT IS NULL OR __SYSTEM_END_AT > S)
```

The current belief is the row with `__SYSTEM_END_AT IS NULL`. The governed view `surveillance.fact_versions` exposes
the same thing as `effective_time`, `believed_from` and `believed_until`, for both the live and the loaded history.
