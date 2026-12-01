# Customization

The synthetic harness (`src/synthetic`) is the only part of the system that knows the data is synthetic. To run on
real feeds, change the inputs, the reference values and the model, then turn the harness off.

## Feeds and message schemas

| What | Where |
|---|---|
| Topic names | `framework/config.py`: `TOPIC_PRICES`, `TOPIC_FACTS`, `TOPIC_ALERTS` |
| Message fields | `framework/validate.py`: `PRICE_SCHEMA`, `FACT_SCHEMA` |
| Validation rules and reason codes | `framework/validate.py` (`PRICE_CODES`, `FACT_CODES` and the checks that set them) |
| Venues and index | `framework/config.py`: `VENUES`, `INDEX_ID` |
| Throughput per micro-batch | `resources/pipelines.yml`: `etf.max_offsets_prices`, `etf.max_offsets_facts` |

- **Message fields.** If your messages use other field names, map them in the validated views (`etf_hot.py`,
  `etf_history.py`) rather than changing the downstream code.
- **Validation.** Every code becomes one warn-only expectation, and rows with any code go to the DLQ.
- **Kafka other than Event Hubs.** `framework/validate.py: kafka_options` (readers) and `framework/publish.py`
  (producer) use the Event Hubs SASL/PLAIN connection-string login. For another Kafka, replace these two with your
  security settings (for example SASL/SCRAM or mTLS), keeping the secret in the secret scope.
- **Event Hubs connection settings.** Azure Event Hubs closes connections that are idle for 240 seconds. The readers
  set `connections.max.idle.ms` and `metadata.max.age.ms` to 180,000 ms (Microsoft's recommended values), and the
  librdkafka producers enable `socket.keepalive.enable` and set `metadata.max.age.ms` to 180,000 ms, so a client never
  sends on a connection Azure has already closed. Without them, a cached consumer can wait out its full request
  timeout on a dead connection. Request timeouts are 30 s (Event Hubs requires more than 20 s). On another Kafka,
  these values are harmless, but they're tuned for Event Hubs.
- **Fact versions and arrival time.** The hot path and the bitemporal Silver both use the Kafka broker timestamp as
  a fact's arrival time. If your reference-data source has its own authoritative "published at" time and you need
  system time to follow it, change `system_sequence_by` in `etf_history.py` and the arrival used in
  `framework/asof.py` together.
- **Restatements** are recognised as a new version with the same (ETF, fact type, effective time). The `restates`
  field is informational.

## Rules and thresholds

Thresholds live in Lakebase `etf_ops.etf_rules_config` as versioned rows, and the hot path uses the highest version.
To change them, insert a new version with every rule's rows; reconcile replays use the version recorded on the
original decisions. Default version 1 values (`src/setup/lakebase_ddl.sql`):

| Rule | Parameter | Default |
|---|---|---|
| `PREMIUM_DISLOCATION` | `abs_premium_bps` | 75 |
| `SPREAD_BLOWOUT` | `ratio_to_ewma` / `min_spread_bps` | 4 / 25 |
| `STALE_QUOTE` | `max_age_s` | 30 |
| `FAT_FINGER` | `abs_dev_from_mid_bps` | 200 |
| `MODEL_ANOMALY` | `residual_z` / `anomaly_score` | 5 / 0.65 (`etf_train` writes a calibrated version 2) |
| `SUPPRESSION` | `bucket_minutes` / `cooldown_s` | 5 / 120 |

Other constants are in `framework/config.py`:
- feature smoothing (`EWMA_*`);
- the stale-iNAV age (`INAV_MAX_AGE_S`);
- reconcile settings: the late-ingestion tolerance, the replay horizon, the warm-up look-back and the completeness
  lag.

To add an alert type:
1. Add a candidate in `framework/decision.py: candidates`.
2. If it needs a new feature, compute it in `framework/features.py`.
3. Add the type to the governed view's column comment.

## Model

- **Training on your data.** `src/jobs/train_model.py` trains on the simulator's output (`synthetic/offline.py`).
  For real data, build the training frame from `etf_inference_log`, or recompute features from `silver_etf_prices`
  and `gold_enriched_events`, with the same columns as `config.INPUT_COLUMNS`. Then fit and register the same
  `EtfAlertModel` pyfunc.
- **Promotion** is the `@champion` alias. Run `etf_endpoint action=up` to serve the new version. Every alert and
  inference row records the model version.
- **Bringing your own model.** Any MLflow pyfunc works if it:
  - accepts `config.INPUT_COLUMNS`;
  - returns `expected_premium_bps`, `residual_bps`, `anomaly_score` and `reason_codes`;
  - supports the `explain` inference parameter (empty reason codes when false).

  See `framework/model.py` and `framework/scoring.py`.

## Governance

Edit `src/governance/governance.sql`:

- **Personas.** Change the persona names in `f_etf_visible` and the entitlement rows.
- **Coverage.** Replace the example `desk_etfs` rows with your desks' coverage, or with a group-based rule using
  `is_account_group_member()`.
- **Column masks.** Add a function such as `CREATE FUNCTION f_mask(v STRING) RETURNS STRING RETURN CASE WHEN ...`
  and apply it in a view's select list.
- **Grants.** Grant `USE SCHEMA` and `SELECT` on the `surveillance` schema to your groups. Grant nothing on the
  base schema.
- **Another catalog.** If you deploy to another catalog, replace `etf_surveillance` in this file: function bodies
  can't take parameters.

## Turning the harness off

- **Harness switches:**
  - deploy with `--var fault_injection=false`;
  - don't run `etf_session`, `etf_history_load` or `etf_reconcile` (the session-bound one-off);
  - use `etf_operations` instead.
- **What can be removed** (not needed in production):
  - `src/synthetic`, apart from what you reuse;
  - the harness Lakebase tables (`etf_ops.etf_fault_injection`, `etf_ops.etf_session_marker`);
  - the ground-truth tables.
- **History files.** The facts-history loader in `etf_history` reads the landing volume
  (`history_path`). Deliver your historical reference-data export there as JSON lines with a per-file manifest (see
  `synthetic/generate_history.py` for the format), or remove that section of `etf_history.py`.
