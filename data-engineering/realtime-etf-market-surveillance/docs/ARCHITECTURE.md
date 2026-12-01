# Architecture

Two paths share one code base (`src/framework`):

- the **hot path** raises alerts within seconds and keeps its working state in Lakebase;
- the **durable path** keeps the complete, auditable record in Delta. Corrections, Gold and governance are built
  from it.

Kafka is the boundary between the paths. Lakebase holds everything the hot path needs to read or write
transactionally.

## 1. Hot path: `etf_hot` (`src/pipelines/etf_hot.py`, `src/framework/hot_sink.py`)

**The pipeline.** A serverless, continuous Lakeflow Spark Declarative Pipeline with a 1-second trigger.
- Two views, `etf_prices_validated` and `etf_facts_validated`, each read their own Kafka topic. Each has its own
  expectations (one per validation code, all warn-only) and its own `maxOffsetsPerTrigger`.
- Valid records from both views go into one append flow, `to_alerting`, feeding the ForEachBatch sink
  `etf_alerting`. Facts and prices therefore arrive in the same micro-batch, and facts are applied first.
- The same pipeline writes the raw `bronze_etf_prices` and `bronze_etf_facts` tables, with their Kafka coordinates,
  for the durable path.

**Each micro-batch runs steps 0–6, then telemetry:**

| Step | What happens |
|---|---|
| 0 | Re-publish alert events left `pending` in the outbox by an earlier failed batch |
| 1 | Insert the batch's fact versions into `etf.etf_facts` (insert-only). Read the facts slice, the rolling feature state and the context features |
| 2 | Features per (ETF, venue). Facts are **as known when the price arrived**: effective time ≤ price event time and fact arrival ≤ price arrival (`framework/asof.py`) |
| 3 | Score on Model Serving (`explain=false`). If the endpoint fails, fall back to rules only and flag the batch |
| 4 | Rules and suppression produce alerts. **One Lakebase transaction** writes alert state (raised alerts marked *explain-pending*), the pending outbox events and the feature state |
| 5 | Publish the events to `etf-alerts`, wait for broker acks, mark them published |
| 6 | SHAP reason codes for every explain-pending alert, this batch or earlier (`explain=true` on the same endpoint), published as `updated` events. The flag is cleared in the transaction that writes them, so a retried batch still produces them |
| then | Inference rows (one per scored price, with the facts versions used) and one batch-log row go to Lakebase `etf_telemetry`, keyed and idempotent. A telemetry failure is recorded and never stops alerting |

**Delivery.** Alert IDs are deterministic: a hash of the ETF, alert type, venue and the suppression bucket's start
(`framework/decision.py`). Event IDs are `alert_id:-:seq`. Together with the outbox (pending → published, `ON
CONFLICT (event_id) DO NOTHING`), a failed or retried batch can at worst re-send an event with the same event ID.
Consumers deduplicate on `event_id`.

**Alert types.**

| Alert | Level | Trigger |
|---|---|---|
| `PREMIUM_DISLOCATION` | ETF | Premium vs iNAV beyond a threshold |
| `MODEL_ANOMALY` | ETF | Residual z-score vs the model's expected premium, and/or the anomaly score |
| `CROSSED_MARKET` | Venue | Crossed or locked quote |
| `SPREAD_BLOWOUT` | Venue | Spread vs its typical (EWMA) level |
| `FAT_FINGER` | Venue | Trade far from the venue mid |
| `STALE_QUOTE` | Venue | No quote from a venue while others quote |

- Thresholds are versioned rows in Lakebase `etf_ops.etf_rules_config`, so changing a rule needs no redeploy.
- **The stale-quote rule** only calls a venue stale if another venue has been observed without a break since before
  that venue's last quote. After a gap in our own observation (an outage or restart), silence we did not watch is
  never reported as staleness.

## 2. Model (`src/framework/model.py`, `src/jobs/train_model.py`, `src/jobs/deploy_endpoint.py`)

**The model.** An MLflow pyfunc, registered in Unity Catalog with alias `@champion`, combining:
- an XGBoost regression of the **expected premium** from the index move since the iNAV was struck, the ETF's beta,
  EWMA premium, iNAV age, spread and volatility;
- an Isolation Forest **anomaly score** on the scaled residual and market-quality features.

**Serving.** One Model Serving endpoint serves both uses through an inference parameter:
- `explain=false` returns scores (every batch);
- `explain=true` adds SHAP reason codes (only for newly raised alerts, after the raised event is published).

The pipeline never loads the model itself. Each registered version carries its own feature lists, so later config
changes don't break it.

## 3. Durable path: `etf_history` (`src/pipelines/etf_history.py`)

A serverless, continuous pipeline with a 1-minute trigger. It is not on the 10-second SLA.

- **Validation and dead-letter queues.** Bronze is validated with the same shared code as the hot path
  (`framework/validate.py`). Every failing row goes to `etf_prices_dlq` or `etf_facts_dlq` with its reason codes and
  Kafka coordinates, so nothing disappears silently.
- **Silver prices.** `silver_etf_prices`: validated, deduplicated on `event_id`, clustered by `etf_id`.
- **Bitemporal facts.** `silver_etf_facts` is built with AUTO CDC, `stored_as_scd_type="bitemporal"`:
  - keys `etf_id, fact_type`;
  - business time = the fact's effective time (`__START_AT`/`__END_AT`);
  - system time = its Kafka arrival (`__SYSTEM_START_AT`/`__SYSTEM_END_AT`);
  - clustered by `etf_id, fact_type`.

  Every version is kept, so any question of the form "what did we believe at time S about time B" can be answered.
- **Rule: only datasets that need the bitemporal data read `silver_etf_facts`.** Those are:
  - the enrichment Gold tables;
  - `etf_reconcile`, and the corrections cross-check;
  - the governed `fact_versions` view;
  - the audit reports.

  Anything that only needs current values or prices reads elsewhere. The hot path keeps its own fact versions in
  Lakebase, and the context features are computed from Silver prices. This keeps the bitemporal table's consumers few
  and purposeful.
- **Loaded history.** `bronze_etf_facts_history` and `silver_fact_versions_history`: a 12-month facts history
  delivered as files (JSON lines plus a manifest per file) in a UC volume, read with Auto Loader. It is built into
  versions with `believed_from`/`believed_until` in batch.
- **Completeness.** `etf_completeness` compares control totals with what landed and what was rejected, per producer
  run and per history file: `RECONCILED`, `PENDING` or `BREAK`. An expectation makes a break visible in the pipeline.
- **Alerts.** `gold_alert_history` is every event on `etf-alerts` (original and replay), deduplicated on `event_id`.
  `gold_alert_current` is the latest event per alert. Both are Iceberg-readable.
- **Telemetry in Delta.** `etf_inference_log` and `etf_batch_log` are read from the Lakebase CDF tables
  (`lb_*_history`) that mirror Lakebase `etf_telemetry`.

## 4. Corrections: `etf_reconcile` (`src/jobs/reconcile.py`, `src/framework/reconcile_core.py`, `src/framework/enrich.py`)

A Python job looping every `--every_s` seconds (default 60). Each pass covers windows whose data is complete in
Silver (window end ≤ now − 180 s) and that are not yet in the manifest `etf_replay_runs`.

**Windows reconciled.**

| Replay type | Reason | Window | Re-scored on |
|---|---|---|---|
| `data_correction` | `restatement`: a fact (ETF, type, effective time) with more than one version | Effective time → next version's effective time | Corrected facts |
| `data_correction` | `ingestion_late`: fact arrival − source publish time > 5 s | Effective time → next version's effective time | Corrected facts |
| `recovery` | `hot_path_gap`: prices in Silver with no inference-log row (never evaluated) | The alert bucket | Current beliefs (a correction that has already arrived applies) |

**Reading Silver, not Gold.**
- Prices and facts come straight from Silver through `framework.enrich.enriched_silver`, bounded to the affected
  ETFs and the time range.
- Facts are bounded by business validity, so a long-lived fact such as a corporate action is still applied.
- Corrections therefore never wait for a Gold refresh.
- A freshness gate defers a window until Silver's current beliefs show the correction for the affected prices.

**Recompute.**
- For each affected ETF, the hot path's own code (features, Model Serving scoring, rules, suppression) is re-run
  from a warm-up period before the window. It runs twice: as known (A), and with the corrections applied and the
  never-evaluated prices on current beliefs (B). Prices the hot path never evaluated are judged on what is believed
  when they are recovered, so an alert is never raised on facts already known to be wrong.
- Model and rule versions are the ones the original decisions used. If the endpoint now serves another version, the
  pass skips rather than mixing logic.

**Diff against the published alert history.**
- `raised`: alerts in B that were never published.
- `updated`: the corrected priority differs.
- `retracted`: published, and the corrected run no longer alerts.
- `unchanged`: recorded in the manifest only.

**Publishing.**
- Replay events keep the original `alert_id` and carry a deterministic `replay_id`. They include the reason, the
  original event, the old and new facts versions, and the window.
- They go through the same Lakebase outbox to `etf-alerts`, then one manifest row per window is written to
  `etf_replay_runs` (a MERGE on `replay_id`).
- A rerun publishes nothing new.
- Original alerts, and any action already taken on them, stand.

`src/jobs/corrections_impact.py` is an independent, read-only cross-check of the same question over a whole session.

## 5. Gold enrichment: `etf_gold` (`src/pipelines/etf_gold.py`)

**Tables.** A triggered pipeline with two Iceberg-readable tables, clustered by `etf_id`:
- `gold_enriched_events`: every price with the facts believed when it arrived;
- `gold_enriched_events_corrected`: every price with the facts believed now.

**Why it runs separately.** Both use the same join as reconcile (`framework.enrich.enriched`). Nothing that raises
or corrects alerts reads them, so they refresh on their own schedule: job `etf_gold_refresh`, every 30 minutes by default
(variables `gold_refresh_cron`, `gold_refresh_pause`), which runs `src/jobs/gold_refresh.py`.

**REPLACE WHERE: only a rolling window is refreshed.** Both are REPLACE WHERE tables. Each refresh replaces the rows
whose price **landed** within a window ending now, and leaves older rows as they are. Landing time is Silver's
`_ingested_at`: when `etf_hot` wrote the record to Bronze, carried through Silver. It is a base column of Silver, so
the engine pushes the window down to the source. Landing time rather than the Kafka timestamp means prices that land
late, after a Kafka or pipeline outage, are still in the window on the next refresh. Within the window, the refresh is incremental when the planner's cost
model favors it (only changed source data is reprocessed); otherwise it recomputes the window. Either way a refresh
costs at most one window, however much history the tables hold.

| Table | Window (variable, default) | Why that window |
|---|---|---|
| `gold_enriched_events` | `gold_known_window_min`, 120 min | A price's as-known enrichment can only change while facts that arrived before it may still be landing in Silver (minutes). After that the row is final |
| `gold_enriched_events_corrected` | `gold_corrected_window_min`, 2,880 min (48 h) | Covers the reconcile horizon (24 h) with margin. Restatements of older data are a retrospective review; backfill a range when needed (OPERATIONS.md) |

**Catch-up after a gap.** If `etf_gold` itself doesn't run for longer than a window, prices that landed in the gap
would age out of the window before any refresh saw them. `gold_refresh.py` prevents that with a coverage log,
`etf_gold_refresh_log`. After each successful refresh it records, per table, the time up to which every landed price
is in the table: the time the refresh started. Before the next refresh it reads that time. Where the gap is longer
than the window, it adds a one-time predicate override for that update covering everything that landed since then,
minus a margin. A table with no coverage record gets an override covering all of Silver, which is the first load.
Overrides apply to that update only. Coverage advances only through the job, so an update started another way (for
example from the UI) can't move it past prices it didn't load: the next run through the job still covers them.

`pipelines.reset.allowed` is `false` on both tables: a full refresh would keep only the rows inside the window.

## 6. Context features: `publish_context` (`src/jobs/publish_context.py`, `src/framework/context.py`)

Every 5 minutes, per ETF: 30-minute volatility of per-minute mid returns, and the 5-minute vs 30-minute traded-volume
ratio. They are upserted into Lakebase `etf.etf_context_features` for the hot path.
- The window ends at the latest price that has arrived, not at wall-clock time, so a stalled feed keeps the last
  context.
- Only that window of `silver_etf_prices` is read, so the cost doesn't grow with history.

## 7. Lakebase (`src/setup/lakebase_ddl.sql`)

| Schema | Tables | Used by |
|---|---|---|
| `etf` | `etf_facts` (fact versions), `etf_feature_state` (rolling state per ETF and venue), `etf_alert_state`, `etf_alert_outbox`, `etf_context_features` | Hot path, reconcile, context publisher |
| `etf_ops` | `etf_rules_config` (versioned thresholds) | Hot path, reconcile |
| `etf_telemetry` | `etf_inference_log`, `etf_batch_log` (`REPLICA IDENTITY FULL`) | Hot path writes; Lakebase CDF copies them to Delta |

Connections use OAuth database credentials from the Databricks SDK, refreshed before they expire
(`framework/lakebase.py`). No static passwords.

## 8. Governance (`src/governance/governance.sql`)

- **Consumers read governed views** in the `surveillance` schema: `alerts_current`, `alert_events`, `corrections`
  and `fact_versions`.
- **Every view applies a row filter.** `f_etf_visible(etf_id)` reads the `entitlements` and `desk_etfs` tables for
  `current_user()`.
- **Personas:**
  - `desk_trader` sees their desk's ETFs;
  - `auditor` sees all of them, read-only;
  - `engineer` sees everything.
- **Access changes are row changes.**
- **The base tables in `etf` are granted to no one but their owner**, so policies never change what the pipelines
  compute.
- `tools/governance_check.py` proves the matrix: it switches personas, then tests as a non-admin service principal.

## 9. Synthetic harness (`src/synthetic`)

For running and measuring the system without real feeds. It is not needed in production.
- `simulator.py`: 50 ETFs on 3 venues plus an index, with injected market anomalies and fact faults (bad iNAVs later
  restated, late iNAVs), plus ground-truth tables.
- `produce_etf.py`: sends the feed to Kafka.
- `generate_history.py`: the 12-month facts history files.
- `fault_injection.py`: makes the hot path skip a scheduled window, to exercise recovery.
- `reset_state.py`, `reconcile_session.py`: session helpers.
- The `etf_session` job runs one benchmark session end to end and finishes with the reports in `tools/reports`.
