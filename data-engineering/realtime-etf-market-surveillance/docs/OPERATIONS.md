# Operations

## What runs, and when

| Component | Kind | Cadence | Start / stop |
|---|---|---|---|
| `etf_hot` | Continuous pipeline | 1-second trigger | Start before the market opens; stop after the close. `etf_session` starts and stops it for benchmarks |
| `etf_history` | Continuous pipeline | 1-minute trigger | Runs alongside `etf_hot`, started after it (it reads its Bronze) |
| `etf_operations` | Continuous job | Reconcile every `reconcile_every_s` (60 s); context every 5 min | Unpause while the pipelines run. Each task loops for an hour and the job restarts it |
| `etf_gold_refresh` | Scheduled job → `etf_gold` | `gold_refresh_cron` (every 30 min) | Unpause when Gold consumers need it |
| `etf_governance` | Job (SQL task) | On change | Rerun after changing `governance.sql` (idempotent) |
| `etf_endpoint` | Job | On change | `action=up` after a new `@champion`; `action=down` deletes the endpoint |
| `etf_session` | Job | On demand | One synthetic benchmark session (DEPLOYMENT.md §7) |

**The hot path holds state in Lakebase** (feature state, alert state, the outbox), so a pipeline restart resumes
from its Kafka checkpoint without losing alerts. Pending outbox events are re-sent on the first batch after a restart.
Prices consumed while the hot path wasn't evaluating them are found by `etf_reconcile` and replayed as `recovery`
events.

## Corrections cadence

`etf_reconcile` processes a window once its data is complete in Silver: the window end must be at least 180 s
(`RECONCILE_COMPLETE_LAG_S`) in the past. Each pass then:
1. reads the affected ETFs' prices and facts from Silver;
2. re-scores on Model Serving;
3. publishes differences through the outbox.

From a restated fact's arrival to its replay event on Kafka, that takes:
- the window's completion time;
- plus up to one pass interval;
- plus the pass duration.

Lower `reconcile_every_s` to publish sooner; the measured numbers are in BENCHMARK.md. Rerunning a pass is always
safe: windows already in `etf_replay_runs` are skipped, and event IDs are deterministic. With `--recheck_unchanged
true`, windows recorded with no change are evaluated again.

## Gold refresh

`etf_gold` has no SLA. Nothing on the alerting or corrections path reads it.
- Refresh it as often as its consumers need: Iceberg readers, audits, the correctness report.
- Each refresh replaces only the rows whose price landed inside each table's rolling window (2 h as known, 48 h
  corrected; ARCHITECTURE.md §5), incrementally when the cost model favors it and otherwise by recomputing the window. Its
  duration depends on the price rate, not on how much history is kept. The pipeline's `planning_information` events
  show which way each refresh went.
- **Outages are covered automatically.**
  - If Kafka or the pipelines upstream of Gold were down, prices land late, and the window is on landing time, so the
    next refresh picks them up.
  - If `etf_gold` itself didn't run for longer than a window, `etf_gold_refresh` catches up on its next run: it
    overrides the window for that update to cover everything since each table's last recorded coverage in
    `etf_gold_refresh_log` (ARCHITECTURE.md §5). Refresh through the job (or `src/jobs/gold_refresh.py`): an update
    started directly on the pipeline refreshes the window but doesn't record coverage, so the job's next run still
    catches up from the last recorded point.
- **Re-ingesting Bronze** (for example after rewinding Kafka offsets) gives the re-ingested rows new landing times, so
  the next refresh recomputes them: a one-off larger refresh.
- **Backfill a range** (a late correction to older data, or a change to the enrichment logic) with a one-time
  predicate override on a pipeline update. Any column can be used, for example arrival time. It applies to that
  update only:

```python
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
w.api_client.do("POST", f"/api/2.0/pipelines/{pipeline_id}/updates", body={
    "refresh_selection": ["gold_enriched_events_corrected"],
    "replace_where_overrides": [{"flow_name": "gold_enriched_events_corrected",
                                 "predicate_override": "kafka_ts >= '2026-01-05' AND kafka_ts < '2026-01-06'"}]})
```

- Full refreshes of these two tables are blocked (`pipelines.reset.allowed = false`): a full refresh would keep only
  the rows inside the window.
- Widening a window, or a change to the table's query, makes the next refresh recompute the whole new window once.

## Monitoring

| Question | Where |
|---|---|
| Is the hot path keeping up? Per-step timings per micro-batch | `etf_batch_log` (Delta) / `etf_telemetry.etf_batch_log` (Lakebase) |
| Price arrival → alert published | `gold_alert_history`: `publish_kafka_ts − trigger_kafka_ts` for `event_type = 'raised'`; report `tools/reports/latency.sql` |
| What was scored, with which facts and model | `etf_inference_log` |
| Was every price evaluated? | Prices in `silver_etf_prices` with no `etf_inference_log` row become `recovery` replays; report `recovery.sql` |
| Data quality | Pipeline expectation metrics (one per validation code); `etf_prices_dlq` / `etf_facts_dlq` with reason codes |
| Did everything sent arrive? | `etf_completeness` (`RECONCILED` / `PENDING` / `BREAK`); report `completeness.sql` |
| What did corrections do? | `etf_replay_runs` (one row per window, with outcome counts); replay events in `gold_alert_history`; report `reconcile.sql` |
| Facts used by the hot path vs the bitemporal record | Report `correctness.sql` (target 100%) |
| Model Serving | The endpoint's inference table (`etf_scoring_*` in the schema) and the serving UI |

**Dashboard.** `tools/dashboard/build_dashboard.py` writes an AI/BI dashboard definition with two pages: alerts and
latency, and corrections and replays. Its datasets use bare table names, so set the dashboard's catalog and schema.
Create it with:

```bash
python3 tools/dashboard/build_dashboard.py > /tmp/dash.json
databricks lakeview create --display-name "ETF surveillance" --warehouse-id <id> --dataset-catalog etf_surveillance \
  --dataset-schema etf --serialized-dashboard "$(cat /tmp/dash.json)"
```

The latency widgets group by benchmark session (view `etf_sessions`).

**Tracing one alert.** `tools/trace_one_price.py` (a notebook) follows one price through every table: Kafka,
Bronze, Silver, both enrichments, the inference log, Lakebase state and outbox, the alert history and its
correction.

## Teardown and cost

**Stop between sessions:**
- both continuous pipelines;
- `etf_operations`;
- the endpoint, either `etf_endpoint action=down` or `scale_to_zero=true`.

**What bills while it exists:**
- the Event Hubs namespace (hourly, per throughput unit);
- the Lakebase compute, while active;
- the Model Serving endpoint, while provisioned.

**To remove everything:**
1. `databricks bundle destroy`;
2. delete the Lakebase CDF config (`databricks postgres delete-cdf-config ...`) and the Lakebase project;
3. drop the catalog;
4. delete the secret scope;
5. delete the Event Hubs resource group.
