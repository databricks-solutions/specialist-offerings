---
title: "Real-Time ETF Market Surveillance"
owner: "alex.nastetsky@databricks.com"
region: "AMER"
team: "FINS"
status: "Under Review"
business_outcome: "Score every ETF price within seconds, explain each alert, and correct alerts automatically when reference data is restated or arrives late"
tags: [ssa-offering, data-engineering, streaming, lakeflow-pipelines, structured-streaming, kafka, lakebase, model-serving, mlflow, unity-catalog, bitemporal, market-surveillance, capital-markets, fins]
strategic_priority: "Medium"
imperative: "Data Engineering"
last_certified: "2026-12-01"
products: "Lakeflow Spark Declarative Pipelines, Lakeflow Jobs, Structured Streaming, Lakebase, Model Serving, MLflow, Unity Catalog, Delta Lake, Databricks SQL, AI/BI Dashboards"
product_lines: "Data Engineering"
---

## Real-Time ETF Market Surveillance

> **SSA offering — how to engage:** If you are interested in this SSA Offering, follow the ASQ process (go/gethelp): Product Help > Pilot/Production Advisory; then put the tag #ssa-offering #realtime-etf-market-surveillance in both the **Title** and **Description** fields.

**GOAL:** Stand up a working, low-latency market-surveillance system on Databricks that scores every price on arrival,
explains its alerts, and corrects them automatically when the reference data behind them changes.

### Overview
A deployable reference implementation (Declarative Automation Bundle) of real-time ETF market surveillance:
- a streaming hot path that scores every quote and trade against the ETF's indicative NAV with rules plus an MLflow
  model on Model Serving, and publishes alerts to Kafka within seconds;
- a bitemporal record of reference data (iNAV, NAV, corporate actions) using AUTO CDC, so every decision can be
  reproduced as it was known at the time;
- automatic corrections: restatements, late reference data and gaps in the hot path are reconciled and published as
  labeled replay events, never by rewriting the original alert;
- Lakebase for low-latency state, an outbox and telemetry; Unity Catalog row-level governance over the consumption views;
- a synthetic market and fault-injection harness that runs the whole system end to end and measures latency and
  correctness against planted ground truth.

The customer walks away with running code in their workspace, a benchmark on their own infrastructure, and a design
they can adapt to their feeds.

### GTM Signals — When to Engage
- Real-time trade or market surveillance, or other low-latency alerting on streaming market data
- Alerts must be explainable and reproducible for audit, or reference data is frequently restated or arrives late
- Kafka-compatible streaming source (Apache Kafka, Confluent, Amazon MSK, Azure Event Hubs)
- Evaluating Lakeflow pipelines, Lakebase or Model Serving for an operational, latency-sensitive workload

### Technical Readiness Criteria
- Unity Catalog workspace with serverless compute, Lakebase and Model Serving enabled
- A Kafka-compatible broker the workspace can reach (the harness uses Azure Event Hubs; see docs/CUSTOMIZATION.md for others)
- A SQL warehouse for reports, governance and the dashboard

### Engagement Process (3-Step Joint Execution Plan)

**Step 1 — Fit and design**
- Preparation: collect feed schemas, latency target, reference-data sources and governance personas
- Session: walk through the architecture and design notes; map the customer's feeds and rules onto the framework
- Next Steps: agree success criteria (latency, correctness, corrections) and the target workspace

**Step 2 — Deploy and benchmark**
- Preparation: Kafka topics, secret scope, Lakebase project, catalog (docs/DEPLOYMENT.md)
- Session: deploy the bundle, run the synthetic session, review the benchmark report
- Next Steps: plan the switch from the synthetic feed to real feeds

**Step 3 — Adapt**
- Preparation: sample real messages and reference data
- Session: map message fields, rules, the model and governance to the customer's data (docs/CUSTOMIZATION.md)
- Next Steps: production hardening plan

### Customer Requirements
- Workspace admin access to deploy the bundle, and access to create Kafka topics or use existing ones
- Sample market and reference data (or agreement to start with the synthetic feed)
- Named owners for rules, model and governance

## Reference implementation

Sample code for ETF market surveillance: every price on every venue is scored within seconds of arrival, alerts are
explained, and alerts are corrected automatically when the reference data (iNAV, NAV, corporate actions) behind them
is restated, arrives late, or a stretch of prices was never evaluated. Original alerts are never changed; corrections
are published as labeled replay events.

> **Sample code, provided as-is.** It shows one way to build this on Databricks and is not a supported product. It
> ships with a synthetic market feed so it can run end to end; review, test and adapt it before using it with real data.

## What it does

```
            Kafka (Event Hubs)                         Lakebase (Postgres)                     Kafka
 prices ──┐                                     ┌─ facts versions, feature state, ─┐
 facts  ──┼─► etf_hot (SDP, 1 s trigger) ───────┤  alert state, outbox, rules      ├──► etf-alerts
          │     ForEachBatch: features ►        └─ telemetry ──► Lakebase CDF ─────┘      (raised / updated /
          │     Model Serving score ► rules ►                        │                     retracted)
          │     publish ► SHAP explain                               ▼                        ▲
          │                                                    Delta telemetry                │
          └─► Bronze ─► etf_history (SDP, 1 min) ─► Silver prices, bitemporal Silver facts,   │
                         DLQs, completeness, alert history                                    │
                              │                                                               │
                              ├─► etf_reconcile (job, every 60 s): restatements, late facts, ─┘
                              │     hot-path gaps re-run with the hot path's own code (reads Silver)
                              ├─► publish_context (job, every 5 min) ─► Lakebase context features
                              └─► etf_gold (SDP, scheduled, rolling window): prices × facts as known / corrected
                                    (Iceberg-readable, for analytics and audit)
                         Unity Catalog governance: entitlements as rows, row filters, governed views
```

- **Hot path (`etf_hot`)**: two validated Kafka views feed one ForEachBatch sink. Per micro-batch it applies the facts
  as known at each price's arrival, computes features, scores on one Model Serving endpoint, applies rules and
  suppression, writes alert state and an outbox in one Lakebase transaction, publishes to Kafka, then adds SHAP reason
  codes. Target: alert published under 10 s after the price arrives.
- **Durable path (`etf_history`)**: Bronze to validated Silver, a bitemporal facts table (business time and system
  time), dead-letter queues with reason codes, completeness checks against producer control totals, and the alert
  history.
- **Corrections (`etf_reconcile`)**: for windows whose data is complete, re-runs the hot path's code on the facts as
  known and as corrected, reading Silver directly, and publishes the differences as labeled replay events through the
  same outbox. Idempotent: a rerun publishes nothing new.
- **Gold (`etf_gold`)**: every price joined to the facts as known and as currently believed. REPLACE WHERE tables
  refreshed on a schedule, recomputing only a rolling window of recent prices; readable from Iceberg engines.
- **Governance**: personas and entitlements as data, policy functions, governed views; base tables are not granted.

## Quick start

See [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md) for the full steps. In short:

```bash
OWNER=<you> RG=<rg> NS=<namespace> LOC=<region> src/synthetic/create_infra.sh      # Event Hubs (or use your Kafka)
# secret scope + Lakebase project + DDL + Lakebase CDF + catalog: see docs/DEPLOYMENT.md
databricks bundle deploy --profile <p> --var warehouse_id=<id> --var eh_bootstrap=<namespace>.servicebus.windows.net:9093
databricks bundle run etf_history_load --profile <p> ...     # synthetic 12-month facts history (optional)
databricks bundle run etf_train --profile <p> ...            # train + register the model (synthetic data)
databricks bundle run etf_endpoint --profile <p> ...         # Model Serving endpoint
databricks bundle run etf_session --profile <p> ...          # one benchmark session on the synthetic feed
databricks bundle run etf_governance --profile <p> ...       # Unity Catalog governance
```

## Documentation

| Doc | What's in it |
|---|---|
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | How each component works and why |
| [docs/DATA_MODEL.md](docs/DATA_MODEL.md) | Kafka messages, Delta tables, Lakebase tables, alert and replay events |
| [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md) | Infrastructure and first deployment, step by step |
| [docs/OPERATIONS.md](docs/OPERATIONS.md) | Running it day to day: start/stop, schedules, monitoring, cost, teardown |
| [docs/CUSTOMIZATION.md](docs/CUSTOMIZATION.md) | Plugging in real feeds, rules, models and personas |
| [docs/DESIGN_NOTES.md](docs/DESIGN_NOTES.md) | Key design choices and the alternatives considered |
| [docs/BENCHMARK.md](docs/BENCHMARK.md) | The synthetic benchmark and measured results |

## Repository layout

```
databricks.yml              bundle variables (every environment-specific name) and the dev target
resources/                  pipelines (etf_hot, etf_history, etf_gold), jobs, the landing volume
src/framework/              core logic shared by the pipelines and jobs: validation, as-of facts, features, decisions,
                            scoring client, model (pyfunc), hot-path sink, publisher, Lakebase client, enrichment,
                            context features, reconcile core
src/pipelines/              etf_hot.py, etf_history.py, etf_gold.py (Lakeflow Spark Declarative Pipelines)
src/jobs/                   reconcile, publish_context, gold_refresh, train_model, deploy_endpoint,
                            corrections_impact, pipeline_control
src/setup/lakebase_ddl.sql  Lakebase schemas and tables (state, outbox, rules, telemetry)
src/governance/             Unity Catalog governance SQL
src/synthetic/              synthetic market and benchmark harness (simulator, producer, history generator,
                            fault injection, session helpers, Event Hubs script, harness DDL)
tools/                      benchmark reports, trace notebook, governance check, dashboard builder
tests/                      unit tests (stale-quote rule, enrichment, context features)
```
