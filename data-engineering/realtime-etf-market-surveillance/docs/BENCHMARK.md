# Benchmark

The synthetic harness runs the whole system end to end and measures it against planted ground truth. Every number
below was measured in one benchmark session on Azure Databricks (serverless pipelines and jobs, Lakebase at 1 CU,
Model Serving CPU Small, Azure Event Hubs Standard with 2 throughput units). All data is synthetic.

## The session

`etf_session` with `duration_min=15, seed=7, burst_multiplier=4, gap_at_min=12, gap_s=60, reconcile_every_s=60`:

- **Market:** 50 ETFs on 3 venues plus an index. About 250,000 records in 15 minutes: quotes, trades, index ticks,
  iNAV every 15 s, NAV every 5 minutes. Bursts run at 4× the base rate for 60 s every 10 minutes.
- **Planted market anomalies:** premium dislocations, crossed markets, spread blow-outs, stale venues and fat-finger
  trades.
- **Planted reference-data faults:**
  - bad iNAVs, restated 20–60 s later;
  - iNAVs delivered 20–60 s late;
  - 0.3% invalid records.
- **A 60-second hot-path gap** at minute 12: the hot path consumes prices without evaluating them, as in an outage.
- **12 months of facts history** (5.1 million versions in 13 monthly files) loaded beforehand by `etf_history_load`.

The reports are in `tools/reports/*.sql`. `etf_session` runs them as its last task and prints each result as JSON.

## Results

### Hot path: price arrival → alert published (Kafka broker timestamps)

| | Count | p50 | p95 | p99 | Under 10 s |
|---|---|---|---|---|---|
| Raised alerts, bursts | 12 | 1.86 s | 2.55 s | 2.55 s | 100% |
| Raised alerts, steady | 88 | 2.00 s | 2.54 s | 2.84 s | 100% |
| Every scored price, bursts | 61,741 | 2.31 s | | 3.04 s | 100% |
| Every scored price, steady | 139,240 | 2.15 s | | 8.98 s | 99.1% |

Where the time goes for a raised alert (p50 1.95 s):

| Step | Time (p50) |
|---|---|
| Waiting for the micro-batch to close | 0.35 s |
| Spark work until the sink starts | 0.77 s |
| Converting the batch to pandas | 0.69 s |
| Fact versions (Lakebase) | 35 ms |
| Features | 5 ms |
| Scoring on Model Serving | 64 ms (p99 100 ms) |
| Decision and state transaction | 27 ms |
| Publish | 20 ms |

- **SHAP explanations:** 100 of 100 raised alerts explained (p50 91 ms on the same endpoint), with no failures.
- **Throughput:** 824 micro-batches, average 303 prices per batch and up to 2,392.

### Detection vs planted ground truth

| Anomaly | Planted | Detected | Rules only |
|---|---|---|---|
| Premium dislocation | 15 | 14 | 10 |
| Crossed market | 4 | 4 | 4 |
| Spread blow-out | 7 | 7 | 7 |
| Fat-finger trade | 12 | 11 | 10 |
| Stale venue | 11 | 10 | 10 |
| **All** | **49** | **46 (93.9%)** | **41 (83.7%)** |

| Alert type | Raised | True | Raised on a bad iNAV (later retracted) | Other |
|---|---|---|---|---|
| `MODEL_ANOMALY` | 37 | 25 | 7 | 5 |
| `PREMIUM_DISLOCATION` | 30 | 23 | 7 | 0 |
| `CROSSED_MARKET`, `SPREAD_BLOWOUT`, `FAT_FINGER`, `STALE_QUOTE` | 4, 7, 10, 12 | All | 0 | 0 |

The stale-quote rule raised no alerts from the 60-second gap.

### Corrections (`etf_reconcile`, every 60 s, reading Silver)

| | Result |
|---|---|
| Alerts raised on a bad iNAV | 14 |
| → retracted after the restatement | 10 |
| → kept: a genuine planted anomaly in the same alert bucket (1 updated) | 4 |
| → not retracted, unexplained | 0 |
| Restatement → retraction on Kafka | p50 639 s (fact arrival to replay event) |
| Gap recovery | 4 alerts raised, 1 updated, across 50 windows (35,836 never-evaluated prices) |
| Recovery alerts raised on a since-restated iNAV | 0 |
| Late-delivered iNAVs (11 windows) | No alert changed |
| Rerun of reconcile | 0 new windows, nothing published |

**What makes up correction latency:**
- the window's completeness lag (180 s after the window's end);
- up to one pass interval;
- the pass itself: a little over 2 minutes with nothing to correct, and about 4.5 minutes when it re-scores affected ETFs
  on Model Serving here. The pass duration, not the 60-second interval, dominates.

In the session job, gap recoveries are published by the final pass after the feed ends, which is why their measured
latency (about 20 minutes) includes the end of the session. In continuous operation (`etf_operations`) they're
published by the next pass after their window is complete.

### Delivery, completeness and correctness

| Check | Result |
|---|---|
| Messages on `etf-alerts` = distinct event IDs | 840 = 840 (all sessions on the topic); no alert raised twice |
| Prices scored more than once | 0 |
| Live run completeness | `RECONCILED`: 253,422 landed of 253,422 sent; 796 rejected of 796 invalid |
| History file completeness | 13 of 13 files `RECONCILED` |
| Facts used by the hot path vs the bitemporal recompute (`gold_enriched_events`) | 212,738 of 212,738 scored prices (100%) |
| History as-of audit | 533 of 533 bad-iNAV restatements, 12 of 12 NAV restatements, 1,356 of 1,356 late iNAVs found and placed correctly on both timelines |

### Telemetry and Gold

| | Result |
|---|---|
| Inference rows: Lakebase → Delta (Lakebase CDF) | 212,738 of 212,738; sync lag in bursts and steady state p50 0.01 s, p99 5.45 s |
| Telemetry failures | 0 |
| `etf_gold` refresh (both REPLACE WHERE tables, one update) | 96 s: 248,574 rows rewritten in the 2 h as-known window and 995,482 in the 48 h corrected window. The cost model chose to recompute each window rather than refresh it incrementally |
| `etf_gold` rows outside the window | Kept: the as-known table holds 497,148 rows, including 248,574 from before its window |
| One-range backfill (predicate override, 5 minutes of the corrected table) | Rewrote exactly that range: 94,462 rows, count unchanged |
| Context features from `publish_context` vs the same window computed independently in SQL | Identical for all 50 ETFs |

### Governance (`tools/governance_check.py`)

| Persona | Alerts visible | ETFs |
|---|---|---|
| engineer, auditor | all | ETF001–ETF049 |
| desk_trader, DESK_A | own desk only | ETF001–ETF025 |
| desk_trader, DESK_B | own desk only | ETF026–ETF049 |
| no entitlement | none | none |

- **Non-admin test:** a service principal with read access to the governed views only saw exactly its persona's
  rows. Its reads of the base Gold and Silver tables failed with `PERMISSION_DENIED`.
- **Clean-up:** every grant was revoked and verified afterwards.

## Running it yourself

```bash
databricks bundle run etf_session --params duration_min=15,seed=7,gap_at_min=12,gap_s=60,reconcile_every_s=60
python3 tools/reports/run_report.py tools/reports/latency.sql --profile <p>      # any report, on demand
python3 tools/governance_check.py --profile <p> --warehouse_id <id> --sp_name <service principal>
```

Results vary a little from run to run with micro-batch timing and how windows fall into reconcile passes. The seed
fixes the planted anomalies and faults.
