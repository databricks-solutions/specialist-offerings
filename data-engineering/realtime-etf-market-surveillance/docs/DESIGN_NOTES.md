# Design notes

The main choices, why they were made, and what they cost.

## 1. Two paths: a hot path for alerts, a durable path for the record
**Choice.**
- Alerts come from a ForEachBatch sink on a 1-second-trigger pipeline that keeps its working state in Lakebase.
- The complete record (Bronze, bitemporal Silver, alert history) is built separately on a 1-minute trigger.

**Why.** Alerting under 10 seconds and an auditable, replayable history pull in different directions. Keeping them
apart means a slow query or a backfill on the record never delays an alert.

**Cost.** Two copies of the validation and as-of logic would drift, so both paths use one shared package
(`src/framework`) instead.

## 2. State in Lakebase, delivery through an outbox
**Choice.** Feature state, alert state and the alert events are written in one Postgres transaction, then published
to Kafka and marked published.

**Why.**
- A failed or retried micro-batch can't raise an alert twice or lose one.
- Event IDs are deterministic, so the worst case is re-sending the same event ID.
- Point reads and writes per key are what Postgres is good at.

## 3. Facts as known at arrival, kept bitemporally
**Choice.**
- The hot path scores each price on the facts it could have known when the price arrived (fact arrival ≤ price
  arrival).
- The durable path keeps every fact version on two timelines (business time and system time).

**Why.** An alert must be explainable from what was known at the time, and correctable when the reference data
changes. Both questions are answered from the same bitemporal record.

**Consequence.** Only datasets that need the bitemporal data read `silver_etf_facts`, which keeps its consumers few
and purposeful.

## 4. Corrections are labeled replay events, not edits
**Choice.** A restatement, a late fact or a gap in evaluation produces `raised`, `updated` or `retracted` events with
the original `alert_id`, a `replay_id`, the reason and the old and new facts. Originals are never modified.

**Why.**
- Downstream consumers (case management, surveillance tools) see one ordered stream.
- What the desk saw at the time stays on record.
- Replays are idempotent, and their manifest (`etf_replay_runs`) shows what each correction changed.

## 5. Reconcile reads Silver directly, with the hot path's own code
**Choice.** `etf_reconcile` joins prices to facts from Silver, bounded to the affected ETFs and time range, and
re-runs the same feature, scoring and rule code with the original model and rule versions.

**Why.**
- Corrections don't wait for a Gold refresh.
- Using the hot path's code, not a re-implementation, means a replay differs from the original only because the
  facts differ.

**Cost.** Each pass reads Silver for the affected ETFs. Facts are bounded by business validity, so long-lived facts
still apply.

## 6. Gold enrichment off the critical path
**Choice.** The as-known and as-corrected enrichment tables are in their own scheduled pipeline (`etf_gold`), as
REPLACE WHERE tables that refresh only a rolling window of recently landed prices.

**Why.**
- They are for analytics, Iceberg readers and audits, not for alerting or corrections, so they don't need to be
  minute-fresh.
- Their rows only change for recent prices: an as-known row is final once its facts have landed (minutes), and
  corrections are reconciled within 24 hours. Refreshing only that window (incrementally when the cost model favors
  it) keeps each refresh's cost flat as history grows, where a materialized view recomputing in full would process the
  whole history.
- The as-known table stays an independent recompute from the bitemporal record, so it can check what the hot path
  logged.
- The window is on landing time, not the Kafka timestamp, and the refresh job catches up from each table's last
  recorded coverage. So an outage anywhere, upstream or in Gold itself, delays Gold but doesn't leave gaps. A predicate
  that referred to the table's own contents would be simpler, but REPLACE WHERE predicates can't contain subqueries,
  so the catch-up is a one-time predicate override issued by the job. Coverage comes from the job's own log rather
  than the newest landing time in the table: an update outside the job can load newer rows without the older ones,
  and the newest row would then hide that hole.

**Cost.** A late correction to data older than the window doesn't reach Gold by itself; it's a one-time backfill
(OPERATIONS.md). That matches the reconcile horizon: older corrections are a retrospective review anyway.

## 7. Context features from a bounded read
**Choice.** The 30-minute volatility and volume features are computed by the publisher job from the last 30 minutes
of Silver prices, then written to Lakebase.

**Why.** A materialized view of "the last 30 minutes" has to scan the whole table on every refresh. A bounded read
costs the same however much history accumulates.

## 8. One Model Serving endpoint, with an `explain` parameter
**Choice.** The same endpoint returns scores (`explain=false`, every batch) and SHAP reason codes (`explain=true`,
only for newly raised alerts, after the raised event is published).

**Why.**
- One deployment and one version to track.
- Explanations never delay the alert.
- An explain-pending flag, cleared in the same transaction that writes the explanation, means a retry still
  produces it.
- If scoring fails, the hot path falls back to rules only and flags the events.

**Alternative: explanations in the original alert.** In the benchmark, an `explain=true` call took about 100 ms
(p50 86 ms) for the handful of newly raised alerts in a batch. That is small next to the roughly 2-second
price-to-alert latency, so the SHAP reason codes could also be computed before publishing and carried in the `raised`
event itself:
- consumers get the explanation with the alert, with no follow-up `updated` event;
- the price is an extra call on the alert's critical path, so an explain failure or a slow call delays or blocks the
  alert unless it falls back to publishing without reasons.

Keeping the explanation as a separate call after the alert makes sense when explanations become more elaborate. For
example, a longer SHAP background set, explanations across several models, or a narrative written by an LLM from the
reason codes and the facts. Those can take seconds, and they shouldn't hold up the alert. The current design supports
both: moving the call before publish is a change to the hot-path steps (`framework/hot_sink.py`, steps 5 and 6), not to
the model or the endpoint.

## 9. Validation that never drops data silently
**Choice.**
- One warn-only expectation per validation code, so every reason is counted in pipeline metrics.
- Failing records go to DLQs with their codes and Kafka coordinates.
- A completeness check compares control totals with what landed and what was rejected.

**Why.** For surveillance, a missing record is a finding. Every record is either in Silver or in a DLQ with a
reason, and the totals prove it.

## 10. A stale-quote rule that knows what it observed
**Choice.** A venue is reported stale only if another venue has been observed without a break since before its last
quote.

**Why.** After an outage or restart of the hot path, every venue's last quote looks old, but that silence wasn't
observed, so it must not be reported as staleness. The benchmark session includes a 60-second hot-path gap, and the
rule still raises stale-quote alerts only for genuinely stale venues (BENCHMARK.md).

## 11. Governance as data
**Choice.**
- Personas and coverage are rows in an entitlements table, read by policy functions.
- Consumers query governed views.
- Base tables are granted to no one.

**Why.**
- Access changes are data changes, which are reviewable and need no redeploy.
- Pipelines always see all the data, so policies can't change what they compute.
