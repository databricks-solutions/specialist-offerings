# Deployment

These steps deploy everything into one Databricks workspace (Azure; Unity Catalog, serverless, Lakebase and Model
Serving enabled) with Azure Event Hubs as Kafka. Every name below is a bundle variable (`databricks.yml`), so change
any of them with `--var name=value`.

## Prerequisites

- **Databricks CLI** v0.294 or later, logged in to the workspace (`databricks auth login --host <url> --profile <p>`).
  Pass `--profile <p>` to every command below.
- **Azure CLI** logged in to the subscription for Event Hubs (or an existing Kafka; see CUSTOMIZATION.md).
- **`psql`** to apply the Lakebase DDL.
- **Python 3.11+ with `databricks-sdk` ≥ 0.81** for the local tools (`tools/governance_check.py`, `tools/reports/run_report.py`), and `pyspark` + `pytest` for the unit tests.
- **A SQL warehouse ID**, used for the governance SQL task (`--var warehouse_id=<id>`).
- **Permissions:** create a catalog or use one you own; create a Lakebase project, a secret scope, a Model Serving
  endpoint, pipelines and jobs.
- **The catalog must not use Default Storage:** Lakebase CDF, which copies Lakebase telemetry to Delta, does not
  support destination catalogs on it. Use a catalog with a managed storage location (or the metastore root).

## 1. Kafka: Azure Event Hubs

```bash
OWNER=<your email> RG=<resource group> NS=<namespace> LOC=<workspace region> REMOVE_AFTER=<YYYY-MM-DD> \
  src/synthetic/create_infra.sh
```

The script creates:
- the namespace (Standard, 2 TU);
- hubs `etf-prices` (8 partitions), `etf-facts` (4) and `etf-alerts` (4);
- shared-access rules `etf-pipeline` (Listen + Send) and `etf-producer` (Send).

The pipelines connect to `<NS>.servicebus.windows.net:9093`, so pass it to every bundle command as
`--var eh_bootstrap=<NS>.servicebus.windows.net:9093`.

## 2. Secret scope

```bash
databricks secrets create-scope etf-surveillance
for pair in etf-pipeline:eh-etf-pipeline etf-producer:eh-etf-producer; do
  az eventhubs namespace authorization-rule keys list -g <RG> --namespace-name <NS> --name ${pair%%:*} \
     --query primaryConnectionString -o tsv | tr -d '\n' | databricks secrets put-secret etf-surveillance ${pair##*:}
done
```

The secrets are piped straight from Azure and never printed. The pipelines and the reconcile job read
`eh-etf-pipeline`; the synthetic producer reads `eh-etf-producer`.

## 3. Catalog and schema

```sql
CREATE CATALOG IF NOT EXISTS etf_surveillance;      -- or MANAGED LOCATION '<path>' if the metastore has no root
CREATE SCHEMA IF NOT EXISTS etf_surveillance.etf;
```

The governance SQL and the report SQL spell out `etf_surveillance`. If you use another catalog name, replace it in
`src/governance/governance.sql` and `tools/reports/*.sql`.

## 4. Lakebase

```bash
databricks postgres create-project etf-surveillance --json '{"spec": {"display_name": "etf-surveillance"}}'
EP=projects/etf-surveillance/branches/production/endpoints/primary
HOST=$(databricks postgres get-endpoint $EP -o json | python3 -c "import json,sys;print(json.load(sys.stdin)['status']['hosts']['host'])")
export PGPASSWORD=$(databricks postgres generate-database-credential $EP -o json | python3 -c "import json,sys;print(json.load(sys.stdin)['token'])")
U=$(databricks current-user me -o json | python3 -c "import json,sys;print(json.load(sys.stdin)['userName'])")
psql "host=$HOST user=$U dbname=databricks_postgres sslmode=require" -v ON_ERROR_STOP=1 -f src/setup/lakebase_ddl.sql
psql "host=$HOST user=$U dbname=databricks_postgres sslmode=require" -v ON_ERROR_STOP=1 -f src/synthetic/lakebase_harness_ddl.sql   # harness only
```

- The project starts at 1 CU with scale-to-zero. Size it in the Lakebase UI or with `update-endpoint` for real
  volumes.
- `lakebase_ddl.sql` creates schemas `etf`, `etf_ops` and `etf_telemetry`, the tables, and rules version 1.

**Lakebase change data feed (CDF)** (telemetry to Delta):

```bash
databricks postgres create-cdf-config projects/etf-surveillance/branches/production/databases/databricks-postgres \
  etf_surveillance etf etf_telemetry --cdf-config-id etf_telemetry
```

Within a minute `lb_etf_inference_log_history` and `lb_etf_batch_log_history` appear in `etf_surveillance.etf`.

## 5. Deploy the bundle

```bash
databricks bundle deploy --var warehouse_id=<id> --var eh_bootstrap=<NS>.servicebus.windows.net:9093
```

This creates:
- **Pipelines:** `etf_hot`, `etf_history` and `etf_gold`. The first two are continuous, but deploying doesn't start
  them.
- **Jobs:** `etf_train`, `etf_endpoint`, `etf_session`, `etf_history_load`, `etf_reconcile`, `etf_operations`,
  `etf_gold_refresh`, `etf_corrections_impact` and `etf_governance`.
- **The landing volume.**

Add the same `--var` flags to every `databricks bundle run` below (or put them in a target in `databricks.yml`).

## 6. Model and endpoint

```bash
databricks bundle run etf_train          # trains on simulated data, registers <catalog>.etf.etf_alert_model @champion,
                                          # calibrates the anomaly threshold (rules version 2), writes etf_master
databricks bundle run etf_endpoint --params action=up,scale_to_zero=false
```

- The endpoint serves `@champion` on CPU (Small), with an inference table.
- `scale_to_zero=true` saves cost between sessions, but the first request after idle is slow.
- To use your own model, see CUSTOMIZATION.md.

## 7. First run (synthetic benchmark)

```bash
databricks bundle run etf_history_load   # optional: 12 months of synthetic facts history into the landing volume
databricks bundle run etf_session --params duration_min=15,seed=7,gap_at_min=12,gap_s=60
```

`etf_session` runs the whole cycle:
1. starts both continuous pipelines;
2. resets hot-path state and schedules a 60-second hot-path gap;
3. runs the synthetic feed, the context publisher and reconcile in parallel;
4. stops the pipelines;
5. refreshes `etf_gold`;
6. runs the reports in `tools/reports`.

The reports print JSON in the last task's output. See BENCHMARK.md for what they measure.

## 8. Governance

```bash
databricks bundle run etf_governance
python3 tools/governance_check.py --profile <p> --warehouse_id <id> --sp_name <a service principal with no other access>
```

`etf_governance` must run after the tables exist (after the first `etf_session`). It creates:
- the `surveillance` schema;
- the entitlement tables, with the deploying user entitled as engineer;
- the policy functions, governed views and tags.

`governance_check.py` writes `governance_check.md`: a persona matrix and a non-admin test, which leaves the service
principal deactivated.

## 9. Going live (real feeds)

1. Point the hot path at your topics and schemas (CUSTOMIZATION.md).
2. Deploy with `--var fault_injection=false`.
3. Start `etf_hot`, then `etf_history`.
4. Unpause the continuous `etf_operations` job (`--var operations_pause=UNPAUSED`, then deploy). It runs
   `etf_reconcile` every `reconcile_every_s` and `publish_context` every 5 minutes.
5. Unpause `etf_gold_refresh` (`--var gold_refresh_pause=UNPAUSED`) on the schedule you want.
