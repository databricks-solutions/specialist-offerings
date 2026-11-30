# h2mi: HDFS / Hive Metastore -> Unity Catalog managed Iceberg

`h2mi` migrates an on-prem Hadoop estate (HDFS + Hive Metastore, holding Hive tables and OSS Iceberg tables) into
Databricks Unity Catalog **managed Iceberg**: a one-time historical load, then incremental sync per table until cutover.
It runs on-prem as a PySpark application (`spark-submit` on YARN), talks to Databricks over outbound HTTPS only
(Iceberg REST catalog + SQL Statement API), and keeps its own state in append-only Iceberg tables.

| Document | What it is |
|---|---|
| [`docs/requirements.md`](docs/requirements.md) | the requirement set, area-prefixed IDs (`SCP`, `ARC`, `INC`, `VAL`, ...), lab evidence, test backlog |
| [`docs/technical_design.md`](docs/technical_design.md) | the design: decisions D1-D12, components, state model, sync modes, validation tiers, risks |
| [`docs/process_flow.md`](docs/process_flow.md) | mermaid views: table lifecycle, one sync cycle, apply-method ladder, cycle states, reconciliation, what crosses the network |
| [`docs/runbook.md`](docs/runbook.md) | install, configure, onboard a table, run, read the dashboard, recover from every FAILED / BLOCKED cause |
| [`docs/implementation_plan.md`](docs/implementation_plan.md) | work packages WP1-WP10 with IDs closed, acceptance tests, estimates, two-engineer schedule, milestones M1-M4, the customer decisions needed |

## Status: Phase 1 code complete, WP1 – WP9 (v0.1.0.dev0)

The repository holds the design, the package laid out as design §4.1, and the modules below. Placeholders cite the
design section in their docstring. Progress per work package: [`docs/implementation_plan.md`](docs/implementation_plan.md) §1.

| Area | State | Module |
|---|---|---|
| Config model + loader (env.yaml / table.yaml, precedence, `config_hash`, layout rules, namespace collisions) | implemented, tested | `h2mi.config` |
| Secret references (`vault:` stub, `aws-sm:`, `env:`, `dbx-profile:`) | implemented, tested | `h2mi.secrets` |
| Type map, column classification, SerDe families, table scan verdict | implemented, tested (lab-validated rules) | `h2mi.scanner` |
| **Inventory**: raw HMS client over py4j (D4), paged + throttled partition listing (OPS-11), HDFS fingerprints, Iceberg metadata (delete files, specs, snapshots, ranges) | implemented, unit + local-Spark integration tested (Iceberg part needs a local jar) | `h2mi.inventory` |
| **Bridges**: Hive-side scripts for LTZ / INTERVAL / UNION / VOID (TYP-08, DT-03, DT-04) | implemented, tested | `h2mi.scanner.bridges` |
| DDL generation: target (CLUSTER BY / PARTITIONED BY, MoR props, retention), staging, grants, owner, tags, deny-list | implemented, tested | `h2mi.ddl.generate` |
| **DDL diff + spec guard** (CREATE / NO-OP / ALTER-ADDITIVE / DRIFT; DDL-16) and **apply** with the `ddl_events` manifest (DDL-12) | implemented, tested against a fake Statement API; 🔵 live run on a UC sandbox | `h2mi.ddl.diff`, `h2mi.ddl.apply` |
| Planner: mode table, method choice, batch packing, download estimate + executor routing | implemented, tested | `h2mi.planner` |
| **Engine `onprem-push`** + **iceberg-append** (range split, historical S0 slices) + **hive-partition** (HWM, late data by fingerprint, file-delta append, partition / table replace, backfill, drops), tagged commits found by tag; wave plan | implemented, unit + local-Spark integration tested (local Iceberg catalog standing in for MI) | `h2mi.engines.onprem_push`, `h2mi.sync`, `h2mi.planner.waves` |
| Spark conf: mandatory settings, UC / HMS catalogs, runtime credential injection | implemented, tested | `h2mi.spark.session` |
| Canonical row encoding, fingerprints, commit tags, Statement API wrapper | implemented, partly tested | `h2mi.validate.canonical`, `h2mi.audit.tagging`, `h2mi.dbx` |
| CLI: `version`, `config check`, `inventory`, `scan`, `bridge`, `ddl plan`, `ddl apply` | implemented, tested | `h2mi.cli` |
| **State store** `h2mi_ctl`: event schemas, HDFS spool + one append per table per run, crash replay (exactly once), derived cycle state / watermark / restore point, partition state for hive-partition; **leases** (atomic create, setTimes heartbeat, stale takeover, fence); **UC mirror** (idempotent, never fails a cycle); control-table maintenance; run context | implemented, unit + local-Spark integration tested; 🔵 L-8 / L-9 on the rig | `h2mi.state`, `h2mi.audit.run_context` |
| **MERGE modes**: iceberg-upsert (changelog → net per key), iceberg-mor (touched partitions → keyed / keyless snapshot-diff), Hive bucketed hash-diff; tagged staging, upsert / row-value replace / slice replace statements (same SQL on DBSQL and on-prem), executor routing from `<tgt>.files` metadata, reconcile re-MERGE | implemented, unit + local-Spark integration tested (on-prem executor standing in for the warehouse); 🔵 Statement-API run, L-13 / L-15 on the rig | `h2mi.sync.staging`, `h2mi.sync.iceberg_upsert`, `h2mi.sync.iceberg_mor`, `h2mi.sync.hash_diff`, `h2mi.planner.executor` |
| **Validation**: one-pass source fingerprint (`observe`), tier M from commit metadata (gates VALIDATED), L2 scoped to the commit's files / changed keys / scope (VERIFIED), L2-full per partition, drill-down to buckets and keys, rotating L2 sample; **restore** to the last VERIFIED cycle (RESTORE via the Statement API, voids later cycles) | implemented, unit + local-Spark integration tested; 🔵 L-3 (hash equality OSS Spark vs DBSQL) on a UC sandbox | `h2mi.validate`, `h2mi.dbx.restore` |
| **Cycle engine + CLI**: `load`, `sync`, `backfill`, `reconcile`, `validate`, `restore`, `status`, `mirror`, `state maintain`, `doctor`; reconcile from durable state (kill-anywhere safe), spec guard + additive drift ALTER, historical resume per slice, staging cleared after VALIDATED, one JSON result per run, `--dry-run` previews | implemented; chaos-tested on local Spark (kill at every transition); 🔵 the live wiring (`runtime.open_table`) on the rig | `h2mi.sync.cycle`, `h2mi.runtime`, `h2mi.doctor`, `h2mi.cli` |
| **Observability**: dashboard + SQL alert queries on the mirror, `v_audit_attribution`, `h2mi mirror --create`; **[runbook](docs/runbook.md)** | implemented; queries run on Spark over mirror-shaped tables; 🔵 dashboard build + alerts on the workspace, L-4 | `h2mi.audit.views` |
| **Packaging**: `h2mi submit` (spark-submit line per profile: queue, Kerberos, pinned Iceberg packages, mandatory conf, no secrets), `deploy/package.sh` (wheel + conda-pack env + driver), `make package` | implemented; wheel built and smoke-tested in a fresh venv; 🔵 conda-pack + submit on the rig | `h2mi.deploy`, `deploy/` |
| `vault:` provider (the customer's secret store, Q-?), phase 2 (`cloud-landing`, `add_files`, jobs) | **placeholders** (awaiting the customer decision; phase 2 is sized, not scheduled) | see docstrings |

## Quickstart

```bash
make setup && source .venv/bin/activate          # venv, dev + spark + aws extras, pre-commit hooks
make check                                       # ruff, writer lint, unit tests, secret scan
h2mi version
h2mi config check --env conf/examples/env.yaml --table conf/examples/tables/*.yaml
h2mi ddl plan --env conf/examples/env.yaml --table conf/examples/tables/payments.txn_daily.yaml \
     --columns "txn_id:bigint,account_id:bigint,amount:decimal(14,2),qty:tinyint,txn_date:string"
```

On the edge node (Spark + HMS + HDFS), then against the workspace (Statement API as `ddl-admin`):

```bash
h2mi inventory --env <env.yaml> --db <hive_db> --out out/inventory         # read-only; per-partition fingerprints too
h2mi scan      --env <env.yaml> --table <tables/*.yaml> --inventory out/inventory     # exit 4 on REDESIGN / BLOCK
h2mi bridge    --env <env.yaml> --table <table.yaml> --inventory out/inventory        # Hive scripts for barrier types
h2mi ddl plan  --env <env.yaml> --table <tables/*.yaml> --inventory out/inventory --out out/ddl   # diff, dry-run
h2mi ddl apply --env <env.yaml> --table <tables/*.yaml> --inventory out/inventory     # DRIFT is refused (exit 4)
h2mi ddl apply --env <env.yaml> --table <table.yaml> --from-source                    # INC-13 change-pipeline hook
h2mi doctor    --env <env.yaml> --table <tables/*.yaml>                               # preflight before first use
h2mi load      --env <env.yaml> --table <table.yaml>                                  # historical (resumable)
h2mi sync      --env <env.yaml> --table <tables/*.yaml> [--dry-run]                   # the scheduled command
h2mi validate  --env <env.yaml> --table <tables/*.yaml>                               # asynchronous scoped L2
h2mi status    --env <env.yaml> --table <tables/*.yaml>
```

`conf/examples/` shows both layers of configuration (design §6). Copy them, replace the `<placeholders>`, and keep
secrets as references. Real `env.yaml` files are git-ignored except the examples.

## Layout

```
docs/               requirements + technical design (canonical copies)
conf/examples/      env.yaml, tables/*.yaml
src/h2mi/           the package (design §4.1): cli, config, secrets, spark, inventory, scanner, ddl, planner,
                    engines, sync, validate, state, audit, dbx, util
bridges/            Hive-side UDF for UNIONTYPE bridges (java source + build script)
scripts/            scan_secrets.sh, lint_no_v1_overwrite.py
tests/              unit (CI), integration (nightly, local Spark), live (opt-in, UC sandbox), bench
```

## Rules that are enforced
- Secret **references only** in configuration (`h2mi.config` rejects values), resolved at runtime (SEC-02).
- Writers use **DataFrameWriterV2 or SQL**; the V1 overwrite path is rejected by lint and CI (D12 / ARC-09).
- Exactly one of `cluster_by` / `partitioned_by`; `cluster_by` requires keys and leads with the locality column (DDL-15, INC-17).
- Prohibited / locked table properties are refused at DDL generation (DDL-06).
- `scripts/scan_secrets.sh` keeps keys, tokens and environment identifiers out of the tree.

## Lab evidence
Every ✅ in the docs comes from a hands-on test on an internal lab rig (EC2 simulation of HDFS + YARN + Hive 3.1.3,
Spark 4.1 / 3.5, Iceberg 1.11 / 1.12, writing to a Unity Catalog sandbox). The results are summarized in
[`docs/requirements.md` Appendix C](docs/requirements.md#appendix-c--lab-evidence); the probe scripts are not part of this
project. `tests/live` can be pointed at such a rig or at a real cluster.

## Owners
- Primary: akshay.amin@databricks.com
- Secondary: TBD

## License
Provided under the Databricks License (see the repository's `LICENSE.md`). Third-party libraries: pydantic (MIT),
PyYAML (MIT), databricks-sdk (Apache-2.0), pyspark (Apache-2.0), boto3 (Apache-2.0).
