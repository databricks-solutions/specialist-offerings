# h2mi — Runbook

Operating h2mi day to day: install, configure, onboard a table, run it on a schedule, read the dashboard, and recover
from every FAILED / BLOCKED cause. The design is [`technical_design.md`](technical_design.md); requirement IDs are in
brackets. Every value shown as `<placeholder>` comes from your `env.yaml`.

## 1. Install (edge node with Spark, HDFS and HMS clients)

1. `deploy/package.sh` (on Linux x86_64) builds the wheel, the conda-pack environment, its lock file and the driver
   script. Unpack the environment on the edge node (the **driver** runs there: YARN client mode) and keep the archive
   for the executors (`--archives`). `h2mi submit --env E <command>` prints the `spark-submit` line: the Iceberg
   runtime (>= 1.11, never 1.8.x [VER-01]) and `iceberg-aws-bundle` from `--packages`, or from `runtime.jars` on an
   offline cluster [VER-05].
2. Kerberos: run under the migration service principal (`--principal` / `--keytab`); h2mi uses the driver's UGI for HMS
   and HDFS [SEC-08].
3. Secrets: put the `ddl-admin` and per-domain `sync` service-principal secrets in the secret store; `env.yaml` holds
   **references** only (`vault:` / `aws-sm:` / `env:`) [SEC-02].
4. Network: outbound 443 from the driver **and the executors** to the workspace host and the region's S3 endpoints;
   the egress IP on the workspace IP access list (or front-end PrivateLink) [SEC-05].
5. Workspace (once, by an admin): the UC catalog and schemas with Predictive Optimization on [DDL-10]; `CAN USE` on
   the migration SQL warehouse for every sync SP [SEC-10] (a workspace permission, not a SQL grant).
6. Preflight, in two passes: `h2mi doctor --env <env.yaml> --no-spark` (DNS, TLS, tokens, warehouse) before anything
   else, and `h2mi doctor --env <env.yaml> --table <tables/*.yaml>` after `h2mi ddl apply` (loadTable and vended
   credentials need the targets to exist). Every check must be `ok`; each failure prints a hint (IP access list,
   EXTERNAL USE SCHEMA, expired token / Iceberg version, DNS, TLS proxy, target not created yet).

### Identities and grants (DDL-08, SEC-03, SEC-10)

| Principal | Gets | Used for |
|---|---|---|
| `ddl-admin` SP | CREATE on the migration schemas, MODIFY / OWN via the owner group; for the audit view: USE CATALOG `system`, USE SCHEMA `system.access`, SELECT on `system.access.audit` | `h2mi ddl apply`, `mirror --create`, RESTORE, additive ALTERs |
| per-domain `sync` SP | USE CATALOG, USE SCHEMA + EXTERNAL USE SCHEMA, SELECT + MODIFY on its targets, their staging tables and the mirror tables (granted by `ddl apply` / `mirror --create`), `CAN USE` on the warehouse (workspace permission) | IRC writes, Statement-API MERGE / L2, mirror appends |
| readers (`databricks.readers`, table `readers`) | USE CATALOG, USE SCHEMA, SELECT on the targets (granted by `ddl apply`); USE CATALOG / USE SCHEMA / SELECT on the mirror schema for `databricks.readers` (`mirror --create`: dashboards and alerts) | consumers, dashboard owners |
| owner group | ownership of every target (never an SP) | administration |
| on-prem service principal (Kerberos) | read on the source HDFS paths and HMS databases, write on `<hdfs_root>` and the `h2mi_ctl` HMS database | inventory, reads, state, leases |

Rotate the SP secrets in the secret store on schedule; nothing else changes (SEC-03). Secrets are resolved on the edge
node (the driver), where the secret store's agent / credentials are; they are never shipped to YARN. The launch line
runs in client mode with `spark.yarn.maxAppAttempts=1`, so the scheduler sees h2mi's exit codes and JSON result
directly and YARN never re-runs a run.

## 2. Configure

- `env.yaml` (one per environment): workspace, warehouse, catalog, principals, HMS URI, state root on HDFS, naming
  rules, defaults (batch size, lookback, executor budget, `staleness_sla_hours`), retention classes, `audit` (scheduler
  run-id variable, egress IP, lease TTL). Copy [`conf/examples/env.yaml`](../conf/examples/env.yaml).
- One `tables/<db>.<table>.yaml` per table: source, domain, keys, layout (exactly one of `cluster_by` /
  `partitioned_by`), locality column, mode ceiling, tier. `h2mi config check` validates all of it and detects namespace
  collisions [DDL-11].

## 3. Onboard a table

| Step | Command | Done when |
|---|---|---|
| inventory | `h2mi inventory --env E --table <db>.<t>` | one record, no `error` |
| scan | `h2mi scan --env E --table T --inventory out/inventory` | exit 0 (exit 4 lists REDESIGN / BLOCK columns) |
| bridge (only if the scan asks) | `h2mi bridge ...`; run the script in Hive; point `source` at the copy and add the printed `column_decisions` | scan exits 0 on the copy |
| DDL | `h2mi ddl plan ... --out out/ddl` (review the files), then `h2mi ddl apply ...` | target + staging CREATEd, grants, tags, owner applied |
| mirror (once per environment) | `h2mi mirror --env E --create` | mirror tables, views and the sync SPs' grants exist (the audit view needs SELECT on `system.access.audit`; it is reported separately if missing) |
| historical load | `h2mi load --env E --table T`; re-run the same command to resume after a failure | `load` prints the last slice VALIDATED; resumes slice by slice |
| full check | `h2mi validate --env E --table T --full` after the load | `l2_full.match` (per-partition count + hash over the whole table) |

## 4. Run

Schedule `h2mi sync --env E --table <tables of a wave>` at the table's cadence [INC-14], and `h2mi validate` (the
asynchronous scoped L2) and `h2mi mirror` once or more per day; `h2mi state maintain` daily. Each run prints one JSON
result. Exit codes [OPS-01]:

| Code | Meaning | Scheduler action |
|---|---|---|
| 0 | ok | — |
| 1 | error (see the JSON `error`) | retry once, then page |
| 2 | validation mismatch after a commit (a cycle FAILED tier M or L2); closing a crashed run's unstarted / uncommitted cycle is not a 2 | page; see §6 |
| 3 | lease held by another run | retry later (normal under overlap) |
| 4 | BLOCKED (scan finding, schema drift, spec guard, FAILED commit awaiting restore) | page; see §6 |
| 5 | configuration invalid | fix the YAML |

`h2mi sync --dry-run` shows the next cycle's plan without writing anything [NFR-07]; `h2mi status` shows the latest
cycle, the watermark, pending L2 and the lease holder per table.

## 5. Dashboard and alerts (DBSQL on the mirror)

`h2mi mirror --env E --print-sql` prints the queries (`h2mi.audit.views`, with `staleness_sla_hours`) over
`<catalog>.<mirror_schema>`; build the dashboard and the SQL alerts on them. Alerts are **state** conditions (true
while the problem lasts), so an event that reaches the mirror late is still alerted.

| Tile / alert | Reads | Act when |
|---|---|---|
| freshness / `lag_over_sla` | time since the table's last SUCCEEDED `sync` / `load` / `backfill` run, for every registered table (a quiet table stays fresh; one that never succeeded is over SLA) | over SLA: look at failures, lease, cadence |
| open failures / `cycle_failed` | FAILED cycles not restored: after a commit, or the table's latest cycle | §6 |
| `blocked` / `source_snapshot_expired` | the table's latest run FAILED with `BLOCKED:` / `SourceSnapshotExpired:` | §6 |
| backlog | unfinished cycles and VALIDATED cycles awaiting L2 (restored ones excluded) | unfinished > 0 for more than one cadence |
| throughput | commits, rows and bytes uploaded per day (no-op cycles excluded) | trend breaks |
| download estimates | candidate and expected download bytes per executor [NFR-11] (an estimate: actual target reads are not measured yet, 🔵) | on-prem executor with large values |
| newest events | newest mirrored cycle / run event | older than the cadence: run `h2mi mirror` |

`v_audit_attribution` joins `system.access.audit` to the runs, as the sync SP or ddl-admin (`exact` when the request
carried the run id, else `time+ip`; one row per audit event, exact preferred; a crashed run is matched for at most
24 h) [AUD-05, AUD-09]; the creating principal needs SELECT on the system table.

## 6. Recover

Every recovery is a normal command; h2mi reconciles from durable state first on every run [OPS-06], so re-running is
always safe [NFR-04].

| Symptom (JSON `error` / alert) | Cause | Do |
|---|---|---|
| `lease_held` (exit 3) | another run owns the table | nothing; the scheduler retries. A crashed owner's lease expires after `lease_ttl_s` + grace |
| `BLOCKED: ... REDESIGN / BLOCK` | scan finding | `h2mi scan`, bridge or add the column decision |
| `BLOCKED: schema drift` | a column was dropped / retyped / renamed at the source [INC-12] | decide with the data owner: extend the typemap, or recreate the target and reload; additive columns are ALTERed automatically |
| `BLOCKED(table_replaced)` | spec guard: partitioning / clustering / format-version changed outside h2mi [DDL-16] | `RESTORE TABLE` to the version before the replace (within retention), then `h2mi sync` |
| `BLOCKED: cycle N FAILED after its commit` | tier M or L2 found a difference (exit 2 earlier) | inspect `validation_events` (drill-down sample), fix the cause, then `h2mi restore` (to the last VERIFIED cycle below the failure; if none is VERIFIED yet, run `h2mi validate` first or pick one with `--to-cycle N`); the next sync re-plans from there |
| `unverifiable: ... changed or vanished` | the source changed between a crash and its validation | `h2mi restore` (as above), then `h2mi sync` (the range is re-read) |
| `SourceSnapshotExpired` (Iceberg sources) | the watermark / S0 snapshot expired on the source [INC-11, INI-12] | extend source snapshot retention, then `h2mi load --restart --truncate-target` (voids all cycles, empties the target as ddl-admin, reloads) |
| `SourceChanged` (exit 1) | a planned file changed during the read | none: the next run re-plans |
| `UnknownCommitOutcome` (exit 1) | 5xx / timeout during a commit [OPS-04] | none: the next run reconciles by tag |
| `scanned file name(s) match no listed file` | file-name matching unreliable for that path encoding (a bug: every read of that partition is pinned the same way) | report it with the path; the table stays blocked until fixed |
| `keys ... are not unique` | the configured keys are not a key [Q-13] | fix `keys`, re-run |
| `mirror_errors` in the result | the mirror append failed | nothing urgent; `h2mi mirror` catches up (never fails a cycle) |
| `version ... no longer in DESCRIBE HISTORY` | retention shorter than the validation lag [VAL-11] | lengthen the retention class; then `h2mi load --restart --truncate-target` |
| doctor `IP access list` / `EXTERNAL USE SCHEMA` / `ExpiredToken` | network / grant / Iceberg version | follow the hint; re-run `h2mi doctor` |

Never run `remove_orphan_files` / `expire_snapshots` on the managed Iceberg targets: UC and Predictive Optimization own
their lifecycle [OPS-05]. The on-prem control tables are maintained by `h2mi state maintain`.

## 7. Backfill and restate

`h2mi backfill --env E --table T --partitions dt=2026-10-01 dt=2026-10-02` replaces explicit Hive partitions without
moving the HWM [INC-07]. For Iceberg sources, restore to a cycle and sync forward, or reload.

## 8. Cutover gate

Freeze the source, run a final `h2mi sync`, then `h2mi validate --full` (count + hash per partition over the whole
table, on the warehouse); cut readers over only on `l2_full.match`.
