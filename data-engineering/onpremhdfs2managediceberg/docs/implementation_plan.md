# h2mi — Implementation Plan

**Status:** v0.1 · 2026-10-30 · builds [`technical_design.md`](technical_design.md) v0.2 against
[`requirements.md`](requirements.md) v0.2; flows in [`process_flow.md`](process_flow.md).

## 1. Starting point

| Done (repo state 2026-10-30) | Not started |
|---|---|
| design + requirements, lab-backed on the critical mechanics (IRC auth, > 1 h writes, sync-mode behaviour, partition replace, `REPLACE WHERE`, `observe()`, file-scoped L2, the REPLACE TABLE hazard) | everything that touches a cluster or moves data |
| package skeleton per design §4.1; pure logic implemented and unit-tested (83 tests): config, secrets, type map / classification, DDL generation, planner (modes, apply ladder, batches, executor budget), Spark conf, DESCRIBE parsers, canonical hashing, commit tags | inventory, bridges, DDL diff/apply, engines, the four sync modes, staging, state store, leases, mirror, validation tiers, reconcile, restore, audit context, `doctor` |
| gates: D12 writer lint, secret scan, pre-commit, CI | integration / live / bench suites |

Roughly 10 % of the Phase-1 code existed and none of it had been exercised end to end (2026-10-30). Status 2026-11-30: §1.1.

### 1.1 Progress

| WP | State (2026-11-30) | Verified | Still open |
|---|---|---|---|
| WP1 | code complete | unit (fakes for the Thrift getters, Iceberg metadata rows); integration on local Spark 3.5.3 + embedded Derby HMS: a table with LTZ / UNIONTYPE / INTERVAL columns that Spark's catalog cannot read is inventoried with its raw type strings (D4), `listPartitionNames` / `getPartitionsByNames` paging over py4j, fingerprints stable across runs and changed only for the partition that received a late file; with Iceberg 1.12.0 (`H2MI_ICEBERG_JARS`): live position-delete files detected (SRC-10), an empty table, `PARTITIONED BY (c, days(ts))` keys, de-duplicated range manifests. Independent review 2026-11-30: findings fixed with regression tests | on the rig: Hive 3.1.3 HMS over Thrift from Spark 4.1's built-in client (VER-06), Kerberos UGI; persisting records into `h2mi_ctl.inventory_snapshots` / `table_registry` moves to WP4 (JSONL until then) |
| WP2 | code complete | unit: bridge scripts per barrier type, post-bridge LTZ → TIMESTAMP decision, diff outcomes CREATE / NO-OP / ALTER-ADDITIVE / DRIFT, spec guard on the L-17 REPLACE TABLE shape, apply idempotency (second run all SKIPPED), re-created table gets its grants again, a Delta table / view at the target name is DRIFT, post-CREATE verify, no re-submit of an accepted statement, owner set last, dry-run, DRIFT refusal, stop-on-failure, collisions; CLI end to end against a fake Statement API | live run against a UC sandbox (🔵: how MI reports `format-version` and `# Clustering Information` in DESCRIBE / SHOW TBLPROPERTIES; an unreported format-version is a note, not drift); bridge scripts not yet run on Hive 3.1.3 (the partitioned CREATE + INSERT OVERWRITE form and INTERVAL_YEAR_MONTH arithmetic are not lab-tested); mirror-table DDL comes with WP4
| WP3 | code complete; independent review 2026-11-30, findings fixed with regression tests | unit: HWM backlog, late file → `append_files` (old files provably untouched: count + bytes at or below the SYNCED max mtime), rewrite / shrink / never-synced → replace, lookback window, backfill without HWM move, drops and emptied partitions, layout guard, encoding-safe file matching, Iceberg range split with `replace` snapshots, historical S0 slices with NULL partitions, tags on every batch, waves + ETA, D12 lint over `src/`; integration on local Spark 3.5.3 + Iceberg 1.12.0 with a local Iceberg catalog as the target: Hive historical in 2 tagged commits, no-op cycle, late file appended exactly once, rewritten partition replaced, Iceberg historical by partition then 2 append sub-ranges with the source watermark in the tag | the `load` / `sync` commands and cycle state (WP4 store + WP7 orchestration); lease fencing (WP4 supplies `fence`); against MI over IRC on the rig; the hash-diff rung for sparse Hive rewrites (WP5) — until then a rewritten partition is replaced; propagating drops (`propagate_partition_drops`) is reported, not executed |
| WP4 | code complete; independent review 2026-11-30, findings fixed with regression tests | unit: event schemas match their producers (InventoryRecord, DdlEvent), watermark = highest VALIDATED/VERIFIED cycle (FAILED, RESTORED, BACKFILL excluded), restore point, partition state counts only validated cycles and backfill never moves the HWM, lease protocol on an atomic fake FS (16-way contention: one winner; contended stale takeover: one winner, no stranded `.stale` file; a late owner cannot fence or heartbeat), maintenance statements, mirror DDL + views, run context; integration on local Spark + Iceberg 1.12: six events in one HMS commit, reads before and after flush, SQL views == the Python rules, crash replay exactly once (incl. crash after append before cleanup), a live run's spool untouched, mirror idempotent and non-raising, Hadoop lease FS (create-exclusive, setTimes, rename) | L-8 (HMS lock wait at target parallelism; go / no-go on D8) and L-9 (lease contention on the customer's HDFS) on the rig; wiring into `load` / `sync` / `status` / `mirror` (WP7) |
| WP5 | code complete; independent review 2026-11-30, findings fixed with regression tests (non-UTC driver, 18-digit decimals, renamed partition field, unpartitioned source, NULL key, recorded-statement recovery, post-MERGE hash check) | unit: statement text for upsert (null-safe keys, locality range over both images, NULL locality), row-value replace by canonical hash, slice replace (`MERGE … ON FALSE … NOT MATCHED BY SOURCE`), clear, literals, per-engine names, transform → predicate inversion (identity, year / month / day / hour for date / timestamptz / timestamp_ntz; bucket / truncate widen), scope over touched partitions, hash-diff bucket logic, changelog call, reconcile re-MERGE; integration on local Spark + Iceberg 1.12 with the on-prem executor standing in for the warehouse, L0 / L1 / L2 equal after every cycle: MoR keyed (update, delete, insert, a locality move) by MERGE, idempotent re-MERGE, one-batch-staged invariant, crash between staging and MERGE recovered without re-staging; CoW upsert through the changelog (two changes to one key → net); MoR keyless with duplicate rows by row-value replace and by slice replace; Hive partition rewritten with one changed row by hash-diff (one data row + two hash markers staged); routing from `<tgt>.files` metrics | the Statement-API run of the same statements on a UC sandbox (L-2 on MI), L-13 pruning on ~100 GB and L-15 (external MERGE tag) on the rig; SEC-10 `CAN USE` on the warehouse is a workspace permission, granted outside SQL (runbook, WP8); cycle wiring (WP7) |
| WP6 | code complete; independent review 2026-11-30, findings fixed with regression tests (restore point below the lowest FAILED cycle, L2 pinned to the commit's version, sorted-target fingerprint, unique observations, decide-then-record, replaced-scope check) | unit: tier M (rows vs added-records and file record counts, null counts, typed bounds; metrics Iceberg did not keep are `unchecked`, never a pass; MERGE commits validated through their staging commit), L2 / per-partition comparison, decisions and validation_events, async L2 queue, rotating sample, restore version mapping, DESCRIBE HISTORY retention check, restore plan voiding later cycles; integration on local Spark + Iceberg 1.12 (decimal(18,2), timestamp → NTZ, map columns): two cycles VALIDATED by tier M and VERIFIED by file-scoped L2, a one-row corruption on the target caught by the asynchronous L2, drilled down to its bucket and key, rolled back to the last VERIFIED cycle, the voided range re-synced, L2-full per partition matching (and naming the partition after another corruption); a MERGE batch: tier M on the staging commit, L2 over the changed keys | L-3 on a UC sandbox (the same canonical SQL on DBSQL; `_metadata.file_path` vs all_entries paths), RESTORE TABLE via the Statement API on MI and the version mapping cross-check (R8, 🔵 history timestamps are in the warehouse zone), sub-µs audit (DT-05, needs a raw-file reader), CLI wiring (WP7) |
| WP7 | code complete; independent review 2026-11-30, findings fixed with regression tests (zero-change MERGE hang, unverifiable recompute, unpartitioned hash-diff, stable historical resume, fenced MERGE path, production auto-restore, read-only dry-run, lease release on setup errors, exit codes, py4j-wrapped doctor hints) | unit: TableContext from config + inventory + scan, doctor hints (IP access list, EXTERNAL USE SCHEMA, expired token, DNS / TLS) and a no-network doctor run exiting 1 with hints, every command parsed, run result shape; integration (chaos) on local Spark + Iceberg 1.12: kills at every transition (after PLANNED, STARTED, staging, the commit, COMMITTED, VALIDATED) for Hive partition_replace / append_files / hash-diff / no-op and an unpartitioned rewrite, Iceberg append ranges, a historical load killed at three points, MoR keyed MERGE incl. a zero-change range, keyless row-value replace and a changelog upsert; every next run reconciles and the target equals the source (L2 multiset), nothing BLOCKED, staging empty at the end | the live wiring on the rig (`runtime.open_table`: attach_uc, spool replay, lease + keeper, Statement API runners), the chaos run on real HDFS / HMS / MI, doctor against a real allow-list and grants, `max_parallel_tables` within one application (one table at a time today; the scheduler parallelizes across applications, §9.3) |
| WP8 | code complete; independent review 2026-11-30, findings fixed (state-based alerts, freshness from successful runs per registered table, run events for every failure path, mirror after every command, mirror grants, restart / L2-full commands the runbook relies on, runbook corrected) | unit: every dashboard / alert / audit query renders completely; integration on local Spark: every query runs over mirror-shaped tables (the Hadoop catalog stands in for UC; state views as temp views) and returns the expected rows: freshness over / under SLA, failed cycle, blocked run, validation mismatch, on-prem download, throughput; BLOCKED and other run failures are now written as FAILED run events (what the alerts read); `docs/runbook.md` | building the Lakeview dashboard and the SQL alerts on the workspace from these queries, L-4 (which request tags reach `system.access.audit`: `exact` vs `time+ip`), the customer's SLA per table class (Q-03) |
| WP9 | code complete; independent review 2026-11-30, findings fixed (client-mode launch: secrets on the edge node, exit codes and JSON visible, local paths; no YARN re-attempts; offline `--jars`; package.sh platform check + lock file + env python; reader grants incl. USE CATALOG / SCHEMA; secret-looking extra_conf refused) | unit: the spark-submit line (profile A / B packages, queue, principal + keytab together or neither, archives, mandatory conf, files and their in-container names, nothing secret, Iceberg 1.8.x refused), `h2mi submit` with the driver script, no Spark-4-removed read option anywhere; the wheel builds, includes `typemap.yaml`, installs into a fresh venv and runs; `.option("snapshot-id")` replaced by `VERSION AS OF` (VER-05, it would have failed on Spark 4.1); identities and grants in the runbook | conda-pack and a submit on the rig; the Iceberg incremental read options (`start-snapshot-id` / `end-snapshot-id`) on Spark 4.1 (L-probe); `source.hive_metastore_version` is informational (Spark's built-in Hive client talks to the 3.1 HMS, lab-verified); the `vault:` provider for the customer's secret store (Q-?; AWS Secrets Manager is the default); branch protection / CODEOWNERS on the host repository (repository owners) |

## 2. Assumptions

- Two engineers (A, B) from the FDE team, full time, from **week 1 = 2026-11-03**; one SSA reviewer for design questions.
- An internal EC2 lab rig (HDFS + YARN + Hive 3.1.3 + Spark 4.1 + Iceberg 1.12) and a UC sandbox catalog are available for
  the live suite; the customer's own cluster only from the pilot (M4).
- The customer answers the open questions in `requirements.md` §17 by the dates in §7 below. Where they don't, the plan carries a
  default (noted per item).
- Phase 1 only (`onprem-push`). Phase 2 (`cloud-landing`, `add_files`) is sized in §8 but not scheduled.

## 3. Milestones

| # | Milestone | Means | Target |
|---|---|---|---|
| M0 | Scaffold | this repo, 2026-10-30 | done |
| M1 | **Walking skeleton** | one Hive table and one Iceberg table: `inventory → scan → ddl plan/apply → load` into a local HadoopCatalog target, batch tagged, tier M validated, state in a local Iceberg `h2mi_ctl`; the integration suite runs it in CI | end of week 3 |
| M2 | **Incremental** | all four sync modes with staging + Statement-API MERGE against the UC sandbox from the rig; leases; reconcile-by-tag; HDFS spool → `h2mi_ctl` on the rig's HMS; mirror | end of week 6 |
| M3 | **Verified** | tiered validation (M / scoped L2 async / L2-full), drill-down, restore, audit context + tags, dashboards and alerts on the mirror; L-2, L-3, L-4, L-8, L-9 passed | end of week 8 |
| M4 | **Pilot** | a customer pilot table set through historical load + ≥ 7 incremental cycles with VERIFIED watermarks on the customer's cluster; runbook; hand-over | weeks 9–12 (calendar depends on customer access) |

## 4. Work packages

Each package lists the modules it fills (design §4.1), the IDs it closes, acceptance (what must pass), estimate in
engineer-days (d), and the owner in the two-person split. "DoD" for every package: unit tests for the pure parts,
integration test for the Spark parts, docstring placeholder text removed, requirement status column updated, `make check` clean.

### WP1 — Inventory (A, 7 d) → M1
- **Modules:** `inventory/hms_client.py` (JVM `HiveMetaStoreClient` over py4j with UGI/Kerberos; raw type strings), `inventory/hdfs.py` (recursive listing, per-partition fingerprint: files, bytes, max mtime, size histogram), `inventory/iceberg_meta.py` (snapshots, manifests added in a range, live delete files, spec history), `inventory/inventory.py` (one `inventory_snapshots` row per table + `table_registry`).
- **Closes:** SRC-01, SRC-10, D4, OPS-11 (paged, throttled listing).
- **Acceptance:** on the rig, a table with `timestamp with local time zone` and `uniontype` columns inventories without `CANNOT_RECOGNIZE_HIVE_TYPE`; partition fingerprints are stable across two runs with no change and differ after a file is appended; Iceberg range metadata matches `uc_live_test` expectations.
- **Risk:** py4j access to Hive 3 client classes with Spark 4.1's bundled Hive jars (VER-06). Fallback: a small Java helper on the classpath.

### WP2 — Scanner bridges + DDL diff/apply + spec guard (B, 6 d) → M1
- **Modules:** `scanner/bridges.py` (HQL emitter from REDESIGN findings; `bridges/union_to_struct`), `ddl/diff.py` (DESCRIBE EXTENDED + SHOW TBLPROPERTIES via Statement API → CREATE / NO-OP / ALTER-ADDITIVE / DRIFT; spec guard), `ddl/apply.py` (CREATE, staging, grants, tags, mirror tables; `ddl_events` with SHA-256; `--dry-run`).
- **Closes:** TYP-08, DDL-01..03, DDL-08, DDL-09, DDL-11, DDL-12, DDL-16, INC-13 hook.
- **Acceptance:** `ddl plan` on an existing identical table → NO-OP; on a table with a dropped column → DRIFT (exit 4); `ddl apply` twice is idempotent; the spec guard catches the `overwrite_partitions_probe` REPLACE TABLE case (L-17).
- **Needs:** Statement API access for `ddl-admin`; an answer to Q on custom table properties (DDL-09, default: tags only).

### WP3 — Engine `onprem-push`, append + hive-partition modes (A, 8 d) → M1 / M2
- **Modules:** `engines/onprem_push.py`, `sync/iceberg_append.py`, `sync/hive_partition.py` (HWM, late-data fingerprints, file-delta append, `overwritePartitions`, re-check after write), `sync/projection.py` (finish), `audit/tagging.py` on every commit, `planner/waves.py`.
- **Closes:** INC-02, INC-05..07, INC-09, INC-18 (append_files / partition_replace rungs), INI-02, INI-05, D12.
- **Acceptance:** historical load of a 3-partition Hive table and an Iceberg table into the local target with one tagged commit per batch; a late file in an old partition is picked up by fingerprint and appended; `make lint-writers` stays clean.

### WP4 — State store, leases, spool, mirror (B, 10 d) → M2
- **Modules:** `state/events.py`, `state/store.py` (interface), `state/iceberg_hms_store.py` (append-only tables, derived views `v_cycle_state` / `v_watermark` / `v_verified`, HDFS JSONL spool, one append per run), `state/leases_hdfs.py` (acquire / heartbeat / fence / stale takeover), `state/uc_mirror.py`, `state/maintain.py`, `audit/run_context.py` (UGI principal, OS user, YARN app, scheduler run id, egress IP, versions, `config_hash`).
- **Closes:** ARC-07, D8, OPS-03, OPS-06, AUD-01, AUD-02, INC-10, §7.2 mitigations, R1 plan, R7.
- **Acceptance:** L-9 (two drivers contend for one lease on the rig's HDFS; exactly one wins; stale takeover after TTL); L-8 (control-table commits at target parallelism against the rig's HMS: measure lock wait; go/no-go on D8, fallback = invert D8); mirror append is idempotent (`event_id` dedupe) and a mirror failure never fails a cycle.
- **Needs:** Q-19 (HIVE-26882 lock-free commits) answered; default: locks on.

### WP5 — MERGE modes: upsert, mor, row-value replace, hash-diff; executor routing (A, 10 d) → M2
- **Modules:** `sync/iceberg_upsert.py` (changelog → net per key, materialized), `sync/iceberg_mor.py` (snapshot-diff over touched partitions from range manifests; keyed → MERGE, keyless → row-value replace or partition replace), `sync/staging.py` (tagged append, metadata-only clear by batch, re-MERGE), `sync/hash_diff.py` (bucketed digests, mismatched-bucket exchange, row-value replace on Databricks), Statement-API MERGE / REPLACE WHERE execution with the locality range, `planner/executor.py` wired to `<tgt>.files` bounds, `dbx/client.py` user-agent attribution.
- **Closes:** INC-03, INC-04, INC-08, INC-16, INC-17, INC-18 (remaining rungs), ARC-08 / D11, SEC-10, NFR-11.
- **Acceptance:** L-2 (keyed and keyless MoR sources, clustered and partitioned targets, L0/L1/L2 in sync after each cycle); a kill between staging commit and MERGE is recovered by reconcile; `expected_download_bytes` recorded for every MERGE batch; L-13 pruning measurement on a ~100 GB table (candidate bytes with and without the locality column); L-15 (tag an external MERGE commit; decides whether staging stays a correctness mechanism).
- **Risk:** R2 (snapshot-diff cost on wide unpartitioned tables), R13 (locality). Planner alerts are part of this package.

### WP6 — Validation tiers, drill-down, restore (B, 8 d) → M3
- **Modules:** `validate/fingerprints.py` (tier M from IRC commit metadata; L2-scoped via `_metadata.file_path` / changed keys on DBSQL; L2-full), `validate/compare.py` (VALIDATED / VERIFIED / FAILED; async queue), `validate/drilldown.py` (4096-bucket drill-down, sample to `validation_events`), type-aware checks (VAL-03), `dbx/restore.py` (RESTORE to last VERIFIED, `DESCRIBE HISTORY` cross-check), `state` views for `v_verified`.
- **Closes:** VAL-01..07, VAL-09..13, INC-15, D3, R3, R8.
- **Acceptance:** L-3 canonical hash equality OSS Spark vs DBSQL on a fixture with decimals, floats (±0.0, NaN), NTZ/LTZ timestamps, maps, nested structs; an injected one-row corruption on the target is caught by scoped L2, localized to a bucket, and RESTOREd; L2-full on the pilot historical load.

### WP7 — Orchestration: `sync` / `load` / `reconcile` / `backfill` / `status` / `doctor`, schema drift, CLI, logging (A+B, 6 d) → M3
- **Modules:** `cli.py` (all commands, exit codes, `--dry-run`, `--json`), the reconcile loop (§8.7) over WP4's store, `ddl` drift auto-ALTER for additive changes (§8.9), `util/logging.py` wired with run / table / cycle context, `doctor` preflight (DNS, TLS, token, loadTable, vended-credential S3 HEAD), `h2mi mirror --since`, `h2mi state maintain`.
- **Closes:** INC-11, INC-12, INC-14, OPS-01, OPS-02, OPS-04..07, OPS-10, NFR-04..08, SEC-09, §9.2 taxonomy.
- **Acceptance:** chaos run on the rig: kill the driver at each state transition of a cycle; the next `sync` reconciles to the right state every time (no duplicates, no gaps, L2 in sync); `doctor` fails clearly on a wrong IP allow-list and a missing `EXTERNAL USE SCHEMA`.

### WP8 — Observability and operations (B, 4 d) → M3
- DBSQL dashboard on the mirror (lag vs SLA, failures, backlog partitions, throughput, mirror lag, download bytes), SQL alerts (FAILED, BLOCKED, lag, expired snapshot, non-zero download in an upload-only cycle), `v_audit_attribution` view (L-4 decides `exact` vs `time+ip`), runbook (`docs/runbook.md`: install, configure, onboard a table, read the dashboard, recover from each FAILED / BLOCKED cause).
- **Closes:** OPS-08, OPS-09, AUD-04..09, NFR-10, NFR-11.

### WP9 — Packaging and pilot readiness (A+B, 5 d) → M4
- Wheel + conda-pack `h2mi_env.tar.gz` per tag; `spark-submit` templates for profile A (Spark 4.1) and B (3.5); keytab/principal handling (SEC-08); `secrets/vault.py` for the customer's store (needs the Q answer; default `aws-sm`); scope the IAM / UC grants (DDL-08, SEC-03); handover of the evidence appendix in `docs/`; CODEOWNERS / license / branch protection.
- **Closes:** VER-03, VER-05, SEC-02, SEC-08, NFR-09, §5.1.

### WP10 — Test suites (continuous, both) 
- `tests/integration`: local Spark + Derby HMS + HadoopCatalog fixtures, one per SerDe / type / table shape (Hive partitioned and unpartitioned; Iceberg CoW, MoR, evolved spec); nightly in CI from week 2.
- `tests/live`: the same suites against the UC sandbox from the rig, opt-in, run before every milestone.
- `tests/bench`: L-7 scale (commits / partitions / HMS listing), L-18 hash-diff vs partition replace, L-13 pruning.

## 5. Schedule (two engineers)

```mermaid
gantt
  title h2mi Phase 1 — indicative schedule (weeks from 2026-11-03)
  dateFormat  YYYY-MM-DD
  axisFormat  %b %d
  section Engineer A
  WP1 Inventory                     :a1, 2026-11-03, 7d
  WP3 Engine + append/hive modes    :a2, after a1, 8d
  WP5 MERGE modes + executor        :a3, after a2, 10d
  WP7 Orchestration (A half)        :a4, after a3, 3d
  WP9 Packaging (A half)            :a5, after a4, 3d
  section Engineer B
  WP2 Bridges + DDL diff/apply      :b1, 2026-11-03, 6d
  WP4 State store, leases, mirror   :b2, after b1, 10d
  WP6 Validation + restore          :b3, after b2, 8d
  WP7 Orchestration (B half)        :b4, after b3, 3d
  WP8 Observability + runbook       :b5, after b4, 4d
  WP9 Packaging (B half)            :b6, after b5, 2d
  section Milestones
  M1 walking skeleton               :milestone, m1, 2026-11-21, 0d
  M2 incremental on the rig         :milestone, m2, 2026-12-12, 0d
  M3 verified                       :milestone, m3, 2026-12-24, 0d
  M4 pilot start (customer cluster)     :milestone, m4, 2027-01-05, 0d
```

Working days only, no holidays modelled; expect M3 to slip into early January in practice. Total ≈ **64 engineer-days**
(≈ 13 engineer-weeks), 8 calendar weeks to M3 with two people. Critical path: WP4 → WP6 → WP7 (state store, then
validation on top of it, then the orchestration that ties them together).

## 6. Test gates per milestone (design §11)

| Milestone | Must pass |
|---|---|
| M1 | unit; integration end-to-end on the local target; L-16 ✅ (observe), L-17 spec guard |
| M2 | L-2 MoR snapshot-diff (keyed / keyless, clustered / partitioned), L-9 leases, L-8 HMS load (go/no-go on D8), L-10 ✅, L-11 ✅, L-14 ✅, L-15 external MERGE tag, L-13 pruning on ~100 GB |
| M3 | L-3 hash determinism, L-4 audit capture, L-7 scale, L-18 hash-diff vs replace, chaos reconcile run |
| M4 | pilot set: historical + ≥ 7 cycles VERIFIED; L-12 credential vending without direct S3 access on the customer's network |

## 7. Decisions needed from the customer (and the default if silent)

| Need by | Question (requirements §17) | Default |
|---|---|---|
| week 2 | secret store product and auth method (`secrets/vault.py`) | AWS Secrets Manager provider; vault stub stays |
| week 2 | scheduler and its run-id environment variable (AUD-01) | Airflow-style `RUN_ID` env var, configurable |
| week 3 | CHAR policy (TYP-05, Q-10) | `preserve_padded` |
| week 4 | HMS lock-free commits available (HIVE-26882, Q-19) | locks on; L-8 decides D8 |
| week 5 | staleness SLA per table class (NFR-01, Q-03) | daily cadence, 24 h SLA |
| week 6 | network path: IP allow-list vs front-end PrivateLink (SEC-05) | allow-list for the pilot |
| week 8 | pilot table set (3–5 tables: one Hive partitioned, one Iceberg CoW keyed, one Iceberg MoR, one keyless, one wide) | chosen from the inventory by size and change pattern |
| before pilot | `ddl-admin` and per-domain `sync` SPs with the DDL-08 / SEC-10 grants; migration YARN queue; keytab | — |

## 8. Out of this plan (Phase 2, sized only)

`cloud-landing` engine + `databricks/cloud_landing_job.py` (≈ 12 d), `add_files` path gated on the ADF-09 benchmark
(≈ 6 d + L-1 bench 3 d), Spark 4.3 / `timestamp_ns` profile when the three VER-04 gates clear (≈ 2 d).

## 9. Risks to the plan itself

| Risk | Effect | Mitigation |
|---|---|---|
| L-8 says the HMS cannot take the control-table load (R1) | WP4 rework: invert D8 (UC primary over IRC, HMS mirror) | the `StateStore` interface is the first thing WP4 builds; both backends implement it |
| py4j access to the Hive 3 metastore client from Spark 4.1 (WP1) | inventory of barrier types blocked | fallback Java helper jar; or `hive --orcfiledump`-style CLI parsing as a last resort |
| customer cluster access for M4 slips | pilot starts late | M1–M3 run entirely on the rig; pilot artifacts (runbook, templates) are ready at M3 |
| hash determinism across engines fails for some type (R3) | L2 false mismatches | exclude the type from L2 and keep L1 for it; documented in `validate.canonical` |
| the FDE team is one engineer | ≈ 13 calendar weeks to M3 | order: WP1 → WP2 → WP3 → WP4 → WP5 → WP6 → WP7 → WP8 → WP9 |

## 10. Working agreements

- Branch per work package (`wp4-state-store`), PR to `main`, CI green, one reviewer; squash merge with the WP id and the
  requirement IDs closed in the message.
- A module leaves placeholder status only with tests and a README status change in the same PR.
- Lab evidence that changes a rule goes to `docs/` first (requirement status, design note), then to code.
- Every probe or benchmark that produces a number records it in the design's §11 table with the date and versions.
