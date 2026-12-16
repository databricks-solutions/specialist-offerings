---
title: "Ingestion Workbench"
owner: "chris.koester@databricks.com"
region: "AMER"
team: "FINS"
status: "Active"
business_outcome: "Make it simple and fast to move relational database tables to Databricks, and keep them current"
tags: [ssa-offering, data-engineering, ingestion, sql-server, oracle, postgresql, mysql, change-tracking, multi-tenant, lakeflow-jobs, lakebase, databricks-apps, delta-lake, unity-catalog, fins]
strategic_priority: "High"
imperative: "Data Engineering"
last_certified: "2026-12-15"
products: "Lakeflow Jobs, Delta Lake, Unity Catalog, Lakebase, Databricks Apps, Serverless"
product_lines: "Data Engineering, Data Warehousing"
---

## Ingestion Workbench

![Ingestion Workbench](images/thumbnail.png)

**Pitch deck:** [open in Google Slides](https://docs.google.com/presentation/d/1n-h0rGQNIEqKjGqck5Nb9Jd5vinqXj1PgrU7wx6Bq8c/edit?slide=id.g31df0a88c0b_10_0#slide=id.g31df0a88c0b_10_0)

**Code:** [databricks-solutions/ingestion-workbench](https://github.com/databricks-solutions/ingestion-workbench)

> **SSA offering — how to engage:** If you are interested in this SSA Offering, follow the ASQ process (go/gethelp): Product Help > Pilot/Production Advisory; then put the tag #ssa-offering #ingestion-workbench in both the **Title** and **Description** fields.

**GOAL:** Make it simple and fast to move relational database tables to Databricks, and keep them current

### Overview
Ingestion Workbench is a metadata-driven framework that copies tables from SQL Server, Oracle, PostgreSQL and MySQL into Delta tables and keeps them up to date. Each table is a row of settings in Lakebase; on each run, a check asks every source database what changed, and only the databases with changes start a job cluster. Ingest runs read only the changes (SQL Server Change Tracking or a watermark column) or reload a table in full, and write with an idempotent MERGE or an append. An operations app (Databricks App) finds the tables on a source, creates the ingestion jobs and shows runs, failures and freshness, without writing SQL. Everything deploys into the customer's workspace with one bundle deploy.

It succeeds the EDW Ingestion Accelerator (`#edw-ingestion-accelerator`, now archived).

### Positioning: Lakeflow Connect First
Ingestion Workbench is not a replacement for Lakeflow Connect. Lakeflow Connect's managed database connectors are the default way to ingest from a database: start there. Engage this offering where a table or an estate needs something the connectors don't do today:
- **Multi-tenant fan-in:** many tenant databases with the same tables written into one shared Delta table, each row tagged with its tenant (a pipeline writes only its own tables)
- **Very large estates:** thousands of source databases, where one pipeline and one schema per database would run into workspace or Unity Catalog limits
- **A change log as the table:** each insert, update and delete appended as a row with its operation and time
- **Large tables with no primary or unique key**, loaded by a partitioned full reload
- **Sources no connector route can reach**

### Key Milestones
- **Ingest** tables from SQL Server, Oracle, PostgreSQL and MySQL into Delta quickly
- **Keep them current** with incremental ingestion: unchanged databases cost no cluster
- **Operate** from an app that finds tables, creates jobs and tracks freshness
- **Scale** from a subset of tables to thousands of databases and hundreds of thousands of tables

Benchmark: a 1.1 TB table in 22.7 minutes (826 MB/s, partitioned parallel reads, earlier version).

### GTM Signals — When to Engage
- Customer needs relational database tables in Databricks, and one of the gaps under Positioning applies (otherwise, Lakeflow Connect)
- Multi-tenant estates: hundreds or thousands of per-tenant databases with the same schema, consolidated into a few shared Delta tables (rows tagged by tenant)
- Multi-TB source tables that need to be copied with high throughput
- Customer saying: "We have thousands of databases with the same tables and want one set of tables", "We need every change as a row, deletes included", "Our largest table takes days to copy with our current tool"

### Technical Readiness Criteria
- Network paths from Databricks (job clusters and serverless) to each source
- A read login per source, as a Unity Catalog connection or a secret per source database
- Databricks workspace with Unity Catalog, jobs compute, Lakebase and Databricks Apps allowed
- For SQL Server tables that load incrementally: Change Tracking on and a primary key

### Engagement Process (4-Step Joint Execution Plan)

**Step 1 — Connectivity Check & Installation** (4-8hrs FTE / 1 wk)
- Preparation: Customer sets up network paths from Databricks to the sources and a read login per source. Databricks SA (Cloud Infra SSA) provides support if necessary
- 1 Hour Session: Create a UC connection, deploy Ingestion Workbench and test connectivity
- Next Steps: Databricks SA sets up a 1hr setup session. SA coordinates with customer on follow ups

**Step 2 — Select Tables & Create Jobs** (4-6hrs FTE / 1 wk)
- Preparation: Customer completes the questionnaire and reviews the documentation
- 1 Hour Session: Discover tables in the app, jointly select the subset and test queries, and create the jobs
- Next Steps: Databricks SA sets up two 1hr review sessions. SA coordinates with customer on follow ups

**Step 3 — Validate** (2-4hrs FTE / 1 wk)
- Preparation: First loads completed
- 1 Hour Session: Validate in the operations app that tables are loaded and current, and that the Delta tables are accessible via UC. Customer runs test queries in DBSQL
- Next Steps: Databricks SA sets up two 1hr review sessions. SA coordinates with customer on follow ups

**Step 4 — Align Readout** (2hrs FTE / 1 wk)
- Prerequisite: The PoC readout has been prepared
- 1 Hour Session: Customer business owner and technical team review the readout with the Databricks team
- Next Steps: Databricks AE/SA schedule a follow up to discuss next steps with the customer (e.g. handoff to Databricks SI Partners and PS)

### Customer Requirements
- Source DBA or sysadmin to grant a read login and validate connectivity from Databricks to each source (and turn on Change Tracking for SQL Server tables that load incrementally)
- Databricks workspace admin and UC metastore admin: CREATE CONNECTION (or a secret scope), Lakebase, and Databricks Apps allowed in the workspace
- Jobs compute (job clusters) and serverless, with network paths from both to the sources
- Databricks CLI 1.13.0 or above to deploy the bundle

### How It Works
![How the parts fit: sources are read by the check and ingest jobs, which write Delta tables and record their state in Lakebase; the app reads table lists through its SQL warehouse and writes the control rows](images/how-it-fits.svg)
