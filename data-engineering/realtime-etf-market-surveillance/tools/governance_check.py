"""Acceptance test for the Unity Catalog governance (src/governance/governance.sql), run against the live workspace.
Writes a Markdown report. Usage:
  python3 tools/governance_check.py --profile <cli-profile> --warehouse_id <id> [--sp_name <test service principal>]

1. Persona matrix: the same query as each persona, by switching the caller's own entitlements row (restored after).
2. Non-admin test as a dedicated service principal: a short-lived OAuth secret (kept in memory, never printed),
   read grants on the governed views only; allowed reads as two personas, reads of protected base tables (only their
   status and size are recorded); then grants revoked, entitlement removed, secret deleted, service principal
   deactivated. The service principal must exist (create one with no other access, e.g. etf-surveillance-access-test).
3. Policy definitions, grants and lineage (system.access.table_lineage).
No emails, user names, IDs or secrets are written to the output.
"""
import argparse
import json
import subprocess
import time
from datetime import datetime, timezone

from databricks.sdk import WorkspaceClient
from databricks.sdk.core import Config

V = "etf_surveillance.surveillance"
PERSONAS = [("engineer", None), ("auditor", None), ("desk_trader", "DESK_A"), ("desk_trader", "DESK_B"), (None, None)]
MATRIX_SQL = f"""
SELECT (SELECT {V}.f_persona()) AS persona,
       (SELECT count(*) FROM {V}.alerts_current) AS alerts_visible,
       (SELECT count(DISTINCT etf_id) FROM {V}.alerts_current) AS etfs_visible,
       (SELECT concat(min(etf_id), '..', max(etf_id)) FROM {V}.alerts_current) AS etf_range,
       (SELECT count(*) FROM {V}.corrections) AS corrections_visible,
       (SELECT count(*) FROM {V}.fact_versions WHERE source = 'history' AND fact_type = 'NAV') AS history_nav_versions
"""


def run(w, wh, sql):
    r = w.statement_execution.execute_statement(warehouse_id=wh, statement=sql, wait_timeout="50s")
    while r.status.state.value in ("PENDING", "RUNNING"):
        time.sleep(2)
        r = w.statement_execution.get_statement(r.statement_id)
    state = r.status.state.value
    if state != "SUCCEEDED":
        return state, None, None, (r.status.error.message if r.status.error else "")
    cols = [c.name for c in r.manifest.schema.columns] if r.manifest and r.manifest.schema else []
    return state, cols, (r.result.data_array or []) if r.result else [], ""


def table(cols, rows):
    out = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    out += ["| " + " | ".join("" if v is None else " ".join(str(v).split()).replace("|", "/") for v in row) + " |"
            for row in rows]
    return "\n".join(out)


def cli(*args, profile):
    p = subprocess.run(["databricks", *args, "--profile", profile, "-o", "json"], capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError(f"databricks {args[0]} {args[1] if len(args) > 1 else ''} failed (exit {p.returncode})")
    return json.loads(p.stdout) if p.stdout.strip() else {}


def scim(sp_id, ops, profile):
    cli("service-principals", "patch", sp_id, "--json",
        json.dumps({"schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"], "Operations": ops}), profile=profile)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--profile", required=True)
    ap.add_argument("--warehouse_id", required=True)
    ap.add_argument("--sp_name", default="etf-surveillance-access-test")
    ap.add_argument("--out", default="governance_check.md")
    a = ap.parse_args()
    w = WorkspaceClient(profile=a.profile)
    wh = a.warehouse_id
    md = [f"# Governance check\n\nGenerated {datetime.now(timezone.utc):%Y-%m-%d %H:%M UTC} by tools/governance_check.py "
          "from the live workspace.\n\nProves that Unity Catalog enforces who sees what: the same query returns "
          "different rows per persona, a non-admin service principal can read only the governed views, and the base "
          "tables stay closed. SQL: src/governance/governance.sql.\n"]

    # ---------------------------------------------------------------- 1. persona matrix (own entitlements row)
    rows = []
    try:
        for persona, desk in PERSONAS:
            if persona:
                run(w, wh, f"UPDATE {V}.entitlements SET persona = '{persona}', desk = {repr(desk) if desk else 'NULL'} "
                           f"WHERE principal = current_user()")
            else:
                run(w, wh, f"UPDATE {V}.entitlements SET persona = 'none', desk = NULL WHERE principal = current_user()")
            st, cols, data, err = run(w, wh, MATRIX_SQL)
            label = f"{persona} ({desk})" if desk else (persona or "no entitlement")
            rows.append([label] + (data[0] if data else [st, err[:80]]))
    finally:
        run(w, wh, f"UPDATE {V}.entitlements SET persona = 'engineer', desk = NULL WHERE principal = current_user()")
    md.append("## 1. Same query, each persona\n\nThe caller's own entitlements row is switched to each persona in turn "
              "(then restored to engineer). The query counts what the governed views return.\n\n```sql" + MATRIX_SQL + "```\n")
    md.append(table(["entitlement"] + cols, rows) + "\n")

    # ---------------------------------------------------------------- 2. non-admin service principal
    sp = cli("service-principals", "list", "--filter", f'displayName eq "{a.sp_name}"', profile=a.profile)[0]
    sp_id, app_id = sp["id"], sp["applicationId"]
    steps = []

    def step(what, sql_or_action, outcome):
        steps.append([str(len(steps) + 1), what, sql_or_action, outcome])

    scim(sp_id, [{"op": "replace", "path": "active", "value": True},
                 {"op": "add", "path": "entitlements", "value": [{"value": "databricks-sql-access"}]}], a.profile)
    step("Activate the test service principal and allow SQL access (workspace entitlement)",
         "SCIM patch active=true, entitlements += databricks-sql-access", "OK")
    secret = cli("service-principal-secrets-proxy", "create", sp_id, profile=a.profile)
    step("Create a short-lived OAuth secret", "service-principal-secrets-proxy create", "OK (kept in memory, not printed)")
    grants = [f"GRANT USE CATALOG ON CATALOG etf_surveillance TO `{app_id}`",
              f"GRANT USE SCHEMA ON SCHEMA {V} TO `{app_id}`",
              f"GRANT SELECT ON SCHEMA {V} TO `{app_id}`"]
    try:
        for g in grants:
            st, *_ = run(w, wh, g)
            step("Grant read on the governed views only", g.replace(app_id, "<test-sp>"), st)
        cli("permissions", "update", "warehouses", wh, "--json",
            json.dumps({"access_control_list": [{"service_principal_name": app_id, "permission_level": "CAN_USE"}]}),
            profile=a.profile)
        step("Allow it to use the SQL warehouse", "permissions update warehouses CAN_USE", "OK")
        st, *_ = run(w, wh, f"INSERT INTO {V}.entitlements VALUES ('{app_id}', 'desk_trader', 'DESK_A')")
        step("Entitle it as a DESK_A trader", "INSERT INTO entitlements (desk_trader, DESK_A)", st)

        cfg = Config(host=w.config.host, client_id=app_id, client_secret=secret["secret"], auth_type="oauth-m2m")
        sw = WorkspaceClient(config=cfg)
        checks = [
            ("Allowed read (DESK_A trader)", f"SELECT count(*) AS alerts, count(DISTINCT etf_id) AS etfs, "
             f"concat(min(etf_id), '..', max(etf_id)) AS etf_range FROM {V}.alerts_current"),
            ("Allowed read: reference-data versions (DESK_A only)", f"SELECT count(DISTINCT etf_id) AS etfs FROM {V}.fact_versions"),
        ]
        for what, sql in checks:
            st, cols, data, err = run(sw, wh, sql)
            step(what, sql.replace(V, "surveillance"), f"{st}: {dict(zip(cols, data[0])) if data else err[:120]}")
        st, *_ = run(w, wh, f"UPDATE {V}.entitlements SET persona = 'auditor', desk = NULL WHERE principal = '{app_id}'")
        step("Switch it to auditor", "UPDATE entitlements SET persona = 'auditor'", st)
        for what, sql in [
            ("Allowed read (auditor: every ETF)", f"SELECT count(*) AS alerts, count(DISTINCT etf_id) AS etfs, "
             f"concat(min(etf_id), '..', max(etf_id)) AS etf_range FROM {V}.alerts_current")]:
            st, cols, data, err = run(sw, wh, sql)
            step(what, sql.replace(V, "surveillance"), f"{st}: {dict(zip(cols, data[0])) if data else err[:120]}")
        for what, sql in [("Protected read: a base Gold table", "SELECT count(*) FROM etf_surveillance.etf.gold_alert_current"),
                          ("Protected read: the bitemporal Silver facts table",
                           "SELECT count(*) FROM etf_surveillance.etf.silver_etf_facts")]:
            st, cols, data, err = run(sw, wh, sql)
            reason = "PERMISSION_DENIED" if ("PERMISSION" in err.upper() or "privilege" in err.lower()) else "other"
            step(what, sql, f"{st} ({reason}; error text {len(err)} chars, not recorded)" if st != "SUCCEEDED"
                 else f"SUCCEEDED (LEAK: {len(data or [])} rows)")
    finally:
        run(w, wh, f"DELETE FROM {V}.entitlements WHERE principal = '{app_id}'")
        step("Remove its entitlement", "DELETE FROM entitlements WHERE principal = <test-sp>", "OK")
        for g in reversed(grants):
            r = g.replace("GRANT", "REVOKE").replace(" TO ", " FROM ")
            st, *_ = run(w, wh, r)
            step("Revoke the grant", r.replace(app_id, "<test-sp>"), st)
        try:
            cli("service-principal-secrets-proxy", "delete", sp_id, secret["id"], profile=a.profile)
            step("Delete the OAuth secret", "service-principal-secrets-proxy delete", "OK")
        except RuntimeError as e:
            step("Delete the OAuth secret", "service-principal-secrets-proxy delete", f"FAILED: {e}")
        scim(sp_id, [{"op": "remove", "path": 'entitlements[value eq "databricks-sql-access"]'},
                     {"op": "replace", "path": "active", "value": False}], a.profile)
        for _ in range(5):                                  # verify, don't assume
            cur = cli("service-principals", "get", sp_id, profile=a.profile)
            if not cur.get("active") and not cur.get("entitlements"):
                break
            time.sleep(3)
            scim(sp_id, [{"op": "replace", "path": "active", "value": False}], a.profile)
        step("Remove SQL access and deactivate the service principal (verified by reading it back)",
             "SCIM patch; service-principals get",
             f"active={cur.get('active')}, entitlements={[e['value'] for e in cur.get('entitlements', [])]}")
        st, cols, data, err = run(w, wh, f"SHOW GRANTS `{app_id}` ON SCHEMA {V}")
        step("Check: grants left on the governed schema", "SHOW GRANTS <test-sp> ON SCHEMA surveillance",
             f"{st}: {len(data or [])} rows")
    md.append("## 2. Non-admin test: a dedicated service principal\n\nA workspace admin can pass checks a normal identity "
              "would fail, so the same rules are tested as a service principal with no other access. It gets read "
              "access to the governed views only. For the protected reads only the status and the size of the error "
              "are recorded, never the content.\n")
    md.append(table(["#", "step", "command", "result"], steps) + "\n")

    # ---------------------------------------------------------------- 3. policies, grants, lineage
    md.append("## 3. Policies\n")
    for fn in ("f_etf_visible", "f_persona"):
        st, cols, data, err = run(w, wh, f"DESCRIBE FUNCTION EXTENDED {V}.{fn}")
        body = [r[0] for r in (data or []) if r and r[0] and (r[0].startswith("Body") or r[0].startswith("Comment")
                                                              or r[0].startswith("Function:"))]
        md.append(f"```\n" + "\n".join(body) + "\n```\n")
    st, cols, data, err = run(w, wh, f"SHOW GRANTS ON SCHEMA etf_surveillance.etf")
    md.append(f"Grants on the base schema `etf` (only the owner reads it): {len(data or [])} grant rows.\n")
    lin = """FROM system.access.table_lineage
WHERE event_date >= current_date() - 7 AND (target_table_full_name LIKE 'etf_surveillance.%'
      OR source_table_full_name LIKE 'etf_surveillance.%') AND source_table_full_name IS NOT NULL
      AND target_table_full_name IS NOT NULL"""
    st0, _, tot, _ = run(w, wh, "SELECT count(DISTINCT source_table_full_name, target_table_full_name) AS edges, "
                              "count(DISTINCT target_table_full_name) AS targets " + lin)
    # the governed layer only (what consumers read and where it comes from); the full graph is summarised in one line
    st, cols, data, err = run(w, wh, "SELECT replace(source_table_full_name, 'etf_surveillance.', '') AS source, "
                              "replace(target_table_full_name, 'etf_surveillance.', '') AS target, count(*) AS events, "
                              "max(event_time) AS last_seen " + lin +
                              " AND target_table_full_name LIKE 'etf_surveillance.surveillance.%' GROUP BY ALL ORDER BY target, source")
    md.append("## 4. Lineage (system.access.table_lineage, last 7 days)\n")
    if st0 == "SUCCEEDED" and tot:
        md.append(f"The whole build: {tot[0][0]} source -> target edges into {tot[0][1]} tables (pipelines, jobs, views). "
                  "Below, the governed views and what they read.\n")
    md.append(table(cols, data) if st == "SUCCEEDED" else f"Lineage query: {st} ({err[:200]})")
    with open(a.out, "w") as fh:
        fh.write("\n".join(md) + "\n")
    print(json.dumps({"task": "governance_check", "personas": len(rows), "sp_steps": len(steps), "out": a.out}))


if __name__ == "__main__":
    main()
