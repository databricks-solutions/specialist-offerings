"""Run a report .sql file (statements separated by ';') through the Databricks CLI and print each result.
Usage: python3 tools/reports/run_report.py tools/reports/latency.sql --profile <your-cli-profile>"""
import json, os, subprocess, sys
path = sys.argv[1]
profile = sys.argv[sys.argv.index("--profile") + 1] if "--profile" in sys.argv else os.environ.get("DATABRICKS_CONFIG_PROFILE")
if not profile:
    sys.exit("pass --profile <name> (or set DATABRICKS_CONFIG_PROFILE); no default profile is assumed")
sql = "\n".join(l for l in open(path).read().splitlines() if not l.strip().startswith("--"))
stmts = [s.strip() for s in sql.split(";") if s.strip()]
out = subprocess.run(["databricks", "experimental", "aitools", "tools", "query", "--output", "json", "--profile", profile, *stmts],
                     capture_output=True, text=True)
res = json.loads(out.stdout[out.stdout.find("["):]) if "[" in out.stdout else []
if len(stmts) == 1 and (not res or "state" not in res[0]):   # single statement: the CLI returns the rows directly
    res = [{"state": "SUCCEEDED" if out.returncode == 0 else "FAILED", "rows": res, "error": out.stderr[-500:]}]
for q in res:
    print("-" * 100)
    if q["state"] != "SUCCEEDED":
        print("FAILED:", q.get("error")); continue
    rows = q.get("rows") or []
    cols = q.get("columns") or (list(rows[0].keys()) if rows and isinstance(rows[0], dict) else None)
    if cols: print(" | ".join(map(str, cols)))
    for r in rows: print(" | ".join(map(str, r.values() if isinstance(r, dict) else r)))
