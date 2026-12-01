"""Last task of etf_session: run every report in tools/reports/*.sql on serverless and print each result as one JSON
line, so the run's results can be read back from the task output. Prints a JSON summary last."""
import argparse
import json
import sys
from pathlib import Path

from pyspark.sql import SparkSession

ap = argparse.ArgumentParser()
ap.add_argument("--reports_dir", required=True)        # no __file__ default: serverless tasks don't define it
ap.add_argument("--reports", default="completeness,asof_history,correctness,detection,latency,reconcile,recovery,telemetry,bitemporal")
a = ap.parse_args()
spark = SparkSession.builder.getOrCreate()
done, failed = [], []
for name in a.reports.split(","):
    path = Path(a.reports_dir) / f"{name}.sql"
    if not path.exists():
        failed.append({"report": name, "error": "file not found"})
        continue
    sql = "\n".join(l for l in path.read_text().splitlines() if not l.strip().startswith("--"))
    for i, stmt in enumerate(s.strip() for s in sql.split(";") if s.strip()):
        try:
            rows = [r.asDict(recursive=True) for r in spark.sql(stmt).limit(200).collect()]
            print(json.dumps({"report": name, "statement": i + 1, "rows": rows}, default=str))
            done.append(f"{name}#{i + 1}")
        except Exception as e:  # noqa: BLE001 - report every failure, keep going
            failed.append({"report": name, "statement": i + 1, "error": str(e)[:300]})
print(json.dumps({"task": "reports", "statements_ok": len(done), "failed": failed}))
if failed:                                   # never sys.exit(0): a Databricks task treats any SystemExit as a failure
    raise SystemExit(1)
