"""Compute the per-ETF context features from Silver prices (framework.context) and upsert them into Lakebase
etf.etf_context_features every --every_s seconds for --duration_min, for the hot path to read.

Each pass reads only the last 30 minutes of silver_etf_prices (up to the latest arrival), so its cost doesn't grow with
the size of the table.
"""
import argparse
import json
import sys
import time
from pathlib import Path


def _code_root():
    for x in sys.argv:
        if x.startswith("--code_root="):
            return x.split("=", 1)[1] or str(Path(__file__).resolve().parents[1])
    return str(Path(__file__).resolve().parents[1])


sys.path.insert(0, _code_root())

import psycopg
from databricks.sdk import WorkspaceClient
from pyspark.sql import SparkSession

from framework.context import context_features, window_end  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--duration_min", type=float, default=30)
ap.add_argument("--every_s", type=float, default=300)
ap.add_argument("--ns", required=True, help="catalog.schema of silver_etf_prices")
ap.add_argument("--code_root", default="")
ap.add_argument("--lakebase_endpoint", required=True)
ap.add_argument("--lakebase_database", default="databricks_postgres")
a = ap.parse_args()

spark = SparkSession.builder.getOrCreate()
w = WorkspaceClient()
host = w.postgres.get_endpoint(name=a.lakebase_endpoint).status.hosts.host
user = w.current_user.me().user_name
UPSERT = """
INSERT INTO etf.etf_context_features (etf_id, vol_30m_bps, volume_ratio, ca_flag, holiday_flag, as_of, updated_at)
VALUES (%s, %s, %s, false, false, %s, clock_timestamp())
ON CONFLICT (etf_id) DO UPDATE SET vol_30m_bps = EXCLUDED.vol_30m_bps, volume_ratio = EXCLUDED.volume_ratio,
  as_of = EXCLUDED.as_of, updated_at = clock_timestamp()
"""
passes, published, skipped = 0, 0, 0
end = time.time() + a.duration_min * 60
time.sleep(min(120, a.every_s))                      # let the durable path build some history first
while time.time() < end:
    try:
        prices = spark.read.table(f"{a.ns}.silver_etf_prices")
        win_end = window_end(prices)
        if win_end is None:
            raise RuntimeError("no prices yet")
        rows = [(r["etf_id"], r["vol_30m_bps"], r["volume_ratio"], r["as_of"])
                for r in context_features(prices, win_end).collect()]
        tok = w.postgres.generate_database_credential(endpoint=a.lakebase_endpoint).token
        with psycopg.connect(host=host, dbname=a.lakebase_database, user=user, password=tok, sslmode="require") as c:
            with c.cursor() as cur:
                cur.executemany(UPSERT, rows)
        print(f"{time.strftime('%H:%M:%S')} published {len(rows)} context rows")
        passes, published = passes + 1, published + len(rows)
    except Exception as e:  # noqa: BLE001 - table may not exist yet on the first pass
        print(f"{time.strftime('%H:%M:%S')} skipped: {e!r}"[:300])
        skipped += 1
    time.sleep(a.every_s)
print(json.dumps({"task": "publish_context", "passes": passes, "rows_published": published, "passes_skipped": skipped}))
