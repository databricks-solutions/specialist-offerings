"""Train the ETF alert model on clean simulated data, register it in UC as @champion, write the ETF master table,
and calibrate the anomaly-score threshold in the Lakebase rules config.

expected-premium regression (XGBoost) on MODEL_FEATURES -> premium_bps; Isolation Forest on ANOMALY_FEATURES
(residual from the regression). Features come from the same FeatureEngine the hot path runs.
"""
import argparse
import json
import os
import sys
import tempfile
from pathlib import Path

def _code_root():
    for x in sys.argv:
        if x.startswith("--code_root="):
            return x.split("=", 1)[1]
    return str(Path(__file__).resolve().parents[1])


SRC = Path(_code_root())
sys.path.insert(0, str(SRC))

import joblib  # noqa: E402
import mlflow  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import xgboost as xgb  # noqa: E402
from mlflow import MlflowClient  # noqa: E402
from sklearn.ensemble import IsolationForest  # noqa: E402

from framework.config import ANOMALY_FEATURES, INPUT_COLUMNS, MODEL_FEATURES  # noqa: E402
from framework.decision import Rules  # noqa: E402
from framework.engine_run import evaluate, model_frame  # noqa: E402
from framework.features import FeatureEngine  # noqa: E402
from framework.model import EtfAlertModel  # noqa: E402
from synthetic.offline import chunks_with_context, facts_index, simulate  # noqa: E402
from synthetic.simulator import Market  # noqa: E402

PIP = ["xgboost==3.4.1", "scikit-learn==1.6.1", "shap==0.54.1", "pandas", "numpy", "joblib"]
DEFAULT_RULES = [{"version": 1, "rule": r, "param": p, "value": v} for r, p, v in [
    ("PREMIUM_DISLOCATION", "abs_premium_bps", 75), ("SPREAD_BLOWOUT", "ratio_to_ewma", 4),
    ("SPREAD_BLOWOUT", "min_spread_bps", 25), ("STALE_QUOTE", "max_age_s", 30),
    ("FAT_FINGER", "abs_dev_from_mid_bps", 200), ("MODEL_ANOMALY", "residual_z", 5),
    ("MODEL_ANOMALY", "anomaly_score", 0.65), ("SUPPRESSION", "bucket_minutes", 5), ("SUPPRESSION", "cooldown_s", 120)]]


def features_for(n_etfs, seed, minutes, master):
    _, events, facts = simulate(n_etfs, seed, minutes, inject=False)
    fidx = facts_index(facts)
    engine = FeatureEngine(master)
    rules = Rules(DEFAULT_RULES)
    rows = []
    for chunk, ctx in chunks_with_context(events):
        r, _, _ = evaluate(engine, chunk, fidx, ctx, lambda X: (None, True, None, 0.0), rules)
        rows.extend(r)
    print(f"seed {seed}: {len(events)} events -> {len(rows)} feature rows")
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model_name", required=True)
    ap.add_argument("--master_table", required=True)
    ap.add_argument("--lakebase_endpoint", required=True)
    ap.add_argument("--lakebase_database", default="databricks_postgres")
    ap.add_argument("--n_etfs", type=int, default=50)
    ap.add_argument("--minutes", type=float, default=30)
    ap.add_argument("--seeds", default="11,12")
    ap.add_argument("--code_root", default="")
    a = ap.parse_args()

    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    mk = Market(a.n_etfs, seed=1)
    master_df = pd.DataFrame(mk.master)
    spark.createDataFrame(master_df).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(a.master_table)
    master = {m["etf_id"]: m for m in mk.master}

    rows = []
    for s in [int(x) for x in a.seeds.split(",")]:
        rows.extend(features_for(a.n_etfs, s, a.minutes, master))
    rows = [r for r in rows if r["premium_bps"] is not None and r["n_obs_prev"] >= 20]
    X = model_frame(rows)
    y = np.array([r["premium_bps"] for r in rows])
    n = len(X)
    cut = int(n * 0.8)                                     # time-ordered split within the concatenated runs
    reg = xgb.XGBRegressor(n_estimators=300, max_depth=5, learning_rate=0.08, subsample=0.8, colsample_bytree=0.9,
                           tree_method="hist", random_state=7)
    reg.fit(X[MODEL_FEATURES].iloc[:cut], y[:cut])
    pred = reg.predict(X[MODEL_FEATURES])
    rmse_tr = float(np.sqrt(np.mean((pred[:cut] - y[:cut]) ** 2)))
    rmse_te = float(np.sqrt(np.mean((pred[cut:] - y[cut:]) ** 2)))
    rmse_naive = float(np.sqrt(np.mean((y[cut:] - y[:cut].mean()) ** 2)))
    A = pd.DataFrame({"residual_scaled": (X["premium_bps_f"].to_numpy() - pred) / np.maximum(X["vol_30m_bps"].to_numpy(), 1.0),
                      "spread_ratio_f": X["spread_ratio_f"],
                      "dispersion_bps_f": X["dispersion_bps_f"], "abs_trade_dev_bps": X["abs_trade_dev_bps"]})
    iforest = IsolationForest(n_estimators=200, max_samples=4096, random_state=7).fit(A[ANOMALY_FEATURES].to_numpy()[:cut])
    sc = -iforest.score_samples(A[ANOMALY_FEATURES].to_numpy()[cut:])
    # Per-event thresholds must be extreme: a session scores ~15K events/min. Use the max on clean held-out data.
    q9995, thr = float(np.quantile(sc, 0.9995)), float(np.max(sc))
    importance = {k: round(float(v), 4) for k, v in sorted(reg.get_booster().get_score(importance_type="gain").items(),
                                                          key=lambda kv: -kv[1])}
    print(f"rows={n} rmse_train={rmse_tr:.2f} rmse_test={rmse_te:.2f} (constant baseline {rmse_naive:.2f}) "
          f"anomaly score q99.95={q9995:.3f} max(clean)={thr:.3f} -> threshold")

    mlflow.set_registry_uri("databricks-uc")
    me = spark.sql("SELECT current_user()").first()[0]
    mlflow.set_experiment(f"/Users/{me}/etf_alert_model")
    with tempfile.TemporaryDirectory() as d, mlflow.start_run(run_name="etf_alert_model") as run:
        reg_path, if_path = os.path.join(d, "reg.json"), os.path.join(d, "iforest.joblib")
        reg.save_model(reg_path)
        joblib.dump(iforest, if_path)
        mlflow.log_metrics({"rmse_train": rmse_tr, "rmse_test": rmse_te, "rmse_constant": rmse_naive,
                            "anomaly_threshold": thr, "anomaly_q9995": q9995, "n_rows": n})
        mlflow.log_dict(importance, "feature_importance_gain.json")
        # Signature with an inference param: explain=false scores only; explain=true adds SHAP reason codes.
        from mlflow.models import infer_signature
        ex_in = X[INPUT_COLUMNS].head(5)
        ex_out = pd.DataFrame({"expected_premium_bps": pred[:5], "residual_bps": pred[:5], "anomaly_score": pred[:5],
                               "reason_codes": ["a | b | c"] * 5})
        sig = infer_signature(ex_in, ex_out, params={"explain": False})
        info = mlflow.pyfunc.log_model(name="model", python_model=EtfAlertModel(MODEL_FEATURES, ANOMALY_FEATURES),
                                       artifacts={"reg": reg_path, "iforest": if_path},
                                       code_paths=[str(SRC / "framework")], pip_requirements=PIP,
                                       signature=sig, input_example=ex_in, registered_model_name=a.model_name)
    client = MlflowClient()
    ver = info.registered_model_version
    client.set_registered_model_alias(a.model_name, "champion", ver)
    print(f"registered {a.model_name} version {ver} as @champion (run {run.info.run_id})")

    import psycopg
    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient()
    host = w.postgres.get_endpoint(name=a.lakebase_endpoint).status.hosts.host
    tok = w.postgres.generate_database_credential(endpoint=a.lakebase_endpoint).token
    with psycopg.connect(host=host, dbname=a.lakebase_database, user=w.current_user.me().user_name, password=tok,
                         sslmode="require") as c:
        # New rules version (copy of the latest, with the calibrated threshold): published decisions stay
        # reproducible against the version they were made with.
        v = c.execute("SELECT max(version) FROM etf_ops.etf_rules_config").fetchone()[0]
        c.execute("INSERT INTO etf_ops.etf_rules_config (version, rule, param, value) "
                  "SELECT %s, rule, param, CASE WHEN rule = 'MODEL_ANOMALY' AND param = 'anomaly_score' THEN %s "
                  "ELSE value END FROM etf_ops.etf_rules_config WHERE version = %s", (v + 1, round(thr, 4), v))
        c.execute("UPDATE etf_ops.etf_rules_config SET active = (version = %s)", (v + 1,))
    print(f"rules config version {v + 1}: MODEL_ANOMALY.anomaly_score = {thr:.4f} (model v{ver})")
    print(json.dumps({"task": "train", "rows": n, "train_rows": cut, "test_rows": n - cut, "seeds": a.seeds,
                      "rmse_train": rmse_tr, "rmse_test": rmse_te, "rmse_constant_baseline": rmse_naive,
                      "anomaly_threshold": thr, "anomaly_q9995": q9995, "feature_importance_gain": importance,
                      "model": a.model_name, "version": int(ver), "alias": "champion", "run_id": run.info.run_id,
                      "rules_version": v + 1}))


if __name__ == "__main__":
    main()
