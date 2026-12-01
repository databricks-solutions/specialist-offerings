"""MLflow pyfunc: expected-premium regression (XGBoost, pattern 3) + Isolation Forest anomaly score (pattern 2).

Served on Model Serving only (the pipeline never loads the model). One endpoint, one inference param:
  explain=false (default)  scores: expected_premium_bps, residual_bps, anomaly_score; reason_codes = ""
  explain=true             the same scores plus reason_codes: SHAP reason codes for the expected-premium model,
                           "|"-separated (called only for newly raised alerts, off the alert's critical path)
"""
import mlflow
import numpy as np
import pandas as pd

from framework.config import ANOMALY_FEATURES, INPUT_COLUMNS, MODEL_FEATURES  # noqa: F401

REASON_SEP = " | "
OUTPUT_COLUMNS = ["expected_premium_bps", "residual_bps", "anomaly_score", "reason_codes"]


class EtfAlertModel(mlflow.pyfunc.PythonModel):
    """Feature lists are stored on the instance at training time, so a registered version keeps working after the
    shared config changes (the version carries its own feature definitions)."""

    def __init__(self, model_features=None, anomaly_features=None):
        self.model_features = list(model_features or MODEL_FEATURES)
        self.anomaly_features = list(anomaly_features or ANOMALY_FEATURES)

    def load_context(self, context):
        import joblib
        import shap
        import xgboost as xgb
        self.reg = xgb.XGBRegressor()
        self.reg.load_model(context.artifacts["reg"])
        self.iforest = joblib.load(context.artifacts["iforest"])
        # Built once at load, so the first explain=true request doesn't pay for it.
        self._explainer = shap.TreeExplainer(self.reg)

    def _frames(self, df: pd.DataFrame):
        X = df[self.model_features].astype(float).fillna(0.0)
        exp = self.reg.predict(X)
        resid = df["premium_bps_f"].astype(float).to_numpy() - exp
        vol = np.maximum(df["vol_30m_bps"].astype(float).fillna(0.0).to_numpy(), 1.0)
        A = pd.DataFrame({"residual_bps": resid, "residual_scaled": resid / vol,
                          "spread_ratio_f": df["spread_ratio_f"].astype(float),
                          "dispersion_bps_f": df["dispersion_bps_f"].astype(float),
                          "abs_trade_dev_bps": df["abs_trade_dev_bps"].astype(float)})[self.anomaly_features].fillna(0.0)
        return X, exp, resid, A

    def predict(self, context, model_input: pd.DataFrame, params=None) -> pd.DataFrame:
        X, exp, resid, A = self._frames(model_input)
        score = -self.iforest.score_samples(A.to_numpy())          # higher = more anomalous, ~0.35-0.8
        explain = bool((params or {}).get("explain", False))
        reasons = [REASON_SEP.join(r) for r in self._reasons(X)] if explain else [""] * len(X)
        return pd.DataFrame({"expected_premium_bps": exp.astype(float), "residual_bps": resid.astype(float),
                             "anomaly_score": score.astype(float), "reason_codes": reasons})

    def _reasons(self, X: pd.DataFrame, top_k: int = 3) -> list[list[str]]:
        sv = self._explainer.shap_values(X)
        out = []
        for i in range(len(X)):
            order = np.argsort(-np.abs(sv[i]))[:top_k]
            out.append([f"{self.model_features[j]}={X.iloc[i, j]:.2f} ({sv[i][j]:+.1f} bps to expected premium)"
                        for j in order])
        return out
