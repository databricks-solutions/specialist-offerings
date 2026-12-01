"""Scoring on Model Serving only (design 3.5): the pipeline never loads the model.

One endpoint serves both calls, distinguished by the inference param `explain`:
  score()    explain=false, every candidate row of the batch (step 3, on the alert's critical path)
  explain()  explain=true, only the representative rows of newly raised alerts (step 6, after their raised events
             are published, so SHAP stays off the alert latency)
If scoring fails the batch falls back to rules only (flagged model_unavailable on every alert)."""
import time

import pandas as pd

from framework.config import INPUT_COLUMNS
from framework.model import REASON_SEP


class Scorer:
    mode = "serving"

    def __init__(self, model_name: str, endpoint: str, timeout_s: float = 3.0, explain_timeout_s: float = 10.0):
        from databricks.sdk import WorkspaceClient
        self.endpoint, self.timeout_s, self.explain_timeout_s = endpoint, timeout_s, explain_timeout_s
        self.w = WorkspaceClient()
        self._session = None
        self.model_version = self._served_version(model_name)

    def _served_version(self, model_name: str) -> str:
        """The model version the endpoint serves, recorded on every alert and inference row."""
        ep = self.w.serving_endpoints.get(self.endpoint)
        ents = (ep.config.served_entities or []) if ep.config else []
        return f"{model_name}/{ents[0].entity_version}" if ents else f"{model_name}/unknown"

    def _call(self, X: pd.DataFrame, explain: bool, timeout_s: float) -> pd.DataFrame:
        import requests
        if self._session is None:
            self._session = requests.Session()
        body = {"dataframe_split": {"columns": list(X.columns), "data": X.astype(float).values.tolist()},
                "params": {"explain": explain}}
        r = self._session.post(f"{self.w.config.host}/serving-endpoints/{self.endpoint}/invocations",
                               json=body, headers=self.w.config.authenticate(), timeout=timeout_s)
        r.raise_for_status()
        return pd.DataFrame(r.json()["predictions"])

    def score(self, X: pd.DataFrame):
        """Returns (predictions or None, fallback flag, error, ms)."""
        t0 = time.perf_counter()
        try:
            preds = self._call(X[INPUT_COLUMNS], False, self.timeout_s)
            return preds.reset_index(drop=True), False, None, (time.perf_counter() - t0) * 1000
        except Exception as e:  # noqa: BLE001 - rules-only fallback, flagged on every alert
            return None, True, repr(e)[:300], (time.perf_counter() - t0) * 1000

    def explain(self, X: pd.DataFrame) -> list[list[str]]:
        """SHAP reason codes per row. Raises on failure; the caller keeps the alerts explain-pending and retries."""
        preds = self._call(X[INPUT_COLUMNS], True, self.explain_timeout_s)
        return [[p for p in str(s).split(REASON_SEP) if p] for s in preds["reason_codes"]]
