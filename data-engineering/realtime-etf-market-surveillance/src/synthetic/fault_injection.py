"""Synthetic test harness: hot-path gap injection. A price_filter hook for framework.hot_sink.HotSink.

Prices whose Kafka timestamp falls in an etf_ops.etf_fault_injection 'skip_evaluation' window are consumed but not
evaluated, so etf_reconcile has a hot-path gap to recover. Windows are scheduled by synthetic/reset_state.py.
"""
import pandas as pd


class SkipWindows:
    def __init__(self):
        self._faults = []

    def refresh(self, cur):
        cur.execute("SELECT start_ts, end_ts FROM etf_ops.etf_fault_injection WHERE kind = 'skip_evaluation'")
        self._faults = [(r["start_ts"], r["end_ts"]) for r in cur.fetchall()]

    def skip_mask(self, prices: pd.DataFrame) -> pd.Series:
        mask = pd.Series(False, index=prices.index)
        if not self._faults:
            return mask
        kt = pd.to_datetime(prices["kafka_ts"])
        naive = kt.dt.tz is None

        def norm(x):   # Postgres gives tz-aware UTC; toPandas gives naive UTC (session time zone UTC)
            x = pd.Timestamp(x)
            if x.tzinfo is not None:
                x = x.tz_convert("UTC")
                return x.tz_localize(None) if naive else x
            return x if naive else x.tz_localize("UTC")
        for s, e in self._faults:
            mask |= (kt >= norm(s)) & (kt < norm(e))
        return mask
