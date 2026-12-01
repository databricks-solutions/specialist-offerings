"""Twelve months of synthetic reference-data history: iNAV, NAV and corporate-action versions,
as a historical export would deliver them. Facts only: no prices, no alerts.

  iNAV every --inav_every_s per ETF during 14:30-21:00 UTC on Mon-Fri; NAV once a day at the close; dividends about
  quarterly. Values follow the simulator's ETF master (same 50 ETFs as the live feed) with a fixed seed.
  Planted findings (ground truth -> <ns>.etf_history_faults):
    BAD_INAV_RESTATED  about 2 a day: a wrong iNAV (1-2% off), restated 20-300 s later with the right value
    LATE_INAV          about 5 a day: published on time, received 30-600 s late
    NAV_RESTATED       one a month: a wrong NAV (0.5-1% off), restated at 13:00 UTC the next trading day
    INVALID            0.1% of records: malformed JSON, a bad value or type, or a missing arrival time
Output: one JSON-lines file per month in --out (each line is the record as exported, with its own `received_at`),
then a manifest with control totals, written last. A month whose file and manifest both exist is skipped, so reruns
add nothing. Prints a JSON summary.
"""
import argparse
import json
import os
import sys
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path


def _code_root():
    for x in sys.argv:
        if x.startswith("--code_root="):
            return x.split("=", 1)[1]
    return str(Path(__file__).resolve().parents[1])


sys.path.insert(0, _code_root())

import numpy as np  # noqa: E402

from synthetic.simulator import Market  # noqa: E402

OPEN_UTC, CLOSE_UTC = (14, 30), (21, 0)


def iso(t: datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}Z"


def trading_days(end: date) -> list[date]:
    """Mon-Fri in the 12 months up to and including `end` (no holiday calendar)."""
    try:
        start = end.replace(year=end.year - 1)
    except ValueError:                                       # 29 February
        start = end.replace(year=end.year - 1, day=28)
    d, out = start + timedelta(days=1), []
    while d <= end:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


def corrupt(rec: dict, r: np.random.Generator) -> tuple[str, str]:
    x = r.random()
    if x < 0.4:
        return "{not json " + json.dumps(rec)[:40], "MALFORMED_JSON"
    bad = dict(rec)
    if x < 0.55:
        bad.pop("received_at")
        return json.dumps(bad), "MISSING_ARRIVAL_TIME"
    if bad["fact_type"] in ("INAV", "NAV"):
        bad["value"] = -1.0
        return json.dumps(bad), "BAD_VALUE"
    bad["fact_type"] = "BOGUS"
    return json.dumps(bad), "UNKNOWN_FACT_TYPE"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)                  # /Volumes/<catalog>/<schema>/landing/facts_history
    ap.add_argument("--ground_truth_table", required=True)
    ap.add_argument("--end_date", default="")                # default: yesterday (UTC)
    ap.add_argument("--n_etfs", type=int, default=50)
    ap.add_argument("--inav_every_s", type=int, default=60)
    ap.add_argument("--seed", type=int, default=2026)
    ap.add_argument("--invalid_rate", type=float, default=0.001)
    ap.add_argument("--code_root", default="")
    a = ap.parse_args()

    end = date.fromisoformat(a.end_date) if a.end_date else (datetime.now(timezone.utc) - timedelta(days=1)).date()
    days = trading_days(end)
    mk = Market(a.n_etfs, seed=1)                            # master only (static, same as live)
    master = mk.master
    r = np.random.default_rng(a.seed)
    n = len(master)
    beta = np.array([m["beta"] for m in master])
    sig = np.array([m["sigma_bps"] for m in master]) * 1e-4   # per sqrt(s), as in the simulator
    V = np.array([m["px0"] for m in master])
    steps = int(((CLOSE_UTC[0] - OPEN_UTC[0]) * 3600 + (CLOSE_UTC[1] - OPEN_UTC[1]) * 60) / a.inav_every_s) + 1
    dt = float(a.inav_every_s)
    ca_next = r.integers(0, 63, size=n)                      # trading-day index of each ETF's next dividend
    nav_restate_days = {}                                    # month -> trading-day index chosen for the NAV restatement
    for i, d in enumerate(days):
        nav_restate_days.setdefault(d.strftime("%Y-%m"), [])
        nav_restate_days[d.strftime("%Y-%m")].append(i)
    nav_restate = {r.choice(v) for v in nav_restate_days.values() if len(v) > 1 and v[-1] != len(days) - 1}

    os.makedirs(a.out, exist_ok=True)
    faults, totals, skipped, written = [], Counter(), [], []
    seq = 0
    pending_next_day = []                                    # NAV restatements to emit on the next trading day
    month_recs: dict[str, list] = {}

    def emit(rec, received: datetime, month: str):
        rec["received_at"] = iso(received)
        month_recs.setdefault(month, []).append((received, rec))

    for di, d in enumerate(days):
        month = d.strftime("%Y-%m")
        t0 = datetime(d.year, d.month, d.day, *OPEN_UTC, tzinfo=timezone.utc)
        # NAV restatements from the previous trading day arrive at 13:00 UTC today
        for p in pending_next_day:
            at = datetime(d.year, d.month, d.day, 13, 0, tzinfo=timezone.utc)
            p["source_publish_time"] = iso(at)
            emit(p, at + timedelta(milliseconds=100), month)
        pending_next_day = []
        z_idx = r.standard_normal(steps) * 1.5e-4 * np.sqrt(dt)
        bad_slots = {(int(r.integers(n)), int(r.integers(steps))) for _ in range(r.poisson(2))}
        late_slots = {(int(r.integers(n)), int(r.integers(steps))) for _ in range(r.poisson(5))}
        for k in range(steps):
            V *= np.exp(beta * z_idx[k] + sig * np.sqrt(dt) * r.standard_normal(n))
            t = t0 + timedelta(seconds=k * dt)
            for e in range(n):
                seq += 1
                good = float(V[e] * (1 + r.normal(0, 0.5) * 1e-4))
                fid = f"h-{d.isoformat()}-{master[e]['etf_id']}-{seq}"
                rec = {"fact_event_id": fid, "etf_id": master[e]["etf_id"], "fact_type": "INAV",
                       "effective_time": iso(t), "value": round(good, 6), "ca_type": None,
                       "source_publish_time": iso(t + timedelta(milliseconds=200)), "restates": None}
                if (e, k) in bad_slots:
                    bad = good * (1 + float(r.choice([-1, 1]) * r.uniform(0.01, 0.02)))
                    rec["value"] = round(bad, 6)
                    emit(rec, t + timedelta(milliseconds=300), month)
                    delay = float(r.uniform(20, 300))
                    seq += 1
                    fix = dict(rec, fact_event_id=f"{fid}-r", value=round(good, 6), restates=fid,
                               source_publish_time=iso(t + timedelta(seconds=delay)))
                    emit(fix, t + timedelta(seconds=delay, milliseconds=100), month)
                    faults.append(("BAD_INAV_RESTATED", rec["etf_id"], "INAV", t, fid, fix["fact_event_id"], delay, bad, good))
                elif (e, k) in late_slots:
                    delay = float(r.uniform(30, 600))
                    emit(rec, t + timedelta(seconds=delay), month)
                    faults.append(("LATE_INAV", rec["etf_id"], "INAV", t, fid, None, delay, None, good))
                else:
                    emit(rec, t + timedelta(milliseconds=300), month)
        close = t0 + timedelta(seconds=(steps - 1) * dt)
        for e in range(n):
            seq += 1
            nav = float(V[e])
            fid = f"h-{d.isoformat()}-{master[e]['etf_id']}-nav-{seq}"
            rec = {"fact_event_id": fid, "etf_id": master[e]["etf_id"], "fact_type": "NAV", "effective_time": iso(close),
                   "value": round(nav, 6), "ca_type": None,
                   "source_publish_time": iso(close + timedelta(minutes=45)), "restates": None}
            if di in nav_restate and e == (di * 7) % n:
                bad = nav * (1 + float(r.choice([-1, 1]) * r.uniform(0.005, 0.01)))
                rec["value"] = round(bad, 6)
                emit(rec, close + timedelta(minutes=45, milliseconds=100), month)
                pending_next_day.append(dict(rec, fact_event_id=f"{fid}-r", value=round(nav, 6), restates=fid))
                faults.append(("NAV_RESTATED", rec["etf_id"], "NAV", close, fid, f"{fid}-r", None, bad, nav))
            else:
                emit(rec, close + timedelta(minutes=45, milliseconds=100), month)
            if ca_next[e] == di:
                ca_next[e] = di + int(r.integers(58, 68))
                seq += 1
                ca = {"fact_event_id": f"h-{d.isoformat()}-{master[e]['etf_id']}-ca-{seq}", "etf_id": master[e]["etf_id"],
                      "fact_type": "CA", "effective_time": iso(t0), "value": None, "ca_type": "DIVIDEND",
                      "source_publish_time": iso(t0 + timedelta(milliseconds=200)), "restates": None}
                emit(ca, t0 + timedelta(milliseconds=300), month)

        last_of_month = di == len(days) - 1 or days[di + 1].strftime("%Y-%m") != month
        if last_of_month:
            data_path = f"{a.out}/{month}.jsonl"
            man_path = f"{a.out}/{month}.manifest.json"
            recs = sorted(month_recs.pop(month, []), key=lambda x: (x[0], x[1]["fact_event_id"]))
            if os.path.exists(data_path) and os.path.exists(man_path):
                skipped.append(month)
                continue
            c = Counter()
            planted = {f[4] for f in faults} | {f[5] for f in faults if f[5]}
            rc = np.random.default_rng([a.seed, di])         # own RNG per month: skipping a month changes nothing else
            with open(data_path, "w") as fh:
                for _, rec in recs:
                    if rec["fact_event_id"] not in planted and rc.random() < a.invalid_rate:
                        line, code = corrupt(rec, rc)
                        c[f"invalid:{code}"] += 1
                    else:
                        line = json.dumps(rec)
                        c["valid"] += 1
                        c[f"valid:{rec['fact_type']}"] += 1
                        if rec["restates"]:
                            c["valid:restatements"] += 1
                    fh.write(line + "\n")
            rows = sum(v for k, v in c.items() if k == "valid" or k.startswith("invalid:"))
            manifest = {"file": f"{month}.jsonl", "rows": rows, "valid": c["valid"],
                        "invalid": rows - c["valid"], "counts": dict(sorted(c.items()))}
            with open(man_path, "w") as fh:                  # written last: the file set is complete
                json.dump(manifest, fh)
            totals.update(c)
            written.append(month)

    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    spark.createDataFrame(
        [(f, e, ft, t, fid, rb, dl, b, g) for f, e, ft, t, fid, rb, dl, b, g in faults],
        "fault string, etf_id string, fact_type string, effective_time timestamp, fact_event_id string, "
        "restated_by string, delay_s double, bad_value double, good_value double",
    ).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(a.ground_truth_table)
    print(json.dumps({"task": "generate_history", "trading_days": len(days), "first_day": days[0].isoformat(),
                      "last_day": days[-1].isoformat(), "months_written": written, "months_skipped": skipped,
                      "faults": dict(Counter(f[0] for f in faults)), "records": dict(sorted(totals.items()))}))


if __name__ == "__main__":
    main()
