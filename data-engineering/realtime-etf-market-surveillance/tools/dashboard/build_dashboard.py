"""Builds dashboard.json for the ETF surveillance demo. Usage: python3 build_dashboard.py > dashboard.json"""
import json

from datasets import DS


def lines(sql):
    return [ln + "\n" for ln in sql.strip().splitlines()]


def text(name, md, x, y, w, h):
    return {"widget": {"name": name, "multilineTextboxSpec": {"lines": md}}, "position": {"x": x, "y": y, "width": w, "height": h}}


def counter(name, ds, expr, fname, title, x, y, fmt=None, desc=None):
    enc = {"fieldName": fname, "displayName": title}
    if fmt:
        enc["format"] = fmt
        if fmt is SEC:
            enc["formatTemplate"] = "{{@formatted}} s"
    frame = {"showTitle": True, "title": title}
    if desc:
        frame.update(description=desc, showDescription=True)
    return {"widget": {"name": name, "queries": [{"name": "main_query", "query": {
        "datasetName": ds, "fields": [{"name": fname, "expression": expr}], "disaggregated": False}}],
        "spec": {"version": 2, "widgetType": "counter", "encodings": {"value": enc}, "frame": frame}},
        "position": {"x": x, "y": y, "width": 3, "height": 3}}


def table(name, ds, cols, title, x, y, w, h):
    return {"widget": {"name": name, "queries": [{"name": "main_query", "query": {
        "datasetName": ds, "fields": [{"name": c, "expression": f"`{c}`"} for c, _ in cols], "disaggregated": True}}],
        "spec": {"version": 2, "widgetType": "table",
                 "encodings": {"columns": [{"fieldName": c, "displayName": d} for c, d in cols]},
                 "frame": {"showTitle": True, "title": title}}},
        "position": {"x": x, "y": y, "width": w, "height": h}}


PRIORITY_COLORS = [{"value": "1-Critical", "color": "#D55E00"}, {"value": "2-High", "color": "#E69F00"},
                   {"value": "3-Medium", "color": "#0072B2"}, {"value": "4-Low", "color": "#999999"}]
PCT = {"type": "number-percent", "decimalPlaces": {"type": "max", "places": 1}}
SEC = {"type": "number-plain", "decimalPlaces": {"type": "max", "places": 2}}

alerts_page = [
    text("title", ["# ETF market surveillance: alerts and latency\n", "\n",
                   "Hot path: Kafka -> SDP etf_hot (ForEachBatch) -> etf-alerts. Latency = source event arrival -> alert "
                   "published, both Kafka broker timestamps. Synthetic benchmark feed with injected anomalies, one session per "
                   "etf_session run."], 0, 0, 12, 2),
    {"widget": {"name": "filter_session", "queries": [
        {"name": "q_alerts_run", "query": {"datasetName": "ds_alerts", "fields": [{"name": "run_id", "expression": "`run_id`"}], "disaggregated": False}},
        {"name": "q_latency_run", "query": {"datasetName": "ds_latency", "fields": [{"name": "run_id", "expression": "`run_id`"}], "disaggregated": False}}],
        "spec": {"version": 2, "widgetType": "filter-multi-select",
                 "encodings": {"fields": [{"fieldName": "run_id", "displayName": "Session", "queryName": "q_alerts_run"},
                                          {"fieldName": "run_id", "displayName": "Session", "queryName": "q_latency_run"}]},
                 "frame": {"showTitle": True, "title": "Session (producer run)"}}},
     "position": {"x": 0, "y": 2, "width": 12, "height": 1}},
    counter("kpi_raised", "ds_alerts", "SUM(`is_raised`)", "sum(is_raised)", "Alerts raised", 0, 3),
    counter("kpi_avg_latency", "ds_alerts", "AVG(`raised_latency_s`)", "avg(raised_latency_s)", "Avg alert latency", 3, 3, SEC),
    counter("kpi_max_latency", "ds_alerts", "MAX(`raised_latency_s`)", "max(raised_latency_s)", "Max alert latency", 6, 3, SEC,
            desc="Over every raised alert in the selected sessions"),
    counter("kpi_under_10", "ds_alerts", "AVG(`raised_under_10s`)", "avg(raised_under_10s)", "Alerts under 10 s", 9, 3, PCT),
    {"widget": {"name": "latency_trend", "queries": [{"name": "main_query", "query": {
        "datasetName": "ds_latency", "fields": [{"name": "minute_of_session", "expression": "`minute_of_session`"},
                                                {"name": "p99_s", "expression": "`p99_s`"},
                                                {"name": "session", "expression": "`session`"}],
        "disaggregated": True}}],
        "spec": {"version": 3, "widgetType": "line", "encodings": {
            "x": {"fieldName": "minute_of_session", "scale": {"type": "quantitative"}, "displayName": "Minute of session"},
            "y": {"fieldName": "p99_s", "scale": {"type": "quantitative"}, "displayName": "p99 latency (s)"},
            "color": {"fieldName": "session", "scale": {"type": "categorical"}, "displayName": "Session"}},
            "frame": {"showTitle": True, "title": "Every scored event: p99 price arrival -> decision logged (s), per minute",
                      "description": "Upper bound: the inference log is published after alerts and SHAP. Bursts are 4x the steady rate.",
                      "showDescription": True}}},
     "position": {"x": 0, "y": 6, "width": 12, "height": 5}},
    {"widget": {"name": "alerts_by_type", "queries": [{"name": "main_query", "query": {
        "datasetName": "ds_alerts", "fields": [{"name": "alert_type", "expression": "`alert_type`"},
                                               {"name": "sum(is_raised)", "expression": "SUM(`is_raised`)"},
                                               {"name": "priority_label", "expression": "`priority_label`"}],
        "disaggregated": False}}],
        "spec": {"version": 3, "widgetType": "bar", "encodings": {
            "y": {"fieldName": "alert_type", "scale": {"type": "categorical"}, "displayName": "Alert type"},
            "x": {"fieldName": "sum(is_raised)", "scale": {"type": "quantitative"}, "displayName": "Raised"},
            "color": {"fieldName": "priority_label", "scale": {"type": "categorical", "mappings": PRIORITY_COLORS},
                      "displayName": "Priority"}},
            "frame": {"showTitle": True, "title": "Raised alerts by type and priority"}}},
     "position": {"x": 0, "y": 11, "width": 6, "height": 5}},
    {"widget": {"name": "alerts_over_time", "queries": [{"name": "main_query", "query": {
        "datasetName": "ds_alerts", "fields": [{"name": "minute_of_session", "expression": "`minute_of_session`"},
                                               {"name": "sum(is_raised)", "expression": "SUM(`is_raised`)"},
                                               {"name": "alert_type", "expression": "`alert_type`"}],
        "disaggregated": False}}],
        "spec": {"version": 3, "widgetType": "bar", "encodings": {
            "x": {"fieldName": "minute_of_session", "scale": {"type": "quantitative"}, "displayName": "Minute of session"},
            "y": {"fieldName": "sum(is_raised)", "scale": {"type": "quantitative"}, "displayName": "Raised"},
            "color": {"fieldName": "alert_type", "scale": {"type": "categorical"}, "displayName": "Alert type"}},
            "frame": {"showTitle": True, "title": "Raised alerts per minute of session (all selected sessions)"}}},
     "position": {"x": 6, "y": 11, "width": 6, "height": 5}},
    table("alert_events", "ds_alerts", [
        ("event_time", "Event time"), ("source", "Source"), ("event_type", "Event"), ("alert_type", "Type"), ("priority_label", "Priority"),
        ("etf_id", "ETF"), ("venue", "Venue"), ("premium_bps", "Premium (bps)"), ("expected_premium_bps", "Expected (bps)"),
        ("residual_z", "z"), ("anomaly_score", "Anomaly"), ("reasons", "Reason codes"), ("shap_reasons", "SHAP reason codes"),
        ("raised_latency_s", "Latency (s)"), ("inav_used", "iNAV used"), ("run_id", "Session")],
        "Alert history (gold_alert_history, Iceberg-readable)", 0, 16, 12, 8),
]

corr_page = [
    text("corr_title", ["# Corrections and replays (etf_reconcile)\n", "\n",
                        "etf_reconcile re-runs the hot path's own code for complete windows: restated or late-ingested facts "
                        "(data_correction, on current beliefs) and prices the hot path never evaluated (recovery, on facts as "
                        "known). Differences are published to etf-alerts as labeled replay events with the original alert_id; "
                        "originals are never changed."], 0, 0, 12, 2),
    counter("kpi_retracted", "ds_replays", "SUM(`is_retracted`)", "sum(is_retracted)", "Retracted", 0, 2,
            desc="Raised on facts as known; not on corrected facts"),
    counter("kpi_recovered", "ds_replays", "SUM(`is_recovered`)", "sum(is_recovered)", "Recovered (missed in gap)", 3, 2,
            desc="Raised by a recovery replay"),
    counter("kpi_raised_corr", "ds_replays", "SUM(`is_raised_on_correction`)", "sum(is_raised_on_correction)",
            "Raised on corrected facts", 6, 2),
    counter("kpi_updated", "ds_replays", "SUM(`is_updated`)", "sum(is_updated)", "Updated by a replay", 9, 2),
    {"widget": {"name": "replay_by_reason", "queries": [{"name": "main_query", "query": {
        "datasetName": "ds_replays", "fields": [{"name": "event_type", "expression": "`event_type`"},
                                                {"name": "count(event_id)", "expression": "COUNT(`event_id`)"},
                                                {"name": "replay_reason", "expression": "`replay_reason`"}],
        "disaggregated": False}}],
        "spec": {"version": 3, "widgetType": "bar", "encodings": {
            "x": {"fieldName": "event_type", "scale": {"type": "categorical"}, "displayName": "Replay event"},
            "y": {"fieldName": "count(event_id)", "scale": {"type": "quantitative"}, "displayName": "Events"},
            "color": {"fieldName": "replay_reason", "scale": {"type": "categorical"}, "displayName": "Reason"}},
            "frame": {"showTitle": True, "title": "Replay events by type and reason"}}},
     "position": {"x": 0, "y": 5, "width": 6, "height": 5}},
    text("corr_notes", ["### How to read this\n", "\n",
                        "**restatement**: the source re-sent a value for the same iNAV effective time.\n", "\n",
                        "**ingestion_late**: published on time by the source, but reached our pipeline late.\n", "\n",
                        "**hot_path_gap**: prices that were consumed but never evaluated (injected gap).\n", "\n",
                        "Replay latency = triggering fact arrival (or last unevaluated price) to the replay event on Kafka."],
         6, 5, 6, 5),
    table("replay_events", "ds_replays", [
        ("event_type", "Event"), ("replay_type", "Replay type"), ("replay_reason", "Reason"), ("alert_type", "Type"),
        ("etf_id", "ETF"), ("venue", "Venue"), ("priority", "Priority"), ("inav_before", "iNAV before"),
        ("inav_after", "iNAV after"), ("replay_window_start", "Window start"), ("replay_latency_s", "Replay latency (s)"),
        ("original_event_id", "Original event"), ("event_id", "Replay event_id")],
        "Replay events on etf-alerts (gold_alert_history)", 0, 10, 12, 7),
    table("replay_runs", "ds_replay_runs", [
        ("replay_type", "Type"), ("reason", "Reason"), ("etf_id", "ETF"), ("fact_type", "Fact"),
        ("window_start", "Window start"), ("window_end", "Window end"), ("n_raised", "Raised"), ("n_updated", "Updated"),
        ("n_retracted", "Retracted"), ("n_unchanged", "Unchanged"), ("n_gap_events", "Gap prices"),
        ("n_asknown_mismatch", "As-known mismatches"), ("run_at", "Reconciled at")],
        "Reconciled windows (etf_replay_runs manifest)", 0, 17, 12, 7),
    table("restated_facts", "ds_restated", [
        ("etf_id", "ETF"), ("effective_time", "Effective time"), ("inav_value", "iNAV"), ("status", "Status"),
        ("arrived_at", "Arrived"), ("believed_from", "Believed from"), ("believed_until", "Believed until"),
        ("valid_until", "Valid until (business time)"), ("restates", "Restates")],
        "Restated iNAVs in silver_etf_facts (bitemporal AUTO CDC)", 0, 24, 12, 7),
]

dash = {
    "datasets": [{"name": k, "displayName": k, "queryLines": lines(v)} for k, v in DS.items()],
    "pages": [
        {"name": "alerts", "displayName": "Alerts & latency", "pageType": "PAGE_TYPE_CANVAS", "layoutVersion": "GRID_V1",
         "layout": alerts_page},
        {"name": "corrections", "displayName": "Corrections & replays", "pageType": "PAGE_TYPE_CANVAS",
         "layoutVersion": "GRID_V1", "layout": corr_page},
    ],
    "uiSettings": {"theme": {
        "canvasBackgroundColor": {"light": "#FCFCFC", "dark": "#1F272D"},
        "widgetBackgroundColor": {"light": "#FFFFFF", "dark": "#11171C"},
        "widgetBorderColor": {"light": "#FFFFFF", "dark": "#11171C"},
        "fontColor": {"light": "#11171C", "dark": "#E8ECF0"},
        "selectionColor": {"light": "#2272B4", "dark": "#8ACAFF"},
        "visualizationColors": ["#0072B2", "#E69F00", "#009E73", "#CC79A7", "#D55E00", "#56B4E9", "#F0E442"],
        "widgetHeaderAlignment": "LEFT"}},
}
print(json.dumps(dash, indent=1))
