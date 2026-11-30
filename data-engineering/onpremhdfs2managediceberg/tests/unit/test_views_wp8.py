"""WP8: dashboard / alert / audit SQL text (OPS-08, OPS-09, AUD-05)."""
from h2mi.audit import views


def test_queries_render_completely():
    d = views.dashboard_sql("cat.h2mi_ctl", 12)
    a = views.alert_sql("cat.h2mi_ctl", 12)
    assert set(d) >= {"freshness", "open_failures", "backlog", "throughput_daily", "download_estimates_daily"}
    assert set(a) == {"cycle_failed", "blocked", "source_snapshot_expired", "lag_over_sla"}
    assert not any("INTERVAL 1 DAY" in q for q in a.values())             # state conditions, not time windows
    for q in [*d.values(), *a.values(), *views.audit_view_statements("cat.h2mi_ctl")]:
        assert "{" not in q.replace("{ctl}", "") and "cat.h2mi_ctl." in q
    assert "> 12.0" in d["freshness"] and "WHERE over_sla" in a["lag_over_sla"]
    av = views.audit_view_statements("c.s", 6)[0]
    assert "system.access.audit" in av and "IN (r.sync_sp, r.ddl_sp)" in av and "INTERVAL 6 HOURS" in av
    assert "WHERE rn = 1" in av and "a.event_date BETWEEN" in av
