import json

from h2mi.cli import main


def test_version(capsys):
    assert main(["version"]) == 0
    assert capsys.readouterr().out.strip()


def test_config_check_json(examples, capsys):
    rc = main(["--json", "config", "check", "--env", str(examples / "env.yaml"),
               "--table", str(examples / "tables" / "payments.txn_daily.yaml")])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["tables"][0]["target"].endswith(".payments.txn_daily")


def test_ddl_plan_offline(examples, capsys):
    rc = main(["ddl", "plan", "--env", str(examples / "env.yaml"),
               "--table", str(examples / "tables" / "payments.txn_daily.yaml"),
               "--columns", "txn_id:bigint,account_id:bigint,amount:decimal(14,2),qty:tinyint,txn_date:string"])
    out = capsys.readouterr().out
    assert rc == 0
    assert "CLUSTER BY (`txn_date`, `txn_id`)" in out and "__h2mi_stg_txn_daily" in out
    assert "-- [AUTO_MAP] qty tinyint" in out and "GRANT" in out


def test_ddl_plan_blocks_on_redesign(examples, capsys):
    rc = main(["ddl", "plan", "--env", str(examples / "env.yaml"),
               "--table", str(examples / "tables" / "payments.txn_daily.yaml"),
               "--columns", "txn_id:bigint,u:uniontype<int,string>"])
    assert rc == 4 and "NOT loadable" in capsys.readouterr().out


def test_every_command_is_wired():
    import pytest

    from h2mi.cli import build_parser

    ap = build_parser()
    a = ap.parse_args(["sync", "--env", "e.yaml", "--table", "t.yaml", "--dry-run"])
    assert a.cmd == "sync" and a.dry_run and not a.auto_restore
    assert ap.parse_args(["backfill", "--env", "e", "--table", "t", "--partitions", "dt=1"]).partitions == ["dt=1"]
    assert ap.parse_args(["restore", "--env", "e", "--table", "t", "--to-cycle", "3"]).to_cycle == 3
    assert ap.parse_args(["state", "maintain", "--env", "e"]).sub == "maintain"
    assert ap.parse_args(["mirror", "--env", "e", "--since", "2026-11-01T00:00:00+00:00"]).since
    assert ap.parse_args(["doctor", "--env", "e", "--no-spark"]).no_spark
    with pytest.raises(SystemExit):
        ap.parse_args(["sync", "--env", "e"])                    # --table is required
    with pytest.raises(SystemExit):
        ap.parse_args(["backfill", "--env", "e", "--table", "t"])   # --partitions is required


def test_doctor_without_network(examples, monkeypatch, capsys):
    """doctor reports every failure with a hint and exits 1; nothing is raised (DNS fails for the placeholder host)."""
    from h2mi import doctor as dr

    monkeypatch.setattr(dr, "dns", lambda host: (_ for _ in ()).throw(OSError("[Errno 8] nodename nor servname")))
    monkeypatch.setattr(dr, "tls", lambda host: (_ for _ in ()).throw(TimeoutError("timed out")))
    rc = main(["--json", "doctor", "--env", str(examples / "env.yaml"), "--no-spark"])
    out = json.loads(capsys.readouterr().out)
    assert rc == 1 and not out["ok"]
    by = {c["name"]: c for c in out["checks"]}
    assert "DNS" in by["dns"]["hint"] and "443" in by["tls"]["hint"]
    assert {"token:ddl-admin", "token:sync:payments"} <= set(by)
