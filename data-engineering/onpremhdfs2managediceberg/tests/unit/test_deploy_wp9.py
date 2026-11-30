"""WP9: the spark-submit line (VER-03, VER-05, SEC-02, SEC-08, OPS-02) and the Spark 4 read API rule."""
import pathlib

import pytest

from h2mi.config import load_env
from h2mi.deploy import DRIVER, submit_args, submit_command
from h2mi.util.errors import ConfigError

ROOT = pathlib.Path(__file__).resolve().parents[2]


def test_submit_line(examples):
    env = load_env(examples / "env.yaml")
    env.runtime.kerberos_principal, env.runtime.kerberos_keytab = "<svc>@<REALM>", "<keytab-path>"
    args = submit_args(env, ["sync", "--env", "conf/env.yaml", "--table", "a/t.yaml", "b/t.yaml"])
    line = " ".join(args)
    assert args[:7] == ["spark-submit", "--master", "yarn", "--deploy-mode", "client", "--queue", "h2mi"]
    assert "--principal <svc>@<REALM> --keytab <keytab-path>" in line
    assert "iceberg-spark-runtime-4.1_2.13:1.12.0" in line and "iceberg-aws-bundle:1.12.0" in line
    assert "iceberg-hive-metastore" not in line                                     # bundled in the runtime jar
    assert "--archives h2mi_env.tar.gz#env" in line and "spark.sql.session.timeZone=UTC" in line
    assert "spark.yarn.maxAppAttempts=1" in line and "spark.pyspark.driver.python=python3" in line
    assert line.endswith("h2mi_driver.py sync --env conf/env.yaml --table a/t.yaml b/t.yaml")   # paths as given
    assert "--files" not in line
    confs = [args[i + 1] for i, a in enumerate(args) if a == "--conf"]
    assert any(c.startswith("spark.redaction.regex=") for c in confs)              # the redaction pattern is set ...
    leaked = [c for c in confs if not c.startswith("spark.redaction.regex=")
              and any(x in c.lower() for x in ("secret", "credential", "token", "password"))]
    assert leaked == []                                                            # ... and nothing secret is (SEC-02)
    env.runtime.jars = ["/opt/jars/iceberg-spark-runtime.jar"]
    offline = " ".join(submit_args(env, ["sync"]))
    assert "--jars /opt/jars/iceberg-spark-runtime.jar" in offline and "--packages" not in offline
    env.runtime.jars = []
    env.runtime.extra_conf = {"spark.x.token": "abc"}
    with pytest.raises(ConfigError, match="SEC-02"):
        submit_args(env, ["sync"])
    env.runtime.extra_conf = {"spark.x": "vault:secret/x#y"}
    with pytest.raises(ConfigError, match="SEC-02"):
        submit_args(env, ["sync"])
    env.runtime.extra_conf = {}
    env.runtime.profile = "spark35"
    assert "iceberg-spark-runtime-3.5_2.12" in submit_command(env, ["sync"])
    env.runtime.kerberos_keytab = None
    with pytest.raises(ConfigError, match="SEC-08"):
        submit_args(env, ["sync"])
    env.runtime.kerberos_principal = None
    env.runtime.iceberg_version = "1.8.1"
    with pytest.raises(ValueError, match="1.8"):
        submit_args(env, ["sync"])                                                  # VER-01 / VER-02
    assert DRIVER == "h2mi_driver.py"


def test_cli_submit(examples, capsys, tmp_path):
    from h2mi.cli import main

    assert main(["submit", "--env", str(examples / "env.yaml"), "--write-driver", str(tmp_path), "sync", "--env",
                 str(examples / "env.yaml"), "--table", "t.yaml"]) == 0
    out = capsys.readouterr().out
    assert out.startswith("spark-submit ") and f"{(tmp_path / 'h2mi_driver.py').resolve()} sync --env" in out
    assert "from h2mi.cli import main" in (tmp_path / "h2mi_driver.py").read_text()


def test_no_spark4_removed_read_options():
    """VER-05: `.option("snapshot-id", ...)` was removed in Spark 4; time travel goes through VERSION AS OF."""
    hits = [p for p in (ROOT / "src").rglob("*.py") if '.option("snapshot-id", ' in p.read_text()]
    assert hits == []
