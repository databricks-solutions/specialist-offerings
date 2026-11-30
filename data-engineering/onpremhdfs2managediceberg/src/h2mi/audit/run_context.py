"""Run context: who / where / what for every run -> run_events STARTED / SUCCEEDED / FAILED (§8.11, AUD-01, AUD-02).

Captured at start: Kerberos principal and real (proxy) user from the driver's UGI, OS user, host, YARN application
id, the scheduler's run id (env var name from config, default RUN_ID), egress IP (configured; never probed against
an external service), the SP application ids, versions, config hash, session TZ and CHAR padding. Every field is
best effort: a missing one is recorded as None, it never stops the run. Secrets are never part of the context.
"""
from __future__ import annotations

import getpass
import os
import socket
import uuid
from dataclasses import asdict, dataclass

from .. import __version__


@dataclass
class RunContext:
    run_id: str
    command: str
    env: str | None = None
    config_hash: str | None = None
    kerberos_principal: str | None = None
    real_user: str | None = None
    os_user: str | None = None
    host: str | None = None
    yarn_app_id: str | None = None
    scheduler_run_id: str | None = None
    egress_ip: str | None = None
    sync_sp: str | None = None
    ddl_sp: str | None = None
    spark_version: str | None = None
    iceberg_version: str | None = None
    session_tz: str | None = None
    char_padding: str | None = None
    h2mi_version: str = __version__

    def event(self, status: str, details: str | None = None, table_id: str | None = None) -> dict:
        from ..state.events import event

        d = asdict(self)
        d.pop("run_id")
        return event("run_events", self.run_id, status=status, details=details, table_id=table_id, **d)


def _ugi(spark) -> tuple[str | None, str | None]:
    try:
        ugi = spark._jvm.org.apache.hadoop.security.UserGroupInformation.getCurrentUser()
        real = ugi.getRealUser()
        return str(ugi.getUserName()), (str(real.getUserName()) if real is not None else None)
    except Exception:  # noqa: BLE001
        return None, None


def _conf(spark, key: str) -> str | None:
    try:
        return spark.conf.get(key, None)
    except Exception:  # noqa: BLE001
        return None


def capture(command: str, *, spark=None, env=None, config_hash: str | None = None, sync_sp: str | None = None,
            scheduler_env: str = "RUN_ID", egress_ip: str | None = None, run_id: str | None = None,
            environ: dict | None = None) -> RunContext:
    environ = os.environ if environ is None else environ
    try:
        os_user = getpass.getuser()
    except Exception:  # noqa: BLE001
        os_user = environ.get("USER")
    ctx = RunContext(run_id=run_id or str(uuid.uuid4()), command=command, env=getattr(env, "env", None),
                     config_hash=config_hash, os_user=os_user, host=socket.gethostname(),
                     scheduler_run_id=environ.get(scheduler_env), egress_ip=egress_ip, sync_sp=sync_sp,
                     ddl_sp=getattr(getattr(getattr(env, "principals", None), "ddl_admin", None), "client_id", None))
    if spark is not None:
        ctx.kerberos_principal, ctx.real_user = _ugi(spark)
        try:
            ctx.yarn_app_id = spark.sparkContext.applicationId
            ctx.spark_version = spark.version
        except Exception:  # noqa: BLE001
            pass
        from ..spark.session import iceberg_runtime_version

        ctx.iceberg_version = iceberg_runtime_version(spark)
        ctx.session_tz = _conf(spark, "spark.sql.session.timeZone")
        ctx.char_padding = _conf(spark, "spark.sql.readSideCharPadding")
    return ctx
