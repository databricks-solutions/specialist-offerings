"""Launch and packaging (design §5.1; VER-03, VER-05, SEC-02, SEC-08, OPS-01, OPS-02, NFR-09).

h2mi is an operator / scheduler CLI, so it runs in YARN **client** mode: the driver is the process on the edge node.
That is what makes the rest work (v0.3 change from the cluster-mode sketch in §5.1):
  * secrets resolve where the secret store's agent / credentials are (the edge node), never shipped (SEC-02)
  * the scheduler sees h2mi's exit codes (2 / 3 / 4 / 5) and the JSON result on stdout (OPS-01); in cluster mode
    spark-submit only returns 0 / 1 and the result lands in a container log
  * `--out` / `--state-dir` / `--inventory` paths and the yaml files are plain local paths, no --files shipping
  * the scheduler's run-id variable reaches the run context (AUD-01)
The executors get the packed environment through --archives. `spark.yarn.maxAppAttempts=1`: a run is never re-run
by YARN (the scheduler decides).

`submit_args` renders: queue (OPS-02), --principal / --keytab (SEC-08), executor env, --packages (or --jars for an
offline cluster), the mandatory conf (§5.2) + the `hms` catalog, the driver script, then the h2mi command line.
`extra_conf` that looks like it carries a secret is refused (configuration holds references only).
"""
from __future__ import annotations

import shlex

from .config.models import EnvConfig
from .spark.session import hms_catalog_conf, iceberg_packages, mandatory_conf
from .util.errors import ConfigError

DRIVER = "h2mi_driver.py"
_SECRETISH = ("secret", "credential", "password", "token")


def _check_extra(conf: dict[str, str]) -> None:
    bad = [k for k, v in conf.items() if any(x in k.lower() for x in _SECRETISH)
           or str(v).startswith(("vault:", "aws-sm:", "env:", "dbx-profile:"))]
    if bad:
        raise ConfigError(f"runtime.extra_conf must not carry secrets or secret references: {sorted(bad)} (SEC-02); "
                          "credentials are injected at runtime by spark.session.attach_uc")


def submit_args(env: EnvConfig, command: list[str], *, driver: str = DRIVER,
                char_policy: str = "preserve_padded") -> list[str]:
    r = env.runtime
    if bool(r.kerberos_principal) != bool(r.kerberos_keytab):
        raise ConfigError("runtime.kerberos_principal and runtime.kerberos_keytab go together (SEC-08)")
    _check_extra(r.extra_conf)
    args = ["spark-submit", "--master", "yarn", "--deploy-mode", "client", "--queue", r.yarn_queue,
            "--name", f"h2mi-{command[0] if command else 'run'}",
            "--driver-memory", r.driver_memory, "--executor-memory", r.executor_memory,
            "--num-executors", str(r.num_executors)]
    if r.kerberos_principal:
        args += ["--principal", r.kerberos_principal, "--keytab", r.kerberos_keytab]
    args += ["--archives", f"{r.env_archive}#env",
             "--conf", "spark.pyspark.python=./env/bin/python",              # executors: the shipped env
             "--conf", f"spark.pyspark.driver.python={r.driver_python}",     # driver: the edge node's env
             "--conf", f"spark.yarn.maxAppAttempts={int(r.max_app_attempts)}"]
    if r.jars:
        iceberg_packages(r.profile, r.iceberg_version)                       # the version gates still apply
        args += ["--jars", ",".join(r.jars)]
    else:
        args += ["--packages", ",".join(iceberg_packages(r.profile, r.iceberg_version))]
    conf = {**mandatory_conf(char_policy), **hms_catalog_conf(env.source.hms_uri), **r.extra_conf}
    for k, v in sorted(conf.items()):
        args += ["--conf", f"{k}={v}"]
    return args + [driver, *command]


def submit_command(env: EnvConfig, command: list[str], **kw) -> str:
    return " ".join(shlex.quote(a) for a in submit_args(env, command, **kw))


DRIVER_SOURCE = '''"""spark-submit entry point: `spark-submit ... h2mi_driver.py <h2mi command line>` (design §5.1)."""
import sys

from h2mi.cli import main

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
'''
