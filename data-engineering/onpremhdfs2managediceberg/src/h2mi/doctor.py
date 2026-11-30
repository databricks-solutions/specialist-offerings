"""`h2mi doctor`: connectivity and version preflight before first use (design §9.1, SEC-01, SEC-05, SEC-09, VER-01).

Checks, in order (each independent; all run, the report lists every failure with a hint):
    dns          the workspace host resolves
    tls          a TLS handshake to host:443 (proxy / TLS inspection show up here)
    token        OAuth M2M for the sync SP (and ddl-admin): `current_user.me()`
    warehouse    `SELECT 1` on the migration warehouse as the sync SP (CAN USE, SEC-10)
    load_table   loadTable over IRC for each configured target (EXTERNAL USE SCHEMA, grants)
    vended_creds manifests read through vended credentials (`<t>.files`: the REST loadTable response carries the
                 metadata, the manifests come from S3: egress, KMS)
    versions     Iceberg runtime >= 1.11 and not 1.8.x, session time zone UTC, token-exchange disabled
The error text of each failure is classified into a hint (`explain`): IP access list, missing EXTERNAL USE SCHEMA,
permissions, expired token / wrong Iceberg, DNS / proxy. Secrets are never printed.
"""
from __future__ import annotations

from dataclasses import dataclass

HINTS = (
    (("IP ACL", "blocked by Databricks IP ACL", "Source IP address", "not allowed by IP"),
     "the egress IP is not on the workspace IP access list (or the change is still propagating: retry in minutes, "
     "SEC-09)"),
    (("EXTERNAL USE SCHEMA", "EXTERNAL_USE_SCHEMA"),
     "grant EXTERNAL USE SCHEMA on the target schema to the sync SP (DDL-08; `h2mi ddl apply` issues it)"),
    (("PERMISSION_DENIED", "does not have", "Forbidden", "403"), "the principal lacks a grant on the object (DDL-08)"),
    (("ExpiredToken", "token has expired"), "expired S3 token: Iceberg < 1.11 or a static token (VER-01)"),
    (("requested_token_type", "token-exchange"), "set token-exchange-enabled=false on the uc catalog (§5.2, SEC-01)"),
    (("Name or service not known", "nodename nor servname", "getaddrinfo", "UnknownHost"),
     "DNS: the host does not resolve from this node (proxy / resolver)"),
    (("CERTIFICATE_VERIFY_FAILED", "SSLError", "certificate"), "TLS: a proxy re-signs traffic; trust its CA"),
    (("TABLE_OR_VIEW_NOT_FOUND", "NoSuchTable"), "the target does not exist yet: run `h2mi ddl apply`"),
    (("timed out", "Timeout", "Connection refused"), "no route to the host on 443 (firewall / PrivateLink)"),
)


def explain(msg: str) -> str | None:
    for needles, hint in HINTS:
        if any(n in msg for n in needles):
            return hint
    return None


@dataclass
class Check:
    name: str
    ok: bool
    detail: str = ""
    hint: str | None = None


def _cause(text: str) -> str:
    """The informative line of an error: py4j wraps Java exceptions in 'An error occurred while calling o35.sql.',
    the cause follows on later lines (`: org.apache.iceberg...Exception: ...`)."""
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    for ln in lines:
        if not ln.startswith(("An error occurred while calling", "at ", "Traceback")):
            return ln.lstrip(": ")[:300]
    return lines[0][:300] if lines else ""


def run_check(name: str, fn) -> Check:
    try:
        detail = fn()
        return Check(name, True, str(detail or "ok"))
    except Exception as e:  # noqa: BLE001  every failure is reported, never raised
        full = f"{type(e).__name__}: {e}"
        return Check(name, False, f"{type(e).__name__}: {_cause(str(e))}", explain(full))


def dns(host: str):
    import socket

    h = host.split("//")[-1].strip("/")
    return ",".join(sorted({a[4][0] for a in socket.getaddrinfo(h, 443)}))


def tls(host: str, timeout: float = 10.0):
    import socket
    import ssl

    h = host.split("//")[-1].strip("/")
    with socket.create_connection((h, 443), timeout=timeout) as raw:
        with ssl.create_default_context().wrap_socket(raw, server_hostname=h) as s:
            return s.version()


def versions(spark) -> str:
    from .spark.session import ICEBERG_MIN, iceberg_runtime_version

    v = iceberg_runtime_version(spark)
    nums = tuple(int(x) for x in v.split(" ")[0].split(".")[:3]) if v[:1].isdigit() else None
    if nums is None:
        raise RuntimeError(f"Iceberg runtime version unknown ({v}): is the iceberg-spark-runtime jar on the classpath?")
    if nums < ICEBERG_MIN or nums[:2] == (1, 8):
        raise RuntimeError(f"Iceberg {v}: needs >= 1.11 and never 1.8.x (ExpiredToken on long writes, VER-01)")
    tz = spark.conf.get("spark.sql.session.timeZone", None)
    if tz != "UTC":
        raise RuntimeError(f"spark.sql.session.timeZone={tz}, not UTC (DT-02)")
    tx = spark.conf.get("spark.sql.catalog.uc.token-exchange-enabled", None)
    if tx not in (None, "false"):
        raise RuntimeError("token-exchange-enabled is not false: requested_token_type is empty (SEC-01)")
    return f"iceberg {v}, spark {spark.version}, tz UTC"


def report(checks: list[Check]) -> dict:
    return {"ok": all(c.ok for c in checks),
            "checks": [{"name": c.name, "ok": c.ok, "detail": c.detail, "hint": c.hint} for c in checks]}
