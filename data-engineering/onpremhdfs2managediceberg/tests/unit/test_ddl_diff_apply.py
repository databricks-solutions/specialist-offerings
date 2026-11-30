"""WP2: DDL diff (DDL-02, DDL-03), spec guard (DDL-16, L-17 shape), apply + manifest (DDL-12), aux statements (DDL-08,
DDL-09), collisions (DDL-11)."""
import pytest

from h2mi.config import effective, load_env, load_table
from h2mi.config.loader import check_collisions
from h2mi.config.models import Layout, TableConfig
from h2mi.dbx.statements import StatementError
from h2mi.ddl import apply as ap
from h2mi.ddl import diff as d
from h2mi.ddl import generate as g
from h2mi.scanner.classify import classify_columns
from h2mi.util.errors import BlockedError, ConfigError

COLS = [("txn_id", "bigint"), ("account_id", "bigint"), ("amount", "decimal(14,2)"), ("qty", "tinyint"),
        ("txn_date", "string"), ("meta", "struct<a:int,b:array<string>>")]


@pytest.fixture
def env(examples):
    return load_env(examples / "env.yaml")


@pytest.fixture
def keyed(env, examples):
    return effective(env, load_table(examples / "tables" / "payments.txn_daily.yaml"))


@pytest.fixture
def keyless(env, examples):
    return effective(env, load_table(examples / "tables" / "events.clicks_raw.yaml"))


def plans(cols=COLS, **kw):
    return classify_columns(cols, **kw)


def describe_rows(cols, cluster=(), parts=(), transforms=None):
    rows = [[n, t, None] for n, t in cols]
    if parts:
        rows += [["# Partition Information", "", ""], ["# col_name", "data_type", "comment"]]
        rows += [[p, dict(cols)[p], None] for p in parts] + [["", "", ""]]
    if transforms:
        rows += [["# Partitioning", "", ""]] + [[f"Part {i}", t, ""] for i, t in enumerate(transforms)] + [["", "", ""]]
    if cluster:
        rows += [["# Clustering Information", "", ""], ["# col_name", "data_type", "comment"]]
        rows += [[c, dict(cols)[c], None] for c in cluster] + [["", "", ""]]
    rows += [["# Detailed Table Information", "", ""], ["Provider", "iceberg", ""]]
    return rows


STG_EXTRA = [("_h2mi_change", "string"), ("_h2mi_row_hash", "bigint"), ("_h2mi_batch_id", "string")]
MI_COLS = [("txn_id", "bigint"), ("account_id", "bigint"), ("amount", "decimal(14,2)"), ("qty", "int"),
           ("txn_date", "string"), ("meta", "struct<a:int,b:array<string>>")]
MI_PROPS = [["format-version", "2"], ["write.merge.mode", "merge-on-read"], ["write.update.mode", "merge-on-read"],
            ["write.delete.mode", "merge-on-read"], ["delta.logRetentionDuration", "interval 30 days"],
            ["delta.deletedFileRetentionDuration", "interval 7 days"], ["some.uc.prop", "x"]]


class FakeStmts:
    """Statement API stand-in: DESCRIBE / SHOW TBLPROPERTIES answers per table, records everything else."""

    def __init__(self, tables=None, fail_on=None, on_create=None):
        self.tables, self.sql, self.fail_on = dict(tables or {}), [], fail_on
        self.on_create = dict(on_create or {})          # fq -> (describe rows, props) installed by its CREATE
        self.last_statement_id = None

    def execute(self, sql):
        self.sql.append(sql)
        self.last_statement_id = f"st-{len(self.sql)}"
        if self.fail_on and self.fail_on in sql:
            raise StatementError("FAILED: [PERMISSION_DENIED] nope")
        if sql.startswith("CREATE TABLE IF NOT EXISTS "):
            fq = sql.split()[5]
            if fq in self.on_create and fq not in self.tables:
                self.tables[fq] = self.on_create[fq]
            return []
        for verb in ("DESCRIBE TABLE EXTENDED ", "SHOW TBLPROPERTIES "):
            if sql.startswith(verb):
                fq = sql[len(verb):]
                if fq not in self.tables:
                    raise StatementError(f"FAILED: [TABLE_OR_VIEW_NOT_FOUND] The table {fq} cannot be found.")
                return self.tables[fq][0 if verb.startswith("DESCRIBE") else 1]
        return []


def test_canon_type_equates_ddl_and_describe_spellings():
    assert d.canon_type("STRUCT<`a`: INT, `B`: ARRAY<STRING>>") == d.canon_type("struct<a:int,b:array<string>>")
    assert d.canon_type("DECIMAL(14, 2)") == "decimal(14,2)" and d.canon_type("integer") == "int"
    assert d.canon_type("TIMESTAMP_NTZ") != d.canon_type("timestamp")


def test_expected_tables_keyed_has_staging_and_checks_columns(keyed):
    exp = d.expected_tables(keyed, plans())
    assert [x.role for x in exp] == ["target", "staging"]
    assert exp[0].spec == d.Spec(2, (), ("txn_date", "txn_id")) and exp[1].spec.partitioned_by == ("_h2mi_batch_id",)
    assert exp[0].props["write.merge.mode"] == "merge-on-read" and exp[0].props["format-version"] == "2"
    with pytest.raises(ConfigError, match="locality_column"):
        d.expected_tables(keyed, plans([("txn_id", "bigint")]))


def test_create_when_absent_then_noop(keyed):
    exp = d.expected_tables(keyed, plans())
    st = FakeStmts()
    p = d.plan_tables(st, exp)
    assert [x.action for x in p] == ["CREATE", "CREATE"] and p[0].statements[0].sql.startswith("CREATE TABLE IF NOT")
    tgt, stg = exp[0].fq, exp[1].fq
    st.tables[tgt] = (describe_rows(MI_COLS, cluster=["txn_date", "txn_id"]), MI_PROPS)
    st.tables[stg] = (describe_rows(MI_COLS + STG_EXTRA, parts=["_h2mi_batch_id"]), [["format-version", "2"]])
    assert [x.action for x in d.plan_tables(st, exp)] == ["NO-OP", "NO-OP"]


def test_additive_column_and_property_alter(keyed):
    exp = d.expected_tables(keyed, plans(COLS + [("channel", "string")]))[0]
    props = [r for r in MI_PROPS if r[0] != "delta.logRetentionDuration"]
    live = d.live_from_rows(exp.fq, describe_rows(MI_COLS, cluster=["txn_date", "txn_id"]), props)
    p = d.diff(exp, live)
    assert p.action == "ALTER-ADDITIVE"
    assert p.statements[0].sql == f"ALTER TABLE {exp.fq} ADD COLUMNS (`channel` STRING)"
    assert p.statements[1].sql == f"ALTER TABLE {exp.fq} SET TBLPROPERTIES ('delta.logRetentionDuration'='interval 30 days')"


def test_drift_on_dropped_column_type_change_and_layout(keyed):
    exp = d.expected_tables(keyed, plans())[0]
    dropped = d.live_from_rows(exp.fq, describe_rows(MI_COLS + [("old_col", "string")], cluster=["txn_date", "txn_id"]),
                               MI_PROPS)
    assert d.diff(exp, dropped).action == "DRIFT" and "old_col" in d.diff(exp, dropped).reasons[0]
    widened = [(n, "bigint" if n == "qty" else t) for n, t in MI_COLS]
    p = d.diff(exp, d.live_from_rows(exp.fq, describe_rows(widened, cluster=["txn_date", "txn_id"]), MI_PROPS))
    assert p.action == "DRIFT" and "type change" in p.reasons[0] and not p.statements


def test_spec_guard_catches_replace_table_over_irc(keyless):
    """L-17 shape: a V1 overwrite over IRC REPLACEs the table: same columns, no partition spec, v2 instead of v3."""
    exp = d.expected_tables(keyless, plans([("id", "bigint"), ("dt", "string")]))
    assert [x.role for x in exp] == ["target", "staging"] and exp[0].spec == d.Spec(3, ("dt",), ())
    good = d.live_from_rows(exp[0].fq, describe_rows([("id", "bigint"), ("dt", "string")], parts=["dt"]),
                            [["format-version", "3"]])
    d.assert_spec(exp[0].fq, exp[0].spec, good)
    replaced = d.live_from_rows(exp[0].fq, describe_rows([("id", "bigint"), ("dt", "string")]), [["format-version", "2"]])
    assert d.diff(exp[0], replaced).action == "DRIFT"
    with pytest.raises(BlockedError, match=r"table_replaced.*format-version 2 != expected 3.*partitioning \[\]"):
        d.assert_spec(exp[0].fq, exp[0].spec, replaced)
    with pytest.raises(BlockedError, match="table_missing"):
        d.assert_spec(exp[0].fq, exp[0].spec, None)
    transformed = d.live_from_rows(exp[0].fq, describe_rows([("id", "bigint"), ("dt", "string")], transforms=["dt"]),
                                   [["format-version", "3"]])
    assert transformed.spec.partitioned_by == ("dt",)


def test_unknown_live_format_version_is_a_note(keyless):
    exp = d.expected_tables(keyless, plans([("id", "bigint"), ("dt", "string")]))[0]
    live = d.live_from_rows(exp.fq, describe_rows([("id", "bigint"), ("dt", "string")], parts=["dt"]), [])
    p = d.diff(exp, live)
    assert p.action == "ALTER-ADDITIVE" and [s.sql.split(" SET ")[1][:13] for s in p.statements] == ["TBLPROPERTIES"]
    assert any("format-version not reported" in n for n in p.notes)


def test_fetch_live_schema_missing_is_config_error(keyed):
    class S(FakeStmts):
        def execute(self, sql):
            raise StatementError("FAILED: [SCHEMA_NOT_FOUND] schema payments")

    with pytest.raises(ConfigError, match="DDL-10"):
        d.fetch_live(S(), "c.payments.t")


def test_auxiliary_statements(env, keyed, keyless):
    aux = ap.auxiliary(env, keyed, mode="iceberg-upsert")
    kinds = [s.kind for s in aux]
    assert "OWNER" not in kinds                                  # no owner_group in the example env
    assert any("__h2mi_stg_txn_daily" in s.sql for s in aux if s.kind == "GRANT")
    tag = [s.sql for s in aux if s.kind == "TAG"][0]
    assert "'h2mi_source' = 'hive_db.txn_daily'" in tag and "'h2mi_mode' = 'iceberg-upsert'" in tag
    assert "h2mi_wave" not in tag                                # unset values are not tagged
    env.databricks.owner_group = "data-platform-owners"
    env.databricks.readers = ["analysts"]
    aux2 = ap.auxiliary(env, keyless)
    assert [s.sql for s in aux2 if s.kind == "OWNER"] == [
        f"ALTER TABLE {o} OWNER TO `data-platform-owners`" for o in (keyless.target_fq, g.staging_name(keyless.target_fq))]
    assert any("__h2mi_stg_clicks_raw" in s.sql for s in aux2 if s.kind == "GRANT")   # keyless tables stage too
    assert [a.kind for a in aux2[-3:]] == ["TAG", "OWNER", "OWNER"]   # owner last: ddl-admin keeps the right to grant
    assert aux2[-4].sql.endswith("TO `analysts`")
    env.principals.sync.pop("events")
    with pytest.raises(BlockedError, match="no sync principal"):
        ap.auxiliary(env, keyless)


def _apply(st, log, e, env, exp, **kw):
    return ap.apply_table(e.table.source, d.plan_tables(st, exp), ap.auxiliary(env, e), execute=st.execute, log=log,
                          run_id="r", actor_sp="ddl-admin", warehouse_id="wh", statement_id=lambda: st.last_statement_id,
                          retry=lambda fn, **_: fn(), **kw)


def test_apply_is_idempotent_and_records_manifest(env, keyless, tmp_path):
    exp = d.expected_tables(keyless, plans([("id", "bigint"), ("dt", "string")]))
    st, log = FakeStmts(), ap.JsonlDdlEventLog(tmp_path / "ddl_events.jsonl")
    stg_live = (describe_rows([("id", "bigint"), ("dt", "string")] + STG_EXTRA, parts=["_h2mi_batch_id"]),
                [["format-version", "3"]])
    dry = _apply(st, log, keyless, env, exp, dry_run=True)
    assert dry.count("DRY_RUN") == len(dry.events) and not [s for s in st.sql if not s.startswith(("DESCRIBE", "SHOW"))]
    first = _apply(st, log, keyless, env, exp)
    assert first.count("APPLIED") == len(first.events) and first.events[0].action == "CREATE"
    assert first.events[0].statement_id and len(first.events[0].ddl_sha256) == 64
    # the warehouse now has the table
    st.tables[exp[0].fq] = (describe_rows([("id", "bigint"), ("dt", "string")], parts=["dt"]),
                            [["format-version", "3"], ["delta.logRetentionDuration", "interval 30 days"],
                             ["delta.deletedFileRetentionDuration", "interval 7 days"]])
    st.tables[exp[1].fq] = stg_live
    second = _apply(st, log, keyless, env, exp)
    assert second.count("APPLIED") == 0 and second.count("SKIPPED") == len(second.events)
    forced = _apply(st, log, keyless, env, exp, force_aux=True)
    assert forced.count("APPLIED") == len(forced.events)
    assert {e.status for e in log.events()} == {"DRY_RUN", "APPLIED", "SKIPPED"}


def test_apply_refuses_drift_and_stops_on_failure(env, keyless):
    exp = d.expected_tables(keyless, plans([("id", "bigint"), ("dt", "string")]))
    st = FakeStmts({exp[0].fq: (describe_rows([("id", "string"), ("dt", "string")], parts=["dt"]),
                                [["format-version", "3"]])})
    log = ap.MemoryDdlEventLog()
    with pytest.raises(BlockedError, match="DRIFT, nothing applied"):
        _apply(st, log, keyless, env, exp)
    assert log.items == []
    st2 = FakeStmts(fail_on="GRANT SELECT, MODIFY")
    with pytest.raises(StatementError):
        _apply(st2, log, keyless, env, exp)
    assert [e.status for e in log.items][-1] == "FAILED" and "PERMISSION_DENIED" in log.items[-1].error
    assert not any(e.action == "TAG" for e in log.items)          # later statements not executed


def test_collisions(env):
    a = TableConfig(source="db1.orders", domain="payments", layout=Layout(partitioned_by=["dt"]))
    b = TableConfig(source="db2.ORDERS", domain="payments", layout=Layout(partitioned_by=["dt"]))
    c = TableConfig(source="db3.x", domain="payments", target="payments.__h2mi_stg_orders",
                    layout=Layout(partitioned_by=["dt"]))
    k = TableConfig(source="db1.orders", domain="payments", keys=["id"], layout=Layout(cluster_by=["id"]))
    check_collisions([effective(env, a)])
    with pytest.raises(ConfigError, match="DDL-11.*db1.orders and db2.ORDERS"):
        check_collisions([effective(env, a), effective(env, b)])
    with pytest.raises(ConfigError, match="__h2mi_stg_orders"):
        check_collisions([effective(env, k), effective(env, c)])


def test_tags_and_owner_quoting():
    assert g.tags("c.s.t", {"source": "db.t", "wave": None}) == "ALTER TABLE c.s.t SET TAGS ('h2mi_source' = 'db.t')"
    assert g.owner("c.s.t", "a`b") == "ALTER TABLE c.s.t OWNER TO `a``b`"
    with pytest.raises(ConfigError):
        g.tags("c.s.t", {"x": None})


KEYLESS_LIVE = (describe_rows([("id", "bigint"), ("dt", "string")], parts=["dt"]),
                [["format-version", "3"], ["delta.logRetentionDuration", "interval 30 days"],
                 ["delta.deletedFileRetentionDuration", "interval 7 days"]])
KEYLESS_STG_LIVE = (describe_rows([("id", "bigint"), ("dt", "string")] + STG_EXTRA, parts=["_h2mi_batch_id"]),
                    [["format-version", "3"]])


def test_recreated_table_gets_its_grants_again(env, keyless):
    """Review finding: a target dropped out of band and re-created must not skip grants / tags as 'already applied'."""
    exp = d.expected_tables(keyless, plans([("id", "bigint"), ("dt", "string")]))
    st, log = FakeStmts(on_create={exp[0].fq: KEYLESS_LIVE, exp[1].fq: KEYLESS_STG_LIVE}), ap.MemoryDdlEventLog()
    _apply(st, log, keyless, env, exp)
    st.tables.pop(exp[0].fq)                                        # dropped outside h2mi
    again = _apply(st, log, keyless, env, exp)
    assert again.events[0].action == "CREATE" and again.count("SKIPPED") == 0
    assert {e.action for e in again.events if e.status == "APPLIED"} >= {"CREATE", "GRANT", "TAG"}


def test_foreign_table_at_target_is_drift(keyless):
    exp = d.expected_tables(keyless, plans([("id", "bigint"), ("dt", "string")]))[0]
    rows = describe_rows([("id", "bigint"), ("dt", "string")], parts=["dt"])
    delta = [r if r[0] != "Provider" else ["Provider", "delta", ""] for r in rows]
    p = d.diff(exp, d.live_from_rows(exp.fq, delta, [["format-version", "3"]]))
    assert p.action == "DRIFT" and "delta table, not Iceberg" in p.reasons[0] and not p.statements
    view = rows + [["Type", "VIEW", ""]]
    assert d.diff(exp, d.live_from_rows(exp.fq, view, [])).action == "DRIFT"


def test_verify_after_create_blocks_when_create_was_a_silent_noop(env, keyless):
    exp = d.expected_tables(keyless, plans([("id", "bigint"), ("dt", "string")]))
    st, log = FakeStmts(), ap.MemoryDdlEventLog()

    def verify(fq):
        # a concurrent writer created an unpartitioned table first: IF NOT EXISTS did nothing
        live = d.live_from_rows(fq, describe_rows([("id", "bigint"), ("dt", "string")]), [["format-version", "3"]])
        if d.diff(exp[0], live).action == "DRIFT":
            raise BlockedError(f"{fq}: not the expected table")

    with pytest.raises(BlockedError, match="not the expected table"):
        _apply(st, log, keyless, env, exp, verify=verify)
    assert log.items[-1].status == "FAILED" and not any(e.action == "GRANT" for e in log.items)


def test_submitted_statement_is_not_resubmitted(env, keyless):
    """A transient-looking error after the statement was accepted (it has an id) is an unknown outcome (§9.2)."""
    from h2mi.util.retry import with_backoff

    exp = d.expected_tables(keyless, plans([("id", "bigint"), ("dt", "string")]))
    calls = []

    class Flaky(FakeStmts):
        def execute(self, sql):
            if sql.startswith("CREATE"):
                calls.append(sql)
                self.last_statement_id = f"st-create-{len(calls)}"
                raise StatementError("polling failed: 503 TEMPORARILY_UNAVAILABLE")
            return super().execute(sql)

    st = Flaky()
    with pytest.raises(StatementError, match="503"):
        ap.apply_table(keyless.table.source, d.plan_tables(st, exp), ap.auxiliary(env, keyless), execute=st.execute,
                       log=ap.MemoryDdlEventLog(), run_id="r", statement_id=lambda: st.last_statement_id,
                       retry=lambda fn, **kw: with_backoff(fn, wait_s=0, **kw))
    assert len(calls) == 1


def test_table_comment_is_carried(keyless):
    exp = d.expected_tables(keyless, plans([("id", "bigint"), ("dt", "string")]), comment="raw clicks, it's daily")
    assert "COMMENT 'raw clicks, it\\'s daily'" in exp[0].create_sql
