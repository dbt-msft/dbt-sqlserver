"""A lost lock in the view skip pre-checks must rebuild, not fail the build.

Both gates read the catalog. While another session runs schema DDL, SQL Server can
pick that read as a deadlock victim (1205), or the read can hit the session's
LOCK_TIMEOUT (1222). The gates only decide whether the body is worth compiling, so
they answer "rebuild" instead of raising; anything else still propagates.

A real lock timeout is reproducible, unlike the deadlock: resolving a name inside a
schema that another session is dropping waits for that schema's row. The gate bounds
that wait itself, so this sets no LOCK_TIMEOUT.
"""

import threading

import pytest

from dbt.tests.util import run_dbt

probe_model_sql = """
{{ config(materialized='view') }}
select 1 as id
"""

gate_macro = """
{% macro gate_rows(relation, body) %}
  {% set result = run_query(get_view_needs_check_sql(relation, body)) %}
  {{ return(result) }}
{% endmacro %}

{% macro lock_timeout_now() %}
  {% set result = run_query('select @@lock_timeout as value') %}
  {{ return(result) }}
{% endmacro %}
"""

BLOCKER_HOLD_SECONDS = 60


class SchemaDropBlocker:
    """A second session holding an uncommitted DROP SCHEMA.

    DROP SCHEMA takes Sch-M on the schema and X on the schema's own sys.sysschobjs
    row, so a session that resolves a name inside it waits.
    """

    def __init__(self, project, schema):
        self.project = project
        self.schema = schema
        self.ready = threading.Event()
        self.release = threading.Event()
        self.error = None
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self):
        try:
            with self.project.adapter.connection_named("schema_drop_blocker"):
                self.project.adapter.execute("begin transaction")
                try:
                    self.project.adapter.execute(f"drop schema [{self.schema}]")
                    self.ready.set()
                    self.release.wait(timeout=BLOCKER_HOLD_SECONDS)
                finally:
                    self.project.adapter.execute("rollback transaction")
        except Exception as exc:  # surfaced by the test, not swallowed
            self.error = exc
        finally:
            self.ready.set()

    def __enter__(self):
        self._thread.start()
        assert self.ready.wait(timeout=BLOCKER_HOLD_SECONDS), (
            "blocker never opened its transaction"
        )
        if self.error is not None:
            raise AssertionError(f"blocker session failed: {self.error}")
        return self

    def __exit__(self, *exc_info):
        self.release.set()
        self._thread.join(timeout=BLOCKER_HOLD_SECONDS)
        return False


class TestGateFallsBackOnLostLock:
    @pytest.fixture(scope="class")
    def models(self):
        return {"probe_model.sql": probe_model_sql}

    @pytest.fixture(scope="class")
    def macros(self):
        return {"gate_rows.sql": gate_macro}

    def test_a_lost_lock_rebuilds_instead_of_failing(self, project):
        run_dbt(["run"])
        schema = f"{project.test_schema}_gone"
        project.run_sql(f"create schema [{schema}]")
        missing_view = project.adapter.Relation.create(
            database=project.database,
            schema=schema,
            identifier="missing",
            type="view",
        )
        body = "select 1 as id"

        try:
            with project.adapter.connection_named("gate_reader"):
                quiet = project.adapter.execute_macro(
                    "gate_rows", kwargs={"relation": missing_view, "body": body}
                )
                assert len(quiet.rows) == 0, (
                    "with nothing locked, the gate must report nothing to say about a "
                    f"missing view, got {quiet.rows}"
                )

                with SchemaDropBlocker(project, schema):
                    rows = project.adapter.execute_macro(
                        "gate_rows", kwargs={"relation": missing_view, "body": body}
                    )

                    assert len(rows.rows) == 1, (
                        "the gate must return the rebuild row after losing the lock, got "
                        f"{rows.rows}"
                    )
                    definition, needs_check = rows.rows[0]
                    assert definition == "", (
                        "the fallback must return an empty definition so the body never "
                        f"matches and the view rebuilds, got {definition!r}"
                    )
                    assert needs_check in (1, True)

                # The gate bounds its own wait only when the session has none; it must
                # put that back, or every later statement on this connection inherits it.
                restored = project.adapter.execute_macro("lock_timeout_now")
                assert restored.rows[0][0] == -1, (
                    f"the gate must restore LOCK_TIMEOUT, found {restored.rows[0][0]}"
                )
        finally:
            project.run_sql(f"drop schema if exists [{schema}]")
