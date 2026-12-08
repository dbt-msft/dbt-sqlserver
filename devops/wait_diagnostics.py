#!/usr/bin/env python3
"""Report SQL Server deadlock graphs for CI.

The CI server container is fresh for every job, so anything found here happened
during that job. ``system_health`` keeps deadlock graphs in a ring buffer, which
can roll over; ``--enable-trace`` additionally writes them to the error log with
trace flag 1222, and both sinks are read.

Credentials default to the CI service container; a local server is picked up
through ``SQLSERVER_TEST_*``.
"""

from __future__ import annotations

import argparse
import os
import re
import sys

HOST = os.getenv("SQLSERVER_TEST_HOST", "sqlserver")
PORT = os.getenv("SQLSERVER_TEST_PORT", "1433")
USER = os.getenv("SQLSERVER_TEST_USER", "SA")
PASSWORD = os.getenv("SQLSERVER_TEST_PASS", "5atyaNadella")
DRIVER = os.getenv("SQLSERVER_TEST_DRIVER", "ODBC Driver 18 for SQL Server")

TRACE_FLAG = 1222  # full deadlock graph, to the error log

RING_BUFFER = """
select cast(target.target_data as nvarchar(max))
from sys.dm_xe_session_targets as target
join sys.dm_xe_sessions as session on session.address = target.event_session_address
where session.name = 'system_health' and target.target_name = 'ring_buffer'
"""

VICTIM = re.compile(r'<victimProcess id="(process[^"]+)"')
NODE_ID = re.compile(r"&quot;node_id&quot;: &quot;([^&]+)&quot;")


def _pyodbc():
    import pyodbc

    return pyodbc.connect(
        f"DRIVER={{{DRIVER}}};SERVER={HOST},{PORT};DATABASE=master;"
        f"UID={USER};PWD={PASSWORD};Encrypt=yes;TrustServerCertificate=yes",
        autocommit=True,
    )


def _mssql_python():
    import mssql_python

    return mssql_python.connect(
        f"Server={HOST},{PORT};Database=master;UID={USER};PWD={PASSWORD};"
        "Encrypt=yes;TrustServerCertificate=yes",
        autocommit=True,
    )


DRIVERS = (("pyodbc", _pyodbc), ("mssql-python", _mssql_python))


def connect():
    """Open an autocommit connection as whichever installed driver works.

    The matrix backend names the driver under test, not the one that has to
    diagnose: the dev group installs both in every lane.
    """
    errors = []
    for name, opener in DRIVERS:
        try:
            return opener()
        except Exception as exc:  # noqa: BLE001 - reporting only
            errors.append(f"{name}: {exc}")
    raise RuntimeError("; ".join(errors))


def rows(cursor, sql):
    """Run a batch and return the rows of its last result set, if any."""
    cursor.execute(sql)
    result = []
    while True:
        if cursor.description is not None:
            result = cursor.fetchall()
        if not cursor.nextset():
            return result


def trim(graph):
    """Drop the stack frames: the processes, statements and resources are the report."""
    return re.sub(r"<stackFrames>.*?</stackFrames>", "", graph, flags=re.S)


def ring_buffer_graphs(cursor):
    found = rows(cursor, RING_BUFFER)
    if not found:
        return []
    return re.findall(r"<deadlock>.*?</deadlock>", found[0][0] or "", re.S)


def error_log_graphs(cursor):
    try:
        entries = rows(cursor, "exec sp_readerrorlog 0, 1")
    except Exception as exc:  # noqa: BLE001 - reporting only
        print(f"could not read the error log: {exc}")
        return []
    return re.findall(
        r"<deadlock>.*?</deadlock>", "\n".join(str(row[-1]) for row in entries), re.S
    )


def victim_spid(graph):
    victim = VICTIM.search(graph)
    if victim is None:
        return "?"
    match = re.search(rf'<process id="{re.escape(victim.group(1))}"[^>]*spid="(\d+)"', graph)
    return match.group(1) if match else "?"


def node_ids(graph):
    """The dbt node ids in the victim's batch, which name the model or test."""
    return sorted(set(NODE_ID.findall(graph)))


def escape(text):
    """Escape a workflow-command message: %25, %0D and %0A are its escapes."""
    return text.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def report(graphs):
    print(f"deadlock graphs found: {len(graphs)}")
    for index, graph in enumerate(graphs, start=1):
        print(f"===== deadlock {index} =====")
        print(graph)
        print(f"===== end deadlock {index} =====")
    if not graphs:
        return

    findings = [
        f"deadlock {index}: victim spid {victim_spid(graph)}, "
        + (", ".join(node_ids(graph)) or "no dbt node id in the batch")
        for index, graph in enumerate(graphs, start=1)
    ]
    print(f"::warning title=SQL Server deadlocks::{escape('; '.join(findings))}")
    summary = os.getenv("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as handle:
            handle.write(
                "\n".join(
                    [
                        "### SQL Server deadlocks",
                        "",
                        *(f"- {finding}" for finding in findings),
                        "",
                        "Full XML is in the `Dump deadlock graphs` step.",
                        "",
                    ]
                )
            )


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--enable-trace", action="store_true")
    mode.add_argument("--disable-trace", action="store_true")
    args = parser.parse_args(argv[1:])

    try:
        connection = connect()
    except Exception as exc:  # noqa: BLE001 - a diagnostic must not fail the job
        print(f"deadlock capture skipped: {exc}")
        return 0
    cursor = connection.cursor()
    # The reporter must not queue behind the locks it is meant to report.
    cursor.execute("set lock_timeout 5000")

    if args.enable_trace:
        rows(cursor, f"dbcc traceon({TRACE_FLAG}, -1) with no_infomsgs")
        print(f"deadlock tracing enabled (trace flag {TRACE_FLAG}, server-wide)")
        return 0
    if args.disable_trace:
        rows(cursor, f"dbcc traceoff({TRACE_FLAG}, -1) with no_infomsgs")
        print(f"deadlock tracing disabled (trace flag {TRACE_FLAG})")
        return 0

    try:
        graphs = sorted(
            {trim(graph) for graph in ring_buffer_graphs(cursor)}
            | {trim(graph) for graph in error_log_graphs(cursor)}
        )
    except Exception as exc:  # noqa: BLE001 - a diagnostic must not fail the job
        print(f"deadlock capture skipped: {exc}")
        return 0
    report(graphs)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
