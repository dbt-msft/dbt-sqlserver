#!/usr/bin/env python3
"""Print SQL Server deadlock graphs from system_health and the error log.

The CI server container is fresh for every job, so anything found here happened
during that job. Run with ``--enable-trace`` before the tests to also write the
graphs to the error log, which keeps them after the ring buffer rolls over.

Credentials default to the CI service container; the local server is picked up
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
BACKEND = os.getenv("SQLSERVER_TEST_BACKEND", "pyodbc")

RING_BUFFER = """
select cast(target.target_data as nvarchar(max))
from sys.dm_xe_session_targets as target
join sys.dm_xe_sessions as session on session.address = target.event_session_address
where session.name = 'system_health' and target.target_name = 'ring_buffer'
"""


def connect():
    if BACKEND == "adbc":
        raise RuntimeError("the adbc backend has no deadlock capture")
    if BACKEND == "pyodbc":
        import pyodbc

        return pyodbc.connect(
            f"DRIVER={{{DRIVER}}};SERVER={HOST},{PORT};DATABASE=master;"
            f"UID={USER};PWD={PASSWORD};Encrypt=yes;TrustServerCertificate=yes",
            autocommit=True,
        )
    import mssql_python

    return mssql_python.connect(
        f"Server={HOST},{PORT};Database=master;UID={USER};PWD={PASSWORD};"
        "Encrypt=yes;TrustServerCertificate=yes",
        autocommit=True,
    )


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


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--enable-trace", action="store_true")
    args = parser.parse_args(argv[1:])

    try:
        connection = connect()
    except Exception as exc:  # noqa: BLE001 - a diagnostic must not fail the job
        print(f"deadlock capture skipped: {exc}")
        return 0
    cursor = connection.cursor()

    if args.enable_trace:
        rows(cursor, "DBCC TRACEON(1222, -1) with no_infomsgs")
        print("deadlock tracing enabled (trace flag 1222)")
        return 0

    try:
        graphs = sorted(
            {trim(graph) for graph in ring_buffer_graphs(cursor)}
            | {trim(graph) for graph in error_log_graphs(cursor)}
        )
    except Exception as exc:  # noqa: BLE001 - a diagnostic must not fail the job
        print(f"deadlock capture skipped: {exc}")
        return 0
    print(f"deadlock graphs found: {len(graphs)}")
    for index, graph in enumerate(graphs, start=1):
        print(f"===== deadlock {index} =====")
        print(graph)
        print(f"===== end deadlock {index} =====")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
