"""Run SQL on a Databricks SQL warehouse from a laptop (databricks-sdk, local only)."""

from __future__ import annotations

import time


class QueryError(Exception):
    pass


def client():
    from databricks.sdk import WorkspaceClient

    return WorkspaceClient()


def default_warehouse(w) -> str:
    return next(iter(w.warehouses.list())).id


def query(w, warehouse: str, statement: str) -> list[list[str | None]]:
    """All result rows as strings, following result chunks."""
    from databricks.sdk.service.sql import StatementState

    r = w.statement_execution.execute_statement(
        statement=statement, warehouse_id=warehouse, wait_timeout="50s"
    )
    while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(2)
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.state != StatementState.SUCCEEDED:
        raise QueryError(r.status.error.message if r.status.error else str(r.status.state))
    rows = list((r.result.data_array if r.result else None) or [])
    chunk = r.result
    while chunk is not None and chunk.next_chunk_index is not None:
        chunk = w.statement_execution.get_statement_result_chunk_n(
            r.statement_id, chunk.next_chunk_index
        )
        rows += chunk.data_array or []
    return rows
