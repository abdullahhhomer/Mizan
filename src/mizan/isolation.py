"""Tenant isolation check, run against the real workspace as real, separate principals.

Two service principals get the same consumer grants:
  merchant  mapped to one merchant, without access to personal data
  unmapped  no row in ops.merchant_access at all
Grants are identical, so any difference in what they see comes from the row filter alone.

Each run creates a short-lived OAuth secret per principal, queries as that principal, and
deletes the secret at the end. Nothing secret is written to disk.

    mizan isolation-check [--merchant M001] [--warehouse <id>]
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field

from mizan.governance import (
    ACCESS_TABLE,
    GOLD_TABLES,
    REDACTED,
    SILVER_TABLES,
    consumer_grant_sql,
)

MERCHANT_SP = "mizan-isolation-merchant"
UNMAPPED_SP = "mizan-isolation-unmapped"
READABLE = (
    [f"gold.{t}" for t in GOLD_TABLES] + ["gold.vat_daily"] + [f"silver.{t}" for t in SILVER_TABLES]
)
DENIED = [ACCESS_TABLE, "ops.recon_runs", "bronze.cdc_events"]


class QueryError(Exception):
    pass


@dataclass
class Report:
    checks: list[tuple[bool, str]] = field(default_factory=list)

    def check(self, ok: bool, what: str) -> None:
        self.checks.append((ok, what))
        print(f"  {'PASS' if ok else 'FAIL'}  {what}")

    @property
    def passed(self) -> bool:
        return all(ok for ok, _ in self.checks)


def _sql(w, warehouse: str, statement: str) -> list[list[str]]:
    from databricks.sdk.service.sql import StatementState

    r = w.statement_execution.execute_statement(
        statement=statement, warehouse_id=warehouse, wait_timeout="50s"
    )
    while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(2)
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.state != StatementState.SUCCEEDED:
        raise QueryError(r.status.error.message if r.status.error else str(r.status.state))
    return (r.result.data_array if r.result else None) or []


def _principal(w, name: str):
    from databricks.sdk.service.iam import ComplexValue

    found = list(w.service_principals.list(filter=f'displayName eq "{name}"'))
    if found:
        return found[0]
    print(f"  creating service principal {name}")
    return w.service_principals.create(
        display_name=name,
        active=True,
        entitlements=[ComplexValue(value="databricks-sql-access")],
    )


def _as(w, sp):
    """A client authenticated as the service principal, plus a cleanup callback."""
    from databricks.sdk import WorkspaceClient

    secret = w.service_principal_secrets_proxy.create(str(sp.id), lifetime="3600s")
    client = WorkspaceClient(
        host=w.config.host,
        client_id=sp.application_id,
        client_secret=secret.secret,
        auth_type="oauth-m2m",
    )
    return client, lambda: w.service_principal_secrets_proxy.delete(str(sp.id), secret.id)


def _counts(w, warehouse: str, catalog: str, table: str, merchant: str) -> tuple[int, int]:
    rows = _sql(
        w,
        warehouse,
        f"SELECT count(*), count_if(merchant_id <> '{merchant}') FROM {catalog}.{table}",
    )
    return int(rows[0][0]), int(rows[0][1])


def _with_retry(fn, attempts: int = 6, wait: float = 10.0):
    """New secrets and grants take a few seconds to be honoured."""
    for i in range(attempts):
        try:
            return fn()
        except Exception as e:  # noqa: BLE001
            if i == attempts - 1:
                raise
            print(f"  waiting for the new credentials to take effect ({type(e).__name__})")
            time.sleep(wait)


def run(catalog: str, merchant: str, warehouse: str | None = None) -> bool:
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import (
        WarehouseAccessControlRequest,
        WarehousePermissionLevel,
    )

    w = WorkspaceClient()
    warehouse = warehouse or next(iter(w.warehouses.list())).id
    report = Report()

    print("setup")
    merchant_sp, unmapped_sp = _principal(w, MERCHANT_SP), _principal(w, UNMAPPED_SP)
    w.warehouses.update_permissions(
        warehouse,
        access_control_list=[
            WarehouseAccessControlRequest(
                service_principal_name=sp.application_id,
                permission_level=WarehousePermissionLevel.CAN_USE,
            )
            for sp in (merchant_sp, unmapped_sp)
        ],
    )
    access = f"{catalog}.{ACCESS_TABLE}"
    ids = f"'{merchant_sp.application_id}', '{unmapped_sp.application_id}'"
    _sql(w, warehouse, f"DELETE FROM {access} WHERE principal IN ({ids})")
    _sql(w, warehouse, f"INSERT INTO {access} VALUES ('{merchant_sp.application_id}', "
                       f"'{merchant}', FALSE, 'isolation check', current_timestamp())")  # fmt: skip
    for sp in (merchant_sp, unmapped_sp):
        for stmt in consumer_grant_sql(catalog, sp.application_id):
            _sql(w, warehouse, stmt)

    print(f"baseline as the platform identity ({w.current_user.me().user_name})")
    baseline = {}
    for t in READABLE:
        total, others = _counts(w, warehouse, catalog, t, merchant)
        baseline[t] = total - others
        print(f"  {t:24} {total:6} rows, {total - others:5} for {merchant}")
    report.check(
        all(baseline[t] > 0 for t in READABLE),
        f"the platform identity sees {merchant} rows in every table",
    )
    names = _sql(w, warehouse, f"SELECT count_if(payer_name IS NOT NULL AND payer_name <> "
                               f"'{REDACTED}') FROM {catalog}.silver.payments")  # fmt: skip
    report.check(int(names[0][0]) > 0, "the platform identity sees payer names unmasked")

    cleanups = []
    try:
        print(f"as {MERCHANT_SP} (mapped to {merchant}, no personal data)")
        mw, done = _as(w, merchant_sp)
        cleanups.append(done)
        _with_retry(lambda: _sql(mw, warehouse, "SELECT 1"))
        for t in READABLE:
            total, others = _counts(mw, warehouse, catalog, t, merchant)
            report.check(
                others == 0 and total == baseline[t],
                f"{t}: {total} rows, all {merchant} ({others} from other merchants; "
                f"expected {baseline[t]})",
            )
        shown = _sql(mw, warehouse, f"SELECT count_if(payer_name IS NOT NULL AND payer_name "
                                    f"<> '{REDACTED}') FROM {catalog}.silver.payments")  # fmt: skip
        report.check(int(shown[0][0]) == 0, "payer names are masked")
        for t in DENIED:
            try:
                _sql(mw, warehouse, f"SELECT 1 FROM {catalog}.{t} LIMIT 1")
                report.check(False, f"{t}: readable, but it should be denied")
            except QueryError as e:
                report.check(
                    "PERMISSION" in str(e).upper() or "INSUFFICIENT" in str(e).upper(),
                    f"{t}: denied",
                )

        print(f"as {UNMAPPED_SP} (same grants, no mapping)")
        uw, done = _as(w, unmapped_sp)
        cleanups.append(done)
        _with_retry(lambda: _sql(uw, warehouse, "SELECT 1"))
        for t in READABLE:
            total, _ = _counts(uw, warehouse, catalog, t, merchant)
            report.check(total == 0, f"{t}: {total} rows (default deny)")
    finally:
        for done in cleanups:
            done()

    failed = [what for ok, what in report.checks if not ok]
    print(f"\n{len(report.checks) - len(failed)}/{len(report.checks)} checks passed")
    return not failed
