"""The Spark per-merchant function must give exactly what the kernel gives directly."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime

import pytest

from mizan.generator import apply_ops, current_rows, generate, to_facts
from mizan.kernel import reconcile

pd = pytest.importorskip("pandas")
from mizan.recon_group import OUT_COLUMNS, reconcile_group_fn  # noqa: E402


def spark_json(row: dict) -> str:
    """Mimic Spark's to_json: ISO dates, timestamps with offset, nulls kept."""

    def conv(v):
        if isinstance(v, datetime):
            return v.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z"
        if isinstance(v, date):
            return v.isoformat()
        return v

    return json.dumps({k: conv(v) for k, v in row.items()})


def test_group_function_matches_kernel():
    ds = generate(seed=21, scenarios=300, merchants=3)
    state = apply_ops(ds.ops)
    rows = current_rows(state)
    settings = {m.merchant_id: {"inference_window_days": m.settings.inference_window_days,
                                "amount_tolerance_minor": m.settings.amount_tolerance_minor}
                for m in ds.merchants}  # fmt: skip
    expected = reconcile(*to_facts(state), {m.merchant_id: m.settings for m in ds.merchants})

    fn = reconcile_group_fn(settings, expected.allocations[0].rule_version)
    frames = []
    for m in sorted({r["merchant_id"] for r in rows["invoices"]}):
        records = [("invoice", spark_json(r)) for r in rows["invoices"] if r["merchant_id"] == m]
        records += [("payment", spark_json(r)) for r in rows["payments"] if r["merchant_id"] == m]
        records += [("decision", spark_json(r)) for r in rows["decisions"]
                    if r["merchant_id"] == m and not r["is_deleted"]]  # fmt: skip
        frames.append(fn(pd.DataFrame(records, columns=["kind", "row_json"])))
    out = pd.concat(frames)

    assert list(out.columns) == OUT_COLUMNS
    # Spark's Arrow conversion fails on a float NaN in a string or array column
    for col in OUT_COLUMNS:
        if out[col].dtype == object:
            assert not any(isinstance(v, float) for v in out[col]), col
    allocs = out[out.record_type == "allocation"]
    got = sorted(zip(allocs.merchant_id, allocs.payment_id, allocs.invoice_id,
                     allocs.amount_minor.astype(int), strict=True))  # fmt: skip
    want = sorted((a.merchant_id, a.payment_id, a.invoice_id, a.amount_minor)
                  for a in expected.allocations)  # fmt: skip
    assert got == want
    statuses = out[out.record_type == "status"]
    assert sorted(zip(statuses.item_id, statuses.status, strict=True)) == sorted(
        (s.item_id, s.status.value) for s in expected.statuses
    )
