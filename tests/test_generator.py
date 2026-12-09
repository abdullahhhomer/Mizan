from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

from mizan.facts import extract_references, invoice_from_row
from mizan.generator import generate
from mizan.generator.ubl import UBLError, from_ubl, to_ubl
from mizan.money import from_minor, to_minor

NOW = datetime(2026, 12, 1, tzinfo=UTC)


def test_same_seed_same_data():
    a, b = generate(seed=5, scenarios=200), generate(seed=5, scenarios=200)
    assert a.ops == b.ops and a.truth == b.truth


def test_ops_are_in_commit_order_with_unique_positions():
    ds = generate(seed=5, scenarios=300)
    assert [op.seq for op in ds.ops] == list(range(1, len(ds.ops) + 1))
    assert all(x.committed_at <= y.committed_at for x, y in zip(ds.ops, ds.ops[1:], strict=False))


def test_every_ubl_invoice_round_trips_into_the_same_contract_row():
    ds = generate(seed=5, scenarios=400)
    ubl_ops = [op for op in ds.ops if op.channel == "ubl"]
    assert ubl_ops, "expected some merchants to send UBL files"
    fields = (
        "invoice_id",
        "merchant_id",
        "invoice_number",
        "doc_type",
        "customer_id",
        "issue_date",
        "currency",
        "net_minor",
        "vat_minor",
        "total_minor",
        "original_invoice_id",
    )
    for op in ubl_ops:
        parsed = from_ubl(to_ubl(op.row), received_at=NOW)
        assert {k: parsed[k] for k in fields} == {k: op.row[k] for k in fields}
        assert invoice_from_row(parsed) == invoice_from_row(op.row)


@pytest.mark.parametrize(
    "bad",
    [
        b"<not xml",
        b"<Other xmlns='urn:x'/>",
        to_ubl(
            {
                "invoice_id": "I1",
                "merchant_id": "M1",
                "invoice_number": "INV-2026-000001",
                "doc_type": "invoice",
                "customer_id": None,
                "issue_date": date(2026, 11, 1),
                "currency": "SAR",
                "net_minor": 100,
                "vat_minor": 15,
                "total_minor": 115,
            }
        ).replace(b"<cbc:UUID>I1</cbc:UUID>", b""),
    ],
)
def test_broken_ubl_is_rejected_for_quarantine(bad):
    with pytest.raises(UBLError):
        from_ubl(bad, received_at=NOW)


def test_reference_extraction_from_free_text():
    text = "TRF inv-2026-000123 / INV-2026-000124 REF001 INV-2026-000123"
    assert extract_references(text) == ("INV-2026-000123", "INV-2026-000124")
    assert extract_references(None) == ()


def test_money_never_accepts_floats_or_lost_precision():
    assert to_minor("12.34", "SAR") == 1234
    assert from_minor(1234, "SAR") == Decimal("12.34")
    with pytest.raises(TypeError):
        to_minor(12.34, "SAR")
    with pytest.raises(ValueError):
        to_minor("12.345", "SAR")
