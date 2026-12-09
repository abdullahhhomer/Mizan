"""Invoices as XML modelled on UBL 2.1, the base of the Saudi e-invoice format.

This is a simplified subset for reconciliation (identity, parties, dates and totals). It is
not a ZATCA-valid document: no signature, QR code, hash chain or line items.
A credit note uses the Invoice root with type code 381 and a billing reference, as the
Saudi profile does.
"""

from __future__ import annotations

import xml.etree.ElementTree as ET  # does not resolve external entities
from datetime import date, datetime

from mizan.money import format_minor, to_minor

NS = {
    "inv": "urn:oasis:names:specification:ubl:schema:xsd:Invoice-2",
    "cac": "urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2",
    "cbc": "urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2",
}
for _prefix, _uri in NS.items():
    ET.register_namespace("" if _prefix == "inv" else _prefix, _uri)

TYPE_CODES = {"invoice": "388", "credit_note": "381"}
DOC_TYPES = {v: k for k, v in TYPE_CODES.items()}


def _cbc(parent: ET.Element, name: str, text: str, **attrs: str) -> ET.Element:
    el = ET.SubElement(parent, f"{{{NS['cbc']}}}{name}", attrs)
    el.text = text
    return el


def _cac(parent: ET.Element, name: str) -> ET.Element:
    return ET.SubElement(parent, f"{{{NS['cac']}}}{name}")


def _party(parent: ET.Element, role: str, party_id: str, scheme: str) -> None:
    party = _cac(_cac(parent, role), "Party")
    _cbc(_cac(party, "PartyIdentification"), "ID", party_id, schemeID=scheme)


def to_ubl(row: dict) -> bytes:
    cur = row["currency"]
    root = ET.Element(f"{{{NS['inv']}}}Invoice")
    _cbc(root, "UBLVersionID", "2.1")
    _cbc(root, "ID", row["invoice_number"])
    _cbc(root, "UUID", row["invoice_id"])
    issue = row["issue_date"]
    _cbc(root, "IssueDate", issue.isoformat() if isinstance(issue, date) else str(issue))
    _cbc(root, "InvoiceTypeCode", TYPE_CODES[row["doc_type"]])
    _cbc(root, "DocumentCurrencyCode", cur)
    if row.get("original_invoice_id"):
        ref = _cac(_cac(root, "BillingReference"), "InvoiceDocumentReference")
        _cbc(ref, "ID", row.get("original_invoice_number") or "")
        _cbc(ref, "UUID", row["original_invoice_id"])
    _party(root, "AccountingSupplierParty", row["merchant_id"], "MID")
    if row.get("customer_id"):
        _party(root, "AccountingCustomerParty", row["customer_id"], "CID")
    _cbc(_cac(root, "TaxTotal"), "TaxAmount", format_minor(row["vat_minor"], cur), currencyID=cur)
    totals = _cac(root, "LegalMonetaryTotal")
    _cbc(totals, "TaxExclusiveAmount", format_minor(row["net_minor"], cur), currencyID=cur)
    _cbc(totals, "TaxInclusiveAmount", format_minor(row["total_minor"], cur), currencyID=cur)
    _cbc(totals, "PayableAmount", format_minor(row["total_minor"], cur), currencyID=cur)
    ET.indent(root)
    return ET.tostring(root, encoding="utf-8", xml_declaration=True)


class UBLError(ValueError):
    """The document cannot be turned into a contract row; it belongs in quarantine."""


def _text(root: ET.Element, path: str, required: bool = True) -> str | None:
    el = root.find(path, NS)
    if el is None or not (el.text or "").strip():
        if required:
            raise UBLError(f"missing {path}")
        return None
    return el.text.strip()


def from_ubl(xml: bytes, received_at: datetime) -> dict:
    """Parse a document into the same contract row that database events produce."""
    try:
        root = ET.fromstring(xml)
    except ET.ParseError as e:
        raise UBLError(f"not well-formed XML: {e}") from e
    if root.tag != f"{{{NS['inv']}}}Invoice":
        raise UBLError(f"unexpected root element {root.tag}")
    type_code = _text(root, "cbc:InvoiceTypeCode")
    if type_code not in DOC_TYPES:
        raise UBLError(f"unsupported invoice type code {type_code}")
    cur = _text(root, "cbc:DocumentCurrencyCode")
    total = to_minor(_text(root, "cac:LegalMonetaryTotal/cbc:TaxInclusiveAmount"), cur)
    return {
        "invoice_id": _text(root, "cbc:UUID"),
        "merchant_id": _text(
            root, "cac:AccountingSupplierParty/cac:Party/cac:PartyIdentification/cbc:ID"
        ),
        "invoice_number": _text(root, "cbc:ID"),
        "doc_type": DOC_TYPES[type_code],
        "customer_id": _text(
            root,
            "cac:AccountingCustomerParty/cac:Party/cac:PartyIdentification/cbc:ID",
            required=False,
        ),
        "issue_date": date.fromisoformat(_text(root, "cbc:IssueDate")),
        "currency": cur,
        "net_minor": to_minor(_text(root, "cac:LegalMonetaryTotal/cbc:TaxExclusiveAmount"), cur),
        "vat_minor": to_minor(_text(root, "cac:TaxTotal/cbc:TaxAmount"), cur),
        "total_minor": total,
        "original_invoice_id": _text(
            root, "cac:BillingReference/cac:InvoiceDocumentReference/cbc:UUID", required=False
        ),
        "original_invoice_number": _text(
            root, "cac:BillingReference/cac:InvoiceDocumentReference/cbc:ID", required=False
        ),
        "updated_at": received_at,
    }
