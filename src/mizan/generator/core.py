"""Building blocks for synthetic source data with a known correct answer.

The generator produces source operations (insert, update, delete) in commit order, the
way the source databases and file drops would see them, plus:
  truth         the allocation a careful human would make for each payment
  expectations  the status the platform should show for key items in each scenario
"""

from __future__ import annotations

import random
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from mizan.kernel import MerchantSettings

RIYADH = ZoneInfo("Asia/Riyadh")
CARD_PROVIDERS = ("mada", "visa", "mastercard", "applepay")
OTHER_PROVIDERS = ("bank_transfer", "sadad", "stcpay")
FIRST_NAMES = (
    "Abdullah",
    "Fatimah",
    "Mohammed",
    "Noura",
    "Khalid",
    "Sara",
    "Omar",
    "Huda",
    "Faisal",
    "Reem",
    "Yousef",
    "Lama",
    "Turki",
    "Maha",
    "Saad",
    "Alanoud",
)
LAST_NAMES = (
    "Alharbi",
    "Alqahtani",
    "Alghamdi",
    "Alzahrani",
    "Alshehri",
    "Aldosari",
    "Almutairi",
    "Alotaibi",
    "Alanazi",
    "Alshammari",
)


@dataclass(frozen=True)
class Merchant:
    merchant_id: str
    name: str
    channel: str  # pos | ecom | erp (erp merchants send invoices as UBL XML files)
    weight: float
    settings: MerchantSettings


@dataclass(frozen=True)
class Op:
    seq: int  # source log position: commit order across all sources
    committed_at: datetime
    channel: str  # postgres | ubl
    table: str  # invoices | payments | decisions
    action: str  # insert | update | delete
    row: dict


@dataclass(frozen=True)
class TruthPair:
    merchant_id: str
    payment_id: str
    invoice_id: str
    amount_minor: int
    scenario: str


@dataclass(frozen=True)
class Expectation:
    scenario: str
    merchant_id: str
    item_type: str
    item_id: str
    statuses: frozenset[str]


@dataclass
class Dataset:
    seed: int
    merchants: list[Merchant]
    ops: list[Op]
    truth: list[TruthPair]
    expectations: list[Expectation]
    scenario_counts: Counter = field(default_factory=Counter)


def vat_split(total: int) -> tuple[int, int]:
    """Net and VAT (15%) for a VAT-inclusive total, rounded half up."""
    net = (total * 100 + 57) // 115
    return net, total - net


def make_merchants(n: int, rng: random.Random) -> list[Merchant]:
    """One merchant carries 30% of the volume, to make skew visible."""
    others = [rng.uniform(0.5, 1.5) for _ in range(n - 1)]
    scale = 0.7 / sum(others) if others else 0.0
    merchants = []
    for k in range(1, n + 1):
        weight = (0.3 if n > 1 else 1.0) if k == 1 else others[k - 2] * scale
        merchants.append(
            Merchant(
                merchant_id=f"M{k:03d}",
                name=f"Synthetic Merchant {k:03d}",
                channel=("pos", "ecom", "erp")[k % 3],
                weight=weight,
                settings=MerchantSettings(
                    inference_window_days=3 if k % 7 == 0 else 7,
                    amount_tolerance_minor=100 if k % 5 == 0 else 0,
                ),
            )
        )
    return merchants


class Builder:
    def __init__(self, rng: random.Random, start: date, days: int) -> None:
        self.rng = rng
        self.start = start
        self.days = days
        self.customers_per_merchant: dict[str, int] = {}
        self.truth: list[TruthPair] = []
        self.expectations: list[Expectation] = []
        self._pending: list[tuple[datetime, int, str, str, str, dict]] = []
        self._counters: Counter = Counter()

    # --- randomness ---------------------------------------------------------------------

    def _next(self, key: tuple) -> int:
        self._counters[key] += 1
        return self._counters[key]

    def moment(self) -> datetime:
        day = self.start + timedelta(days=self.rng.randrange(self.days))
        local = datetime.combine(
            day,
            time(self.rng.randrange(8, 22), self.rng.randrange(60), self.rng.randrange(60)),
            RIYADH,
        )
        return local.astimezone(UTC)

    def lag(self, max_hours: float, min_minutes: int = 5) -> timedelta:
        return timedelta(minutes=self.rng.randrange(min_minutes, int(max_hours * 60)))

    def customer(self, m: Merchant) -> str:
        pool = self.customers_per_merchant.get(m.merchant_id, 50)
        return f"{m.merchant_id}-C{self.rng.randrange(1, pool + 1):05d}"

    def maybe(self, value: str, p: float = 0.7) -> str | None:
        return value if self.rng.random() < p else None

    def amount(self) -> int:
        net = self.rng.randrange(20_00, 20_000_00)
        if self.rng.random() < 0.5:
            net -= net % 100  # whole riyals
        return net + (net * 15 + 50) // 100

    def payer_name(self) -> str:
        return f"{self.rng.choice(FIRST_NAMES)} {self.rng.choice(LAST_NAMES)}"

    # --- source records -----------------------------------------------------------------

    def emit(self, at: datetime, channel: str, table: str, action: str, row: dict) -> None:
        self._pending.append((at, len(self._pending), channel, table, action, dict(row)))

    def invoice(
        self,
        m: Merchant,
        customer: str | None,
        issued_at: datetime,
        *,
        total: int | None = None,
        currency: str = "SAR",
        credit_for: dict | None = None,
        committed_at: datetime | None = None,
        ubl: bool = True,
    ) -> dict:
        prefix = "CN" if credit_for else "INV"
        n = self._next((m.merchant_id, prefix))
        total = self.amount() if total is None else total
        net, vat = vat_split(total)
        committed_at = committed_at or issued_at
        row = {
            "invoice_id": f"{m.merchant_id}-{prefix}-{n:07d}",
            "merchant_id": m.merchant_id,
            "invoice_number": f"{prefix}-2026-{n:06d}",
            "doc_type": "credit_note" if credit_for else "invoice",
            "customer_id": customer,
            "issue_date": issued_at.astimezone(RIYADH).date(),
            "currency": currency,
            "net_minor": net,
            "vat_minor": vat,
            "total_minor": total,
            "original_invoice_id": credit_for["invoice_id"] if credit_for else None,
            "original_invoice_number": credit_for["invoice_number"] if credit_for else None,
            "updated_at": committed_at,
        }
        channel = "ubl" if ubl and m.channel == "erp" else "postgres"
        self.emit(committed_at, channel, "invoices", "insert", row)
        return row

    def payment(
        self,
        m: Merchant,
        paid_at: datetime,
        amount: int,
        *,
        customer: str | None = None,
        refs: list[str] | tuple[str, ...] = (),
        provider: str | None = None,
        kind: str = "payment",
        original: dict | None = None,
        currency: str = "SAR",
        txn_id: str | None = None,
        committed_at: datetime | None = None,
    ) -> dict:
        if provider is None:
            provider = (
                original["provider"]
                if original
                else self.rng.choice(CARD_PROVIDERS if refs else OTHER_PROVIDERS)
            )
        n = self._next((m.merchant_id, "PAY"))
        is_card = provider in CARD_PROVIDERS
        if refs and provider == "bank_transfer":
            text = f"TRF {' / '.join(refs)} REF{self.rng.randrange(10**6):06d}"
        else:
            text = ",".join(refs) or None
        if text and self.rng.random() < 0.1:
            text = text.lower()
        if committed_at is None:
            # card events land in seconds, bank and wallet files hours later
            committed_at = paid_at + (
                timedelta(seconds=self.rng.randrange(1, 90)) if is_card else self.lag(20, 30)
            )
        row = {
            "payment_id": f"{m.merchant_id}-{provider.upper()[:4]}-{n:08d}",
            "merchant_id": m.merchant_id,
            "provider": provider,
            "provider_txn_id": txn_id or f"{self.rng.getrandbits(64):016x}",
            "kind": kind,
            "amount_minor": amount,
            "fee_minor": (amount * 175 + 5000) // 10000 if is_card and kind == "payment" else 0,
            "currency": currency,
            "paid_at": paid_at,
            "customer_id": customer,
            "payer_name": None if is_card else self.payer_name(),
            "reference_text": text,
            "original_payment_id": original["payment_id"] if original else None,
            "updated_at": committed_at,
        }
        self.emit(committed_at, "postgres", "payments", "insert", row)
        return row

    def update(self, table: str, row: dict, at: datetime, **changes) -> dict:
        new = {**row, **changes, "updated_at": at}
        self.emit(at, "postgres", table, "update", new)
        return new

    def delete(self, table: str, row: dict, at: datetime) -> None:
        self.emit(at, "postgres", table, "delete", {**row, "updated_at": at})

    def decision(
        self, m: Merchant, payment: dict, invoice: dict, at: datetime, reason: str
    ) -> dict:
        n = self._next((m.merchant_id, "DEC"))
        row = {
            "decision_id": f"{m.merchant_id}-DEC-{n:06d}",
            "merchant_id": m.merchant_id,
            "action": "allocate",
            "payment_id": payment["payment_id"],
            "invoice_id": invoice["invoice_id"],
            "amount_minor": None,
            "decided_by": "analyst.synthetic",
            "decided_at": at,
            "reason": reason,
        }
        self.emit(at, "postgres", "decisions", "insert", row)
        return row

    # --- answers ------------------------------------------------------------------------

    def true_pair(self, scenario: str, payment: dict, invoice: dict, amount: int) -> None:
        self.truth.append(
            TruthPair(
                payment["merchant_id"],
                payment["payment_id"],
                invoice["invoice_id"],
                amount,
                scenario,
            )
        )

    def expect(self, scenario: str, item_type: str, row: dict, *statuses: str) -> None:
        item_id = row["payment_id"] if item_type in ("payment", "refund") else row["invoice_id"]
        self.expectations.append(
            Expectation(scenario, row["merchant_id"], item_type, item_id, frozenset(statuses))
        )

    def finish(self) -> list[Op]:
        ordered = sorted(self._pending, key=lambda x: (x[0], x[1]))
        return [
            Op(seq, at, channel, table, action, row)
            for seq, (at, _, channel, table, action, row) in enumerate(ordered, start=1)
        ]
