"""Money conversions. Amounts are Decimal at the edges and integer minor units inside."""

from __future__ import annotations

from decimal import Decimal

MINOR_UNITS = {"SAR": 2, "USD": 2, "AED": 2, "EUR": 2}


def _units(currency: str) -> int:
    try:
        return MINOR_UNITS[currency]
    except KeyError:
        raise ValueError(f"unsupported currency {currency!r}") from None


def to_minor(amount: Decimal | str | int, currency: str) -> int:
    """Convert a decimal amount to integer minor units, refusing floats and lost precision."""
    if isinstance(amount, float):
        raise TypeError("money must not be a float")
    value = Decimal(str(amount)).scaleb(_units(currency))
    if value != value.to_integral_value():
        raise ValueError(f"{amount} has more precision than {currency} allows")
    return int(value)


def from_minor(minor: int, currency: str) -> Decimal:
    return Decimal(minor).scaleb(-_units(currency))


def format_minor(minor: int, currency: str) -> str:
    return f"{from_minor(minor, currency):.{_units(currency)}f}"
