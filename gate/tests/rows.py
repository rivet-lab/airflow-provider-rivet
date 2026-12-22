"""The source rows the warehouse and destination oracle tests read back."""

from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal


def orders(t0: datetime) -> list[dict]:
    """The two `gate_orders` rows of the source, the second a microsecond after `t0`."""
    return [
        {"id": 1, "customer_id": 2, "amount": Decimal("1.37"), "status": "new", "updated_at": t0},
        {
            "id": 2,
            "customer_id": 3,
            "amount": Decimal("13.70"),
            "status": "shipped",
            "updated_at": t0 + timedelta(microseconds=1),
        },
    ]


def gone(t0: datetime) -> dict:
    """A key the source has deleted."""
    return {"id": 9, "customer_id": 1, "amount": Decimal("2.00"), "status": "new", "updated_at": t0}
