from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import List, Optional


class SeatStatus(str, Enum):
    AVAILABLE = "AVAILABLE"
    HELD = "HELD"
    PAYING = "PAYING"
    SOLD = "SOLD"


class HoldStatus(str, Enum):
    HELD = "HELD"
    PAYING = "PAYING"
    COMPLETED = "COMPLETED"
    RELEASED = "RELEASED"
    EXPIRED = "EXPIRED"
    FAILED = "FAILED"


@dataclass(slots=True)
class SeatRecord:
    show_id: str
    seat_id: str
    status: SeatStatus = SeatStatus.AVAILABLE
    hold_id: Optional[str] = None
    user_id: Optional[str] = None
    expires_at_ms: Optional[int] = None
    booking_id: Optional[str] = None


@dataclass(slots=True)
class HoldRecord:
    hold_id: str
    show_id: str
    user_id: str
    seat_ids: List[str]
    status: HoldStatus
    expires_at_ms: int
    created_at_ms: int = field(default_factory=lambda: int(datetime.now(timezone.utc).timestamp() * 1000))


@dataclass(slots=True)
class SeatEvent:
    show_id: str
    seat_ids: List[str]
    status: SeatStatus
    hold_id: Optional[str] = None
    booking_id: Optional[str] = None
    timestamp_ms: int = field(default_factory=lambda: int(datetime.now(timezone.utc).timestamp() * 1000))
