from abc import ABC, abstractmethod
from typing import AsyncIterator, Dict, List, Optional, Tuple
from app.domain.models import HoldRecord, SeatEvent, SeatStatus


class SeatStore(ABC):
    """Abstract hot-state storage contract for seat holds and atomic transitions."""

    @abstractmethod
    async def init_show(self, show_id: str, seat_ids: List[str]) -> None:
        """Register seat inventory for a show."""

    @abstractmethod
    async def acquire_hold(
        self,
        show_id: str,
        seat_ids: List[str],
        user_id: str,
        hold_id: str,
        ttl_ms: int,
        now_ms: Optional[int] = None,
    ) -> HoldRecord:
        """Atomically hold all requested seats or raise SeatUnavailableError."""

    @abstractmethod
    async def begin_payment(
        self,
        hold_id: str,
        user_id: str,
        grace_ttl_ms: int,
        now_ms: Optional[int] = None,
    ) -> HoldRecord:
        """Validate hold ownership + expiry, transition HELD -> PAYING, extend TTL."""

    @abstractmethod
    async def mark_sold(
        self,
        hold_id: str,
        booking_id: str,
        now_ms: Optional[int] = None,
    ) -> HoldRecord:
        """Transition PAYING -> SOLD permanently."""

    @abstractmethod
    async def release_hold(
        self,
        hold_id: str,
        user_id: Optional[str] = None,
        force: bool = False,
        now_ms: Optional[int] = None,
    ) -> Optional[HoldRecord]:
        """Release HELD (or PAYING if force=True) seats back to AVAILABLE."""

    @abstractmethod
    async def get_hold(self, hold_id: str, now_ms: Optional[int] = None) -> Optional[HoldRecord]:
        """Fetch active hold record if not expired."""

    @abstractmethod
    async def get_seat_states(self, show_id: str, now_ms: Optional[int] = None) -> Dict[str, SeatStatus]:
        """Return map of seat_id -> SeatStatus for a show."""

    @abstractmethod
    async def reap_expired_holds(self, now_ms: Optional[int] = None, limit: int = 500) -> List[str]:
        """Clean expired holds and emit seat-freed events. Returns reaped hold_ids."""

    @abstractmethod
    async def rebuild_from_snapshot(
        self,
        show_id: str,
        all_seat_ids: List[str],
        sold_seat_ids: List[str],
        active_holds: List[HoldRecord],
        now_ms: Optional[int] = None,
    ) -> None:
        """Rebuild hot state from Postgres source of truth after Redis crash/restart."""

    @abstractmethod
    async def get_sold_seats(self, show_id: str) -> List[str]:
        """Return sorted list of sold seat_ids."""

    @abstractmethod
    def subscribe(self, show_id: str) -> AsyncIterator[SeatEvent]:
        """Stream real-time SeatEvent deltas for SSE clients."""
