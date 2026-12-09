import asyncio
import time
from typing import AsyncIterator, Dict, List, Optional, Set
from app.domain.errors import (
    HoldExpiredError,
    HoldNotFoundError,
    HoldOwnershipError,
    InvalidStateTransitionError,
    SeatUnavailableError,
)
from app.domain.models import HoldRecord, HoldStatus, SeatEvent, SeatRecord, SeatStatus
from app.store.base import SeatStore


def _now_ms() -> int:
    return int(time.time() * 1000)


class MemorySeatStore(SeatStore):
    """
    In-memory SeatStore implementation using per-show asyncio.Lock for atomic
    single-event-loop multi-seat transitions and automatic expiry checks.
    """

    def __init__(self) -> None:
        self._locks: Dict[str, asyncio.Lock] = {}
        self._show_seats: Dict[str, List[str]] = {}
        self._seats: Dict[str, Dict[str, SeatRecord]] = {}
        self._holds: Dict[str, HoldRecord] = {}
        self._subscribers: Dict[str, Set[asyncio.Queue[SeatEvent]]] = {}

    def _get_lock(self, show_id: str) -> asyncio.Lock:
        if show_id not in self._locks:
            self._locks[show_id] = asyncio.Lock()
        return self._locks[show_id]

    def _expire_seat_if_needed(self, seat: SeatRecord, now: int) -> Optional[str]:
        if seat.status in (SeatStatus.HELD, SeatStatus.PAYING) and seat.expires_at_ms is not None:
            if now >= seat.expires_at_ms:
                expired_hold_id = seat.hold_id
                seat.status = SeatStatus.AVAILABLE
                seat.hold_id = None
                seat.user_id = None
                seat.expires_at_ms = None
                return expired_hold_id
        return None

    def _purge_expired_for_show(self, show_id: str, now: int) -> List[SeatEvent]:
        events: List[SeatEvent] = []
        seats = self._seats.get(show_id, {})
        freed_by_hold: Dict[Optional[str], List[str]] = {}
        for seat_id, record in seats.items():
            expired_hid = self._expire_seat_if_needed(record, now)
            if expired_hid is not None:
                freed_by_hold.setdefault(expired_hid, []).append(seat_id)
                hold = self._holds.get(expired_hid)
                if hold and hold.status in (HoldStatus.HELD, HoldStatus.PAYING):
                    hold.status = HoldStatus.EXPIRED

        for hid, sids in freed_by_hold.items():
            events.append(
                SeatEvent(
                    show_id=show_id,
                    seat_ids=sorted(sids),
                    status=SeatStatus.AVAILABLE,
                    hold_id=hid,
                    timestamp_ms=now,
                )
            )
        return events

    def _publish(self, event: SeatEvent) -> None:
        for q in list(self._subscribers.get(event.show_id, set())):
            try:
                q.put_nowait(event)
            except asyncio.QueueFull:
                pass

    async def init_show(self, show_id: str, seat_ids: List[str]) -> None:
        async with self._get_lock(show_id):
            if show_id not in self._seats:
                ordered = sorted(seat_ids)
                self._show_seats[show_id] = ordered
                self._seats[show_id] = {
                    sid: SeatRecord(show_id=show_id, seat_id=sid, status=SeatStatus.AVAILABLE)
                    for sid in ordered
                }

    async def acquire_hold(
        self,
        show_id: str,
        seat_ids: List[str],
        user_id: str,
        hold_id: str,
        ttl_ms: int,
        now_ms: Optional[int] = None,
    ) -> HoldRecord:
        now = now_ms if now_ms is not None else _now_ms()
        ordered_seats = sorted(set(seat_ids))
        events: List[SeatEvent] = []

        async with self._get_lock(show_id):
            events.extend(self._purge_expired_for_show(show_id, now))
            show_map = self._seats.get(show_id)
            if show_map is None:
                raise SeatUnavailableError(f"Unknown show '{show_id}'")

            unavailable = []
            for sid in ordered_seats:
                seat = show_map.get(sid)
                if seat is None or seat.status != SeatStatus.AVAILABLE:
                    unavailable.append(sid)

            if unavailable:
                for ev in events:
                    self._publish(ev)
                raise SeatUnavailableError(
                    f"Seats unavailable: {', '.join(unavailable)}",
                    details={"unavailable_seats": unavailable},
                )

            expires_at = now + ttl_ms
            for sid in ordered_seats:
                seat = show_map[sid]
                seat.status = SeatStatus.HELD
                seat.hold_id = hold_id
                seat.user_id = user_id
                seat.expires_at_ms = expires_at

            hold = HoldRecord(
                hold_id=hold_id,
                show_id=show_id,
                user_id=user_id,
                seat_ids=ordered_seats,
                status=HoldStatus.HELD,
                expires_at_ms=expires_at,
                created_at_ms=now,
            )
            self._holds[hold_id] = hold
            events.append(
                SeatEvent(
                    show_id=show_id,
                    seat_ids=ordered_seats,
                    status=SeatStatus.HELD,
                    hold_id=hold_id,
                    timestamp_ms=now,
                )
            )

        for ev in events:
            self._publish(ev)
        return hold

    async def begin_payment(
        self,
        hold_id: str,
        user_id: str,
        grace_ttl_ms: int,
        now_ms: Optional[int] = None,
    ) -> HoldRecord:
        now = now_ms if now_ms is not None else _now_ms()
        hold = self._holds.get(hold_id)
        if hold is None:
            raise HoldNotFoundError(f"Hold '{hold_id}' not found")

        events: List[SeatEvent] = []
        async with self._get_lock(hold.show_id):
            events.extend(self._purge_expired_for_show(hold.show_id, now))
            if hold.user_id != user_id:
                raise HoldOwnershipError("Hold belongs to another user")
            if hold.status == HoldStatus.EXPIRED or now >= hold.expires_at_ms:
                hold.status = HoldStatus.EXPIRED
                for ev in events:
                    self._publish(ev)
                raise HoldExpiredError("Hold has expired")
            if hold.status != HoldStatus.HELD:
                raise InvalidStateTransitionError(f"Cannot start payment from hold status {hold.status.value}")

            show_map = self._seats[hold.show_id]
            new_expires = now + grace_ttl_ms
            for sid in hold.seat_ids:
                seat = show_map[sid]
                if seat.hold_id != hold_id or seat.status != SeatStatus.HELD:
                    raise HoldExpiredError("Seat hold is no longer active")
                seat.status = SeatStatus.PAYING
                seat.expires_at_ms = new_expires

            hold.status = HoldStatus.PAYING
            hold.expires_at_ms = new_expires
            events.append(
                SeatEvent(
                    show_id=hold.show_id,
                    seat_ids=list(hold.seat_ids),
                    status=SeatStatus.PAYING,
                    hold_id=hold_id,
                    timestamp_ms=now,
                )
            )

        for ev in events:
            self._publish(ev)
        return hold

    async def mark_sold(
        self,
        hold_id: str,
        booking_id: str,
        now_ms: Optional[int] = None,
    ) -> HoldRecord:
        now = now_ms if now_ms is not None else _now_ms()
        hold = self._holds.get(hold_id)
        if hold is None:
            raise HoldNotFoundError(f"Hold '{hold_id}' not found")

        events: List[SeatEvent] = []
        async with self._get_lock(hold.show_id):
            show_map = self._seats[hold.show_id]
            if hold.status == HoldStatus.COMPLETED:
                return hold
            if hold.status != HoldStatus.PAYING:
                raise InvalidStateTransitionError(f"Cannot mark sold from status {hold.status.value}")

            for sid in hold.seat_ids:
                seat = show_map[sid]
                if seat.hold_id != hold_id and seat.status != SeatStatus.SOLD:
                    raise InvalidStateTransitionError(f"Seat {sid} is not locked by hold {hold_id}")
                seat.status = SeatStatus.SOLD
                seat.booking_id = booking_id
                seat.expires_at_ms = None

            hold.status = HoldStatus.COMPLETED
            events.append(
                SeatEvent(
                    show_id=hold.show_id,
                    seat_ids=list(hold.seat_ids),
                    status=SeatStatus.SOLD,
                    hold_id=hold_id,
                    booking_id=booking_id,
                    timestamp_ms=now,
                )
            )

        for ev in events:
            self._publish(ev)
        return hold

    async def release_hold(
        self,
        hold_id: str,
        user_id: Optional[str] = None,
        force: bool = False,
        now_ms: Optional[int] = None,
    ) -> Optional[HoldRecord]:
        now = now_ms if now_ms is not None else _now_ms()
        hold = self._holds.get(hold_id)
        if hold is None:
            return None

        events: List[SeatEvent] = []
        async with self._get_lock(hold.show_id):
            events.extend(self._purge_expired_for_show(hold.show_id, now))
            if not force and user_id is not None and hold.user_id != user_id:
                raise HoldOwnershipError("Hold belongs to another user")
            if hold.status == HoldStatus.COMPLETED:
                raise InvalidStateTransitionError("Cannot release a completed booking")
            if hold.status == HoldStatus.PAYING and not force:
                raise InvalidStateTransitionError("Cannot release hold while payment is in progress")

            show_map = self._seats[hold.show_id]
            freed = []
            for sid in hold.seat_ids:
                seat = show_map[sid]
                if seat.hold_id == hold_id and seat.status in (SeatStatus.HELD, SeatStatus.PAYING):
                    seat.status = SeatStatus.AVAILABLE
                    seat.hold_id = None
                    seat.user_id = None
                    seat.expires_at_ms = None
                    freed.append(sid)

            if hold.status not in (HoldStatus.EXPIRED, HoldStatus.COMPLETED):
                hold.status = HoldStatus.RELEASED
            if freed:
                events.append(
                    SeatEvent(
                        show_id=hold.show_id,
                        seat_ids=sorted(freed),
                        status=SeatStatus.AVAILABLE,
                        hold_id=hold_id,
                        timestamp_ms=now,
                    )
                )

        for ev in events:
            self._publish(ev)
        return hold

    async def get_hold(self, hold_id: str, now_ms: Optional[int] = None) -> Optional[HoldRecord]:
        now = now_ms if now_ms is not None else _now_ms()
        hold = self._holds.get(hold_id)
        if hold is None:
            return None
        async with self._get_lock(hold.show_id):
            events = self._purge_expired_for_show(hold.show_id, now)
        for ev in events:
            self._publish(ev)
        if hold.status in (HoldStatus.EXPIRED, HoldStatus.RELEASED):
            return None
        return hold

    async def get_seat_states(self, show_id: str, now_ms: Optional[int] = None) -> Dict[str, SeatStatus]:
        now = now_ms if now_ms is not None else _now_ms()
        events: List[SeatEvent] = []
        async with self._get_lock(show_id):
            events.extend(self._purge_expired_for_show(show_id, now))
            show_map = self._seats.get(show_id, {})
            snapshot = {sid: rec.status for sid, rec in show_map.items()}
        for ev in events:
            self._publish(ev)
        return snapshot

    async def reap_expired_holds(self, now_ms: Optional[int] = None, limit: int = 500) -> List[str]:
        now = now_ms if now_ms is not None else _now_ms()
        reaped: List[str] = []
        for show_id in list(self._seats.keys()):
            events: List[SeatEvent] = []
            async with self._get_lock(show_id):
                events.extend(self._purge_expired_for_show(show_id, now))
            for ev in events:
                if ev.hold_id:
                    reaped.append(ev.hold_id)
                self._publish(ev)
            if len(reaped) >= limit:
                break
        return reaped[:limit]

    async def rebuild_from_snapshot(
        self,
        show_id: str,
        all_seat_ids: List[str],
        sold_seat_ids: List[str],
        active_holds: List[HoldRecord],
        now_ms: Optional[int] = None,
    ) -> None:
        now = now_ms if now_ms is not None else _now_ms()
        sold_set = set(sold_seat_ids)
        async with self._get_lock(show_id):
            ordered = sorted(all_seat_ids)
            self._show_seats[show_id] = ordered
            seat_map: Dict[str, SeatRecord] = {}
            for sid in ordered:
                if sid in sold_set:
                    seat_map[sid] = SeatRecord(show_id=show_id, seat_id=sid, status=SeatStatus.SOLD)
                else:
                    seat_map[sid] = SeatRecord(show_id=show_id, seat_id=sid, status=SeatStatus.AVAILABLE)

            for h in active_holds:
                if h.expires_at_ms <= now:
                    continue
                if any(sid in sold_set for sid in h.seat_ids):
                    continue
                seat_status = SeatStatus.PAYING if h.status == HoldStatus.PAYING else SeatStatus.HELD
                for sid in h.seat_ids:
                    if sid in seat_map:
                        seat_map[sid].status = seat_status
                        seat_map[sid].hold_id = h.hold_id
                        seat_map[sid].user_id = h.user_id
                        seat_map[sid].expires_at_ms = h.expires_at_ms
                self._holds[h.hold_id] = h

            self._seats[show_id] = seat_map

    async def get_sold_seats(self, show_id: str) -> List[str]:
        async with self._get_lock(show_id):
            show_map = self._seats.get(show_id, {})
            return sorted([sid for sid, rec in show_map.items() if rec.status == SeatStatus.SOLD])

    async def subscribe(self, show_id: str) -> AsyncIterator[SeatEvent]:
        queue: asyncio.Queue[SeatEvent] = asyncio.Queue(maxsize=256)
        self._subscribers.setdefault(show_id, set()).add(queue)
        try:
            while True:
                event = await queue.get()
                yield event
        finally:
            self._subscribers.get(show_id, set()).discard(queue)
