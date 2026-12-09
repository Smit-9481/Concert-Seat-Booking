import base64
import hashlib
import time
from dataclasses import dataclass
from typing import Dict, List, Tuple
from app.domain.models import SeatStatus
from app.store.base import SeatStore


@dataclass(slots=True)
class SeatMapSnapshot:
    show_id: str
    total_seats: int
    available_count: int
    held_count: int
    paying_count: int
    sold_count: int
    bitmap_b64: str
    etag: str
    generated_at: float


class SeatMapCache:
    """
    Builds a compact 1-bit-per-seat availability bitmap (~6.25 KB for 50,000 seats)
    with ETag and 1-second TTL caching so read spikes never hammer Redis or Postgres.
    """

    def __init__(self, store: SeatStore, ttl_seconds: float = 1.0) -> None:
        self.store = store
        self.ttl_seconds = ttl_seconds
        self._cache: Dict[str, SeatMapSnapshot] = {}

    def invalidate(self, show_id: str) -> None:
        self._cache.pop(show_id, None)

    async def get_snapshot(self, show_id: str, ordered_seat_ids: List[str]) -> SeatMapSnapshot:
        now = time.time()
        cached = self._cache.get(show_id)
        if cached and (now - cached.generated_at) < self.ttl_seconds:
            return cached

        states = await self.store.get_seat_states(show_id)
        total = len(ordered_seat_ids)
        byte_len = (total + 7) // 8
        buf = bytearray(byte_len)

        avail = held = paying = sold = 0
        for idx, sid in enumerate(ordered_seat_ids):
            st = states.get(sid, SeatStatus.AVAILABLE)
            if st == SeatStatus.AVAILABLE:
                avail += 1
                buf[idx >> 3] |= (1 << (idx & 7))
            elif st == SeatStatus.HELD:
                held += 1
            elif st == SeatStatus.PAYING:
                paying += 1
            elif st == SeatStatus.SOLD:
                sold += 1

        raw_bytes = bytes(buf)
        etag = f'W/"{hashlib.sha256(raw_bytes).hexdigest()[:16]}"'
        snap = SeatMapSnapshot(
            show_id=show_id,
            total_seats=total,
            available_count=avail,
            held_count=held,
            paying_count=paying,
            sold_count=sold,
            bitmap_b64=base64.b64encode(raw_bytes).decode("ascii"),
            etag=etag,
            generated_at=now,
        )
        self._cache[show_id] = snap
        return snap
