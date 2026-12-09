import json
import time
from pathlib import Path
from typing import AsyncIterator, Dict, List, Optional
import redis.asyncio as redis

from app.domain.errors import (
    HoldExpiredError,
    HoldNotFoundError,
    HoldOwnershipError,
    InvalidStateTransitionError,
    SeatUnavailableError,
)
from app.domain.models import HoldRecord, HoldStatus, SeatEvent, SeatStatus
from app.store.base import SeatStore

LUA_DIR = Path(__file__).parent / "lua"


def _now_ms() -> int:
    return int(time.time() * 1000)


class RedisSeatStore(SeatStore):
    """
    Production Redis SeatStore using atomic Lua scripts and cluster hash-tags:
      - Seat key:        {<show_id>}:seat:<seat_id>
      - Hold meta key:   {<show_id>}:hold:<hold_id>
      - Hold lookup key: hold_lookup:<hold_id> -> <show_id>
      - Expiry ZSET:     {<show_id>}:hold_expiries
      - Sold SET:        {<show_id>}:sold_seats
      - PubSub channel:  {<show_id>}:events
    """

    def __init__(self, client: redis.Redis) -> None:
        self.redis = client
        self._show_seats: Dict[str, List[str]] = {}
        self._acquire_sha: Optional[str] = None
        self._begin_pay_sha: Optional[str] = None
        self._mark_sold_sha: Optional[str] = None
        self._release_sha: Optional[str] = None

    @staticmethod
    def _seat_key(show_id: str, seat_id: str) -> str:
        return f"{{{show_id}}}:seat:{seat_id}"

    @staticmethod
    def _hold_meta_key(show_id: str, hold_id: str) -> str:
        return f"{{{show_id}}}:hold:{hold_id}"

    @staticmethod
    def _hold_lookup_key(hold_id: str) -> str:
        return f"hold_lookup:{hold_id}"

    @staticmethod
    def _expiry_zset_key(show_id: str) -> str:
        return f"{{{show_id}}}:hold_expiries"

    @staticmethod
    def _sold_set_key(show_id: str) -> str:
        return f"{{{show_id}}}:sold_seats"

    @staticmethod
    def _channel_key(show_id: str) -> str:
        return f"{{{show_id}}}:events"

    async def _ensure_scripts(self) -> None:
        if self._acquire_sha is None:
            self._acquire_sha = await self.redis.script_load((LUA_DIR / "acquire_hold.lua").read_text())
        if self._begin_pay_sha is None:
            self._begin_pay_sha = await self.redis.script_load((LUA_DIR / "begin_payment.lua").read_text())
        if self._mark_sold_sha is None:
            self._mark_sold_sha = await self.redis.script_load((LUA_DIR / "mark_sold.lua").read_text())
        if self._release_sha is None:
            self._release_sha = await self.redis.script_load((LUA_DIR / "release_hold.lua").read_text())

    async def init_show(self, show_id: str, seat_ids: List[str]) -> None:
        ordered = sorted(seat_ids)
        self._show_seats[show_id] = ordered
        await self.redis.sadd("active_shows", show_id)

    async def _publish_event(self, event: SeatEvent) -> None:
        payload = json.dumps(
            {
                "show_id": event.show_id,
                "seat_ids": event.seat_ids,
                "status": event.status.value,
                "hold_id": event.hold_id,
                "booking_id": event.booking_id,
                "timestamp_ms": event.timestamp_ms,
            }
        )
        await self.redis.publish(self._channel_key(event.show_id), payload)

    async def acquire_hold(
        self,
        show_id: str,
        seat_ids: List[str],
        user_id: str,
        hold_id: str,
        ttl_ms: int,
        now_ms: Optional[int] = None,
    ) -> HoldRecord:
        await self._ensure_scripts()
        now = now_ms if now_ms is not None else _now_ms()
        ordered_seats = sorted(set(seat_ids))
        expires_at = now + ttl_ms

        hold = HoldRecord(
            hold_id=hold_id,
            show_id=show_id,
            user_id=user_id,
            seat_ids=ordered_seats,
            status=HoldStatus.HELD,
            expires_at_ms=expires_at,
            created_at_ms=now,
        )
        meta_json = json.dumps(
            {
                "hold_id": hold.hold_id,
                "show_id": hold.show_id,
                "user_id": hold.user_id,
                "seat_ids": hold.seat_ids,
                "status": hold.status.value,
                "expires_at_ms": hold.expires_at_ms,
                "created_at_ms": hold.created_at_ms,
            }
        )

        keys = [self._seat_key(show_id, sid) for sid in ordered_seats]
        res = await self.redis.evalsha(
            self._acquire_sha,
            len(keys),
            *keys,
            hold_id,
            user_id,
            str(ttl_ms),
            str(expires_at),
            self._hold_meta_key(show_id, hold_id),
            meta_json,
            self._expiry_zset_key(show_id),
        )
        if int(res[0]) != 1:
            conflict_key = res[1].decode() if isinstance(res[1], bytes) else str(res[1])
            seat_id = conflict_key.split(":seat:")[-1]
            raise SeatUnavailableError(
                f"Seat {seat_id} is already held or sold",
                details={"unavailable_seats": [seat_id]},
            )

        await self.redis.set(self._hold_lookup_key(hold_id), show_id, px=ttl_ms + 120000)
        await self._publish_event(
            SeatEvent(
                show_id=show_id,
                seat_ids=ordered_seats,
                status=SeatStatus.HELD,
                hold_id=hold_id,
                timestamp_ms=now,
            )
        )
        return hold

    async def _load_hold_meta(self, hold_id: str) -> HoldRecord:
        show_id_raw = await self.redis.get(self._hold_lookup_key(hold_id))
        if not show_id_raw:
            raise HoldNotFoundError(f"Hold '{hold_id}' not found or expired")
        show_id = show_id_raw.decode() if isinstance(show_id_raw, bytes) else str(show_id_raw)
        meta_raw = await self.redis.get(self._hold_meta_key(show_id, hold_id))
        if not meta_raw:
            raise HoldExpiredError(f"Hold '{hold_id}' metadata expired")
        data = json.loads(meta_raw.decode() if isinstance(meta_raw, bytes) else meta_raw)
        return HoldRecord(
            hold_id=data["hold_id"],
            show_id=data["show_id"],
            user_id=data["user_id"],
            seat_ids=data["seat_ids"],
            status=HoldStatus(data["status"]),
            expires_at_ms=int(data["expires_at_ms"]),
            created_at_ms=int(data["created_at_ms"]),
        )

    async def begin_payment(
        self,
        hold_id: str,
        user_id: str,
        grace_ttl_ms: int,
        now_ms: Optional[int] = None,
    ) -> HoldRecord:
        await self._ensure_scripts()
        now = now_ms if now_ms is not None else _now_ms()
        hold = await self._load_hold_meta(hold_id)
        if hold.user_id != user_id:
            raise HoldOwnershipError("Hold belongs to another user")

        new_expires = now + grace_ttl_ms
        hold.status = HoldStatus.PAYING
        hold.expires_at_ms = new_expires

        updated_meta = json.dumps(
            {
                "hold_id": hold.hold_id,
                "show_id": hold.show_id,
                "user_id": hold.user_id,
                "seat_ids": hold.seat_ids,
                "status": hold.status.value,
                "expires_at_ms": hold.expires_at_ms,
                "created_at_ms": hold.created_at_ms,
            }
        )

        keys = [self._seat_key(hold.show_id, sid) for sid in hold.seat_ids]
        res = await self.redis.evalsha(
            self._begin_pay_sha,
            len(keys),
            *keys,
            hold_id,
            user_id,
            str(grace_ttl_ms),
            str(new_expires),
            self._hold_meta_key(hold.show_id, hold_id),
            updated_meta,
            self._expiry_zset_key(hold.show_id),
        )
        if int(res[0]) != 1:
            reason = res[1].decode() if isinstance(res[1], bytes) else str(res[1])
            if reason == "HOLD_FORBIDDEN":
                raise HoldOwnershipError("Hold belongs to another user")
            if reason in ("HOLD_EXPIRED", "HOLD_CONFLICT"):
                raise HoldExpiredError("Hold expired before payment started")
            raise InvalidStateTransitionError(f"Cannot begin payment: {reason}")

        await self.redis.pexpire(self._hold_lookup_key(hold_id), grace_ttl_ms + 120000)
        await self._publish_event(
            SeatEvent(
                show_id=hold.show_id,
                seat_ids=hold.seat_ids,
                status=SeatStatus.PAYING,
                hold_id=hold_id,
                timestamp_ms=now,
            )
        )
        return hold

    async def mark_sold(
        self,
        hold_id: str,
        booking_id: str,
        now_ms: Optional[int] = None,
    ) -> HoldRecord:
        await self._ensure_scripts()
        now = now_ms if now_ms is not None else _now_ms()
        hold = await self._load_hold_meta(hold_id)
        keys = [self._seat_key(hold.show_id, sid) for sid in hold.seat_ids]
        res = await self.redis.evalsha(
            self._mark_sold_sha,
            len(keys),
            *keys,
            hold_id,
            booking_id,
            self._hold_meta_key(hold.show_id, hold_id),
            self._expiry_zset_key(hold.show_id),
            self._sold_set_key(hold.show_id),
        )
        if int(res[0]) != 1:
            reason = res[1].decode() if isinstance(res[1], bytes) else str(res[1])
            raise InvalidStateTransitionError(f"Failed to mark seats sold: {reason}")

        hold.status = HoldStatus.COMPLETED
        await self._publish_event(
            SeatEvent(
                show_id=hold.show_id,
                seat_ids=hold.seat_ids,
                status=SeatStatus.SOLD,
                hold_id=hold_id,
                booking_id=booking_id,
                timestamp_ms=now,
            )
        )
        return hold

    async def release_hold(
        self,
        hold_id: str,
        user_id: Optional[str] = None,
        force: bool = False,
        now_ms: Optional[int] = None,
    ) -> Optional[HoldRecord]:
        await self._ensure_scripts()
        now = now_ms if now_ms is not None else _now_ms()
        try:
            hold = await self._load_hold_meta(hold_id)
        except (HoldNotFoundError, HoldExpiredError):
            return None

        keys = [self._seat_key(hold.show_id, sid) for sid in hold.seat_ids]
        res = await self.redis.evalsha(
            self._release_sha,
            len(keys),
            *keys,
            hold_id,
            user_id or "",
            "1" if force else "0",
            self._hold_meta_key(hold.show_id, hold_id),
            self._expiry_zset_key(hold.show_id),
        )
        if int(res[0]) != 1:
            reason = res[1].decode() if isinstance(res[1], bytes) else str(res[1])
            if reason == "HOLD_FORBIDDEN":
                raise HoldOwnershipError("Hold belongs to another user")
            raise InvalidStateTransitionError(f"Cannot release hold: {reason}")

        await self.redis.delete(self._hold_lookup_key(hold_id))
        hold.status = HoldStatus.RELEASED
        await self._publish_event(
            SeatEvent(
                show_id=hold.show_id,
                seat_ids=hold.seat_ids,
                status=SeatStatus.AVAILABLE,
                hold_id=hold_id,
                timestamp_ms=now,
            )
        )
        return hold

    async def get_hold(self, hold_id: str, now_ms: Optional[int] = None) -> Optional[HoldRecord]:
        now = now_ms if now_ms is not None else _now_ms()
        try:
            hold = await self._load_hold_meta(hold_id)
        except (HoldNotFoundError, HoldExpiredError):
            return None
        if now >= hold.expires_at_ms:
            return None
        return hold

    async def get_seat_states(self, show_id: str, now_ms: Optional[int] = None) -> Dict[str, SeatStatus]:
        seat_ids = self._show_seats.get(show_id, [])
        if not seat_ids:
            return {}
        pipe = self.redis.pipeline(transaction=False)
        for sid in seat_ids:
            pipe.get(self._seat_key(show_id, sid))
        raw_values = await pipe.execute()

        result: Dict[str, SeatStatus] = {}
        for sid, raw in zip(seat_ids, raw_values):
            if raw is None:
                result[sid] = SeatStatus.AVAILABLE
            else:
                decoded = raw.decode() if isinstance(raw, bytes) else str(raw)
                status_str = decoded.split("|", 1)[0]
                result[sid] = SeatStatus(status_str)
        return result

    async def reap_expired_holds(self, now_ms: Optional[int] = None, limit: int = 500) -> List[str]:
        now = now_ms if now_ms is not None else _now_ms()
        shows_raw = await self.redis.smembers("active_shows")
        shows = [s.decode() if isinstance(s, bytes) else str(s) for s in shows_raw]
        reaped: List[str] = []

        for show_id in shows:
            zkey = self._expiry_zset_key(show_id)
            expired_raw = await self.redis.zrangebyscore(zkey, 0, now, start=0, num=limit)
            for hid_raw in expired_raw:
                hid = hid_raw.decode() if isinstance(hid_raw, bytes) else str(hid_raw)
                meta_key = self._hold_meta_key(show_id, hid)
                meta_raw = await self.redis.get(meta_key)
                seat_ids: List[str] = []
                if meta_raw:
                    data = json.loads(meta_raw.decode() if isinstance(meta_raw, bytes) else meta_raw)
                    seat_ids = data.get("seat_ids", [])
                await self.redis.delete(meta_key, self._hold_lookup_key(hid))
                await self.redis.zrem(zkey, hid)
                reaped.append(hid)
                if seat_ids:
                    await self._publish_event(
                        SeatEvent(
                            show_id=show_id,
                            seat_ids=seat_ids,
                            status=SeatStatus.AVAILABLE,
                            hold_id=hid,
                            timestamp_ms=now,
                        )
                    )
                if len(reaped) >= limit:
                    return reaped
        return reaped

    async def rebuild_from_snapshot(
        self,
        show_id: str,
        all_seat_ids: List[str],
        sold_seat_ids: List[str],
        active_holds: List[HoldRecord],
        now_ms: Optional[int] = None,
    ) -> None:
        now = now_ms if now_ms is not None else _now_ms()
        ordered = sorted(all_seat_ids)
        self._show_seats[show_id] = ordered

        pipe = self.redis.pipeline(transaction=False)
        pipe.sadd("active_shows", show_id)
        pipe.delete(self._expiry_zset_key(show_id), self._sold_set_key(show_id))
        for sid in ordered:
            pipe.delete(self._seat_key(show_id, sid))

        sold_set = set(sold_seat_ids)
        for sid in sold_set:
            pipe.set(self._seat_key(show_id, sid), f"SOLD|rebuilt|system|0")
            pipe.sadd(self._sold_set_key(show_id), sid)

        for h in active_holds:
            remaining_ms = h.expires_at_ms - now
            if remaining_ms <= 0 or any(sid in sold_set for sid in h.seat_ids):
                continue
            status_str = "PAYING" if h.status == HoldStatus.PAYING else "HELD"
            for sid in h.seat_ids:
                pipe.set(
                    self._seat_key(show_id, sid),
                    f"{status_str}|{h.hold_id}|{h.user_id}|{h.expires_at_ms}",
                    px=remaining_ms,
                )
            meta_json = json.dumps(
                {
                    "hold_id": h.hold_id,
                    "show_id": h.show_id,
                    "user_id": h.user_id,
                    "seat_ids": h.seat_ids,
                    "status": h.status.value,
                    "expires_at_ms": h.expires_at_ms,
                    "created_at_ms": h.created_at_ms,
                }
            )
            pipe.set(self._hold_meta_key(show_id, h.hold_id), meta_json, px=remaining_ms + 60000)
            pipe.set(self._hold_lookup_key(h.hold_id), show_id, px=remaining_ms + 120000)
            pipe.zadd(self._expiry_zset_key(show_id), {h.hold_id: h.expires_at_ms})

        await pipe.execute()

    async def get_sold_seats(self, show_id: str) -> List[str]:
        raw = await self.redis.smembers(self._sold_set_key(show_id))
        return sorted([s.decode() if isinstance(s, bytes) else str(s) for s in raw])

    async def subscribe(self, show_id: str) -> AsyncIterator[SeatEvent]:
        pubsub = self.redis.pubsub()
        await pubsub.subscribe(self._channel_key(show_id))
        try:
            async for message in pubsub.listen():
                if message["type"] != "message":
                    continue
                raw = message["data"]
                data = json.loads(raw.decode() if isinstance(raw, bytes) else raw)
                yield SeatEvent(
                    show_id=data["show_id"],
                    seat_ids=data["seat_ids"],
                    status=SeatStatus(data["status"]),
                    hold_id=data.get("hold_id"),
                    booking_id=data.get("booking_id"),
                    timestamp_ms=int(data["timestamp_ms"]),
                )
        finally:
            await pubsub.unsubscribe(self._channel_key(show_id))
            await pubsub.aclose()
