import json
import uuid
from datetime import datetime, timezone
from typing import Dict, List, Optional
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.db.models import Hold, Show, Ticket
from app.domain.errors import HoldNotFoundError, SeatUnavailableError, ValidationDomainError
from app.domain.models import HoldRecord, HoldStatus, SeatStatus
from app.ml.seat_ranker import SeatRanker
from app.services.seat_map_cache import SeatMapCache
from app.store.base import SeatStore


class HoldService:
    def __init__(
        self,
        store: SeatStore,
        seat_map_cache: SeatMapCache,
        seat_ranker: SeatRanker,
    ) -> None:
        self.store = store
        self.seat_map_cache = seat_map_cache
        self.seat_ranker = seat_ranker

    async def create_hold(
        self,
        db: AsyncSession,
        show_id: str,
        user_id: str,
        seat_ids: List[str],
        ttl_seconds: Optional[int] = None,
    ) -> HoldRecord:
        unique_seats = sorted(set(seat_ids))
        if not unique_seats:
            raise ValidationDomainError("At least one seat_id is required")
        if len(unique_seats) > settings.max_seats_per_hold:
            raise ValidationDomainError(
                f"Cannot hold more than {settings.max_seats_per_hold} seats in one request"
            )

        show = await db.get(Show, show_id)
        if show is None:
            raise ValidationDomainError(f"Show '{show_id}' does not exist")

        ttl = ttl_seconds or settings.default_hold_ttl_seconds
        hold_id = f"hold_{uuid.uuid4().hex[:16]}"

        try:
            hold = await self.store.acquire_hold(
                show_id=show_id,
                seat_ids=unique_seats,
                user_id=user_id,
                hold_id=hold_id,
                ttl_ms=ttl * 1000,
            )
        except SeatUnavailableError as exc:
            # Fail fast on conflict and suggest best available contiguous seats nearby
            states = await self.store.get_seat_states(show_id)
            alternatives = self.seat_ranker.recommend_contiguous(
                seat_states=states,
                count=len(unique_seats),
                total_rows=show.rows,
                total_cols=show.cols,
                top_k=3,
            )
            exc.details["alternatives"] = alternatives
            raise

        # Persist hold metadata to Postgres for Redis crash recovery
        db_hold = Hold(
            hold_id=hold.hold_id,
            show_id=hold.show_id,
            user_id=hold.user_id,
            seat_ids_json=json.dumps(hold.seat_ids),
            status=hold.status.value,
            expires_at=datetime.fromtimestamp(hold.expires_at_ms / 1000.0, tz=timezone.utc),
        )
        db.add(db_hold)
        await db.commit()
        self.seat_map_cache.invalidate(show_id)
        return hold

    async def release_hold(
        self,
        db: AsyncSession,
        hold_id: str,
        user_id: str,
    ) -> HoldRecord:
        hold = await self.store.release_hold(hold_id=hold_id, user_id=user_id, force=False)
        if hold is None:
            raise HoldNotFoundError(f"Hold '{hold_id}' not found or already expired")

        db_hold = await db.get(Hold, hold_id)
        if db_hold is not None:
            db_hold.status = HoldStatus.RELEASED.value
            await db.commit()

        self.seat_map_cache.invalidate(hold.show_id)
        return hold

    async def rebuild_store_from_db(self, db: AsyncSession, show: Show, all_seat_ids: List[str]) -> None:
        """Rebuilds hot Redis/Memory state from Postgres source of truth on startup/crash recovery."""
        sold_res = await db.execute(select(Ticket.seat_id).where(Ticket.show_id == show.id))
        sold_seat_ids = [row[0] for row in sold_res.all()]

        now = datetime.now(timezone.utc)
        holds_res = await db.execute(
            select(Hold).where(
                Hold.show_id == show.id,
                Hold.status.in_([HoldStatus.HELD.value, HoldStatus.PAYING.value]),
                Hold.expires_at > now,
            )
        )
        active_holds: List[HoldRecord] = []
        for h in holds_res.scalars().all():
            active_holds.append(
                HoldRecord(
                    hold_id=h.hold_id,
                    show_id=h.show_id,
                    user_id=h.user_id,
                    seat_ids=json.loads(h.seat_ids_json),
                    status=HoldStatus(h.status),
                    expires_at_ms=int(h.expires_at.timestamp() * 1000),
                    created_at_ms=int(h.created_at.timestamp() * 1000),
                )
            )

        await self.store.rebuild_from_snapshot(
            show_id=show.id,
            all_seat_ids=all_seat_ids,
            sold_seat_ids=sold_seat_ids,
            active_holds=active_holds,
        )
        self.seat_map_cache.invalidate(show.id)
