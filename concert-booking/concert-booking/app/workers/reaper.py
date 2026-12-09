import logging
from datetime import datetime, timezone
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Hold
from app.domain.models import HoldStatus
from app.services.seat_map_cache import SeatMapCache
from app.store.base import SeatStore

logger = logging.getLogger(__name__)


class HoldReaperWorker:
    """
    Scans expired holds in hot store + Postgres, cleans stale metadata,
    and emits seat-freed events for SSE subscribers.
    """

    def __init__(self, store: SeatStore, seat_map_cache: SeatMapCache) -> None:
        self.store = store
        self.seat_map_cache = seat_map_cache

    async def run_once(self, db: AsyncSession) -> int:
        reaped_ids = await self.store.reap_expired_holds(limit=500)
        now = datetime.now(timezone.utc)
        stmt = (
            update(Hold)
            .where(
                Hold.status.in_([HoldStatus.HELD.value, HoldStatus.PAYING.value]),
                Hold.expires_at <= now,
            )
            .values(status=HoldStatus.EXPIRED.value)
        )
        res = await db.execute(stmt)
        await db.commit()
        total = max(len(reaped_ids), res.rowcount or 0)
        if total > 0:
            logger.info("Reaped %s expired holds", total)
        return total
