import asyncio
import logging
import redis.asyncio as redis

from app.core.config import settings
from app.core.logging import setup_logging
from app.db.session import AsyncSessionLocal, init_db
from app.services.payment_gateway import MockPaymentGateway
from app.services.seat_map_cache import SeatMapCache
from app.store.memory_store import MemorySeatStore
from app.store.redis_store import RedisSeatStore
from app.workers.reaper import HoldReaperWorker
from app.workers.reconciler import PaymentReconcilerWorker

logger = logging.getLogger(__name__)


async def main() -> None:
    setup_logging()
    await init_db()

    if settings.store_backend == "redis":
        client = redis.from_url(settings.redis_url)
        store = RedisSeatStore(client)
    else:
        store = MemorySeatStore()

    cache = SeatMapCache(store)
    gateway = MockPaymentGateway()
    reaper = HoldReaperWorker(store, cache)
    reconciler = PaymentReconcilerWorker(store, gateway, cache)

    logger.info("Background worker started (reaper + reconciler)")
    while True:
        try:
            async with AsyncSessionLocal() as db:
                await reaper.run_once(db)
                await reconciler.run_once(db)
        except Exception:
            logger.exception("Worker iteration failed")
        await asyncio.sleep(2.0)


if __name__ == "__main__":
    asyncio.run(main())
