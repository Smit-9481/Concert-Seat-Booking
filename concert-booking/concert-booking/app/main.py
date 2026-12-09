from contextlib import asynccontextmanager
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
import redis.asyncio as redis

from app.api.routes import router
from app.core.config import settings
from app.core.logging import setup_logging
from app.db.models import Show
from app.db.session import AsyncSessionLocal, init_db
from app.domain.errors import BookingDomainError
from app.domain.state_machine import generate_show_seat_ids
from app.ml.adaptive_ttl import AdaptiveTTLAdvisor
from app.ml.bot_detector import BotDetector
from app.ml.forecast import DemandForecaster
from app.ml.seat_ranker import SeatRanker
from app.services.hold_service import HoldService
from app.services.payment_gateway import MockPaymentGateway
from app.services.payment_service import PaymentService
from app.services.queue_service import VirtualWaitingRoom
from app.services.seat_map_cache import SeatMapCache
from app.store.memory_store import MemorySeatStore
from app.store.redis_store import RedisSeatStore


def create_app(
    store_override=None,
    session_factory_override=None,
    seed_default_show: bool = True,
) -> FastAPI:
    setup_logging()
    session_factory = session_factory_override or AsyncSessionLocal

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await init_db()

        redis_client = None
        if store_override is not None:
            store = store_override
        elif settings.store_backend == "redis":
            redis_client = redis.from_url(settings.redis_url)
            store = RedisSeatStore(redis_client)
        else:
            store = MemorySeatStore()

        seat_map_cache = SeatMapCache(store, ttl_seconds=settings.seat_map_cache_ttl_seconds)
        seat_ranker = SeatRanker(enabled=settings.ml_seat_ranker_enabled)
        bot_detector = BotDetector(enabled=settings.ml_bot_detection_enabled)
        adaptive_ttl = AdaptiveTTLAdvisor(
            enabled=settings.ml_adaptive_ttl_enabled,
            base_ttl_seconds=settings.default_hold_ttl_seconds,
        )
        forecaster = DemandForecaster(enabled=settings.ml_forecast_enabled)
        waiting_room = VirtualWaitingRoom(
            enabled=settings.waiting_room_enabled,
            admission_rate_per_sec=settings.waiting_room_admission_rate_per_sec,
            max_active=settings.waiting_room_max_active,
        )
        gateway = MockPaymentGateway()
        hold_service = HoldService(store=store, seat_map_cache=seat_map_cache, seat_ranker=seat_ranker)
        payment_service = PaymentService(store=store, gateway=gateway, seat_map_cache=seat_map_cache)

        app.state.seat_store = store
        app.state.seat_map_cache = seat_map_cache
        app.state.seat_ranker = seat_ranker
        app.state.bot_detector = bot_detector
        app.state.adaptive_ttl = adaptive_ttl
        app.state.forecaster = forecaster
        app.state.waiting_room = waiting_room
        app.state.payment_gateway = gateway
        app.state.hold_service = hold_service
        app.state.payment_service = payment_service
        app.state.show_seat_ids = {}

        if seed_default_show:
            async with session_factory() as db:
                default_show = await db.get(Show, settings.default_show_id)
                if default_show is None:
                    default_show = Show(
                        id=settings.default_show_id,
                        name=settings.default_show_name,
                        venue=settings.default_show_venue,
                        total_seats=settings.default_show_rows * settings.default_show_cols,
                        rows=settings.default_show_rows,
                        cols=settings.default_show_cols,
                    )
                    db.add(default_show)
                    await db.commit()

                all_seats = generate_show_seat_ids(default_show.rows, default_show.cols)
                app.state.show_seat_ids[default_show.id] = all_seats
                await store.init_show(default_show.id, all_seats)
                # Rebuild Redis/Memory state from Postgres on startup (crash recovery)
                await hold_service.rebuild_store_from_db(db, default_show, all_seats)

        yield

        if redis_client is not None:
            await redis_client.aclose()

    app = FastAPI(
        title=settings.app_name,
        version="1.0.0",
        lifespan=lifespan,
    )

    @app.exception_handler(BookingDomainError)
    async def domain_error_handler(request: Request, exc: BookingDomainError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={
                "error": exc.error_code,
                "message": exc.message,
                "details": exc.details,
            },
        )

    app.include_router(router)
    return app


app = create_app()
