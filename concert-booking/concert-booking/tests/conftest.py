import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.db.models import Base, Show
from app.db.session import get_db_session
from app.domain.state_machine import generate_show_seat_ids
from app.main import create_app
from app.store.memory_store import MemorySeatStore


@pytest.fixture
async def test_ctx(tmp_path):
    db_path = tmp_path / "test_concert.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}", future=True)
    session_factory = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    store = MemorySeatStore()
    app = create_app(
        store_override=store,
        session_factory_override=session_factory,
        seed_default_show=False,
    )

    async def override_get_db():
        async with session_factory() as session:
            yield session

    app.dependency_overrides[get_db_session] = override_get_db

    async with app.router.lifespan_context(app):
        # Disable waiting room throttling in core functional tests unless specifically tested
        app.state.waiting_room.enabled = False

        # Create a 10x10 = 100 seat test show
        async with session_factory() as db:
            show = Show(
                id="show-test",
                name="Test Concert",
                venue="Test Arena",
                total_seats=100,
                rows=10,
                cols=10,
            )
            db.add(show)
            await db.commit()

        seats = generate_show_seat_ids(10, 10)
        await store.init_show("show-test", seats)
        app.state.show_seat_ids["show-test"] = seats

        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            yield {
                "app": app,
                "client": client,
                "store": store,
                "session_factory": session_factory,
                "seats": seats,
            }

    await engine.dispose()
