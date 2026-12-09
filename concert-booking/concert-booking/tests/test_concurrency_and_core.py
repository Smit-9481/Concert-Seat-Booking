import asyncio
import uuid
import pytest
from sqlalchemy import func, select

from app.db.models import Booking, Show, Ticket
from app.store.memory_store import MemorySeatStore
from app.workers.reaper import HoldReaperWorker
from app.workers.reconciler import PaymentReconcilerWorker


async def assert_db_invariants(session_factory, store, show_id: str):
    """Invariant checker: sold seats in hot store == ticket rows in Postgres, zero duplicates."""
    async with session_factory() as db:
        tickets_res = await db.execute(select(Ticket).where(Ticket.show_id == show_id))
        tickets = tickets_res.scalars().all()
        db_seat_ids = [t.seat_id for t in tickets]
        assert len(db_seat_ids) == len(set(db_seat_ids)), "Duplicate sold seat detected in Postgres!"

        sold_hot = await store.get_sold_seats(show_id)
        assert sorted(db_seat_ids) == sorted(sold_hot), "Mismatch between hot store SOLD seats and Postgres tickets!"


@pytest.mark.asyncio
async def test_same_seat_race_1000_concurrent(test_ctx):
    """1,000 concurrent tasks hit the exact same seat; exactly 1 wins."""
    client = test_ctx["client"]
    target_seat = "R001-S001"

    async def attempt_hold(idx: int):
        return await client.post(
            "/shows/show-test/holds",
            json={"user_id": f"user-{idx}", "seat_ids": [target_seat]},
        )

    responses = await asyncio.gather(*[attempt_hold(i) for i in range(1000)])
    successes = [r for r in responses if r.status_code == 201]
    conflicts = [r for r in responses if r.status_code == 409]

    assert len(successes) == 1
    assert len(conflicts) == 999
    # Verify 409 conflict includes ML/rule-based alternative seat suggestions
    sample_conflict = conflicts[0].json()
    assert len(sample_conflict["details"]["alternatives"]) > 0


@pytest.mark.asyncio
async def test_overlapping_multi_seat_requests_no_partial_holds(test_ctx):
    """Overlapping requests (A+B vs B+C) never deadlock and never create partial holds."""
    client = test_ctx["client"]
    seat_a, seat_b, seat_c = "R002-S001", "R002-S002", "R002-S003"

    r1, r2 = await asyncio.gather(
        client.post("/shows/show-test/holds", json={"user_id": "alice", "seat_ids": [seat_a, seat_b]}),
        client.post("/shows/show-test/holds", json={"user_id": "bob", "seat_ids": [seat_b, seat_c]}),
    )

    statuses = sorted([r1.status_code, r2.status_code])
    assert statuses == [201, 409]

    # Whichever lost must not hold its non-overlapping seat either
    states = await test_ctx["store"].get_seat_states("show-test")
    if r1.status_code == 201:
        assert states[seat_a].value == "HELD"
        assert states[seat_b].value == "HELD"
        assert states[seat_c].value == "AVAILABLE"
    else:
        assert states[seat_a].value == "AVAILABLE"
        assert states[seat_b].value == "HELD"
        assert states[seat_c].value == "HELD"


@pytest.mark.asyncio
async def test_hold_expiry_and_late_payer_rejected(test_ctx):
    """After hold TTL expires, seat is purchasable by someone else and original payer is rejected."""
    store = test_ctx["store"]
    client = test_ctx["client"]
    seat = "R003-S001"

    # Acquire hold directly with 100ms TTL at t=1000ms
    hold = await store.acquire_hold(
        show_id="show-test",
        seat_ids=[seat],
        user_id="slow-user",
        hold_id="hold_exp_test",
        ttl_ms=100,
        now_ms=1000,
    )
    assert hold.expires_at_ms == 1100

    # Advance time past expiry (t=1200ms): another user can now acquire the seat
    hold2 = await store.acquire_hold(
        show_id="show-test",
        seat_ids=[seat],
        user_id="fast-user",
        hold_id="hold_new_winner",
        ttl_ms=60000,
        now_ms=1200,
    )
    assert hold2.user_id == "fast-user"

    # Original payer attempts to pay -> rejected
    pay_resp = await client.post(
        "/holds/hold_exp_test/pay",
        headers={"Idempotency-Key": "idem-late-payer"},
        json={"user_id": "slow-user"},
    )
    assert pay_resp.status_code in (404, 409, 410)


@pytest.mark.asyncio
async def test_payment_during_expiry_boundary_grace_window(test_ctx):
    """Lock-first begin_payment extends TTL by grace window so hold never expires mid-payment."""
    client = test_ctx["client"]
    hold_resp = await client.post(
        "/shows/show-test/holds",
        json={"user_id": "user-grace", "seat_ids": ["R004-S001", "R004-S002"], "ttl_seconds": 5},
    )
    assert hold_resp.status_code == 201
    hold_id = hold_resp.json()["hold_id"]

    # Simulate slow gateway (0.2s) and race a second buyer trying to grab the same seats
    pay_task = client.post(
        f"/holds/{hold_id}/pay",
        headers={"Idempotency-Key": "idem-grace-1"},
        json={"user_id": "user-grace", "simulate_gateway_delay": 0.15},
    )
    steal_task = client.post(
        "/shows/show-test/holds",
        json={"user_id": "intruder", "seat_ids": ["R004-S001"]},
    )
    pay_res, steal_res = await asyncio.gather(pay_task, steal_task)

    assert pay_res.status_code == 200
    assert steal_res.status_code == 409
    await assert_db_invariants(test_ctx["session_factory"], test_ctx["store"], "show-test")


@pytest.mark.asyncio
async def test_retried_pay_request_exactly_one_charge(test_ctx):
    """Retrying POST /holds/{id}/pay with same Idempotency-Key executes gateway charge once."""
    client = test_ctx["client"]
    gateway = test_ctx["app"].state.payment_gateway
    before_count = gateway.charge_call_count

    hold_resp = await client.post(
        "/shows/show-test/holds",
        json={"user_id": "retry-user", "seat_ids": ["R005-S001"]},
    )
    hold_id = hold_resp.json()["hold_id"]

    idem = f"idem-{uuid.uuid4().hex}"
    r1 = await client.post(
        f"/holds/{hold_id}/pay",
        headers={"Idempotency-Key": idem},
        json={"user_id": "retry-user"},
    )
    r2 = await client.post(
        f"/holds/{hold_id}/pay",
        headers={"Idempotency-Key": idem},
        json={"user_id": "retry-user"},
    )

    assert r1.status_code == 200
    assert r2.status_code == 200
    assert r1.json()["booking_id"] == r2.json()["booking_id"]
    assert gateway.charge_call_count - before_count == 1
    await assert_db_invariants(test_ctx["session_factory"], test_ctx["store"], "show-test")


@pytest.mark.asyncio
async def test_payment_failure_releases_seats_immediately(test_ctx):
    """If payment gateway fails, hold is released and seats become available again."""
    client = test_ctx["client"]
    hold_resp = await client.post(
        "/shows/show-test/holds",
        json={"user_id": "declined-user", "seat_ids": ["R006-S001"]},
    )
    hold_id = hold_resp.json()["hold_id"]

    fail_pay = await client.post(
        f"/holds/{hold_id}/pay",
        headers={"Idempotency-Key": "idem-fail-1"},
        json={"user_id": "declined-user", "simulate_gateway_failure": True},
    )
    assert fail_pay.status_code == 502

    # Another user can immediately hold the seat
    rehold = await client.post(
        "/shows/show-test/holds",
        json={"user_id": "next-buyer", "seat_ids": ["R006-S001"]},
    )
    assert rehold.status_code == 201


@pytest.mark.asyncio
async def test_crash_after_charge_reconciler_recovers_booking(test_ctx):
    """If DB crashes after gateway charge, outbox + reconciler completes booking cleanly."""
    app = test_ctx["app"]
    client = test_ctx["client"]
    session_factory = test_ctx["session_factory"]

    hold_resp = await client.post(
        "/shows/show-test/holds",
        json={"user_id": "crash-user", "seat_ids": ["R007-S001"]},
    )
    hold_id = hold_resp.json()["hold_id"]

    app.state.payment_service.simulate_db_crash_after_charge = True
    pay_resp = await client.post(
        f"/holds/{hold_id}/pay",
        headers={"Idempotency-Key": "idem-crash-1"},
        json={"user_id": "crash-user"},
    )
    assert pay_resp.status_code == 503

    # Run reconciler worker
    reconciler = PaymentReconcilerWorker(
        store=app.state.seat_store,
        gateway=app.state.payment_gateway,
        seat_map_cache=app.state.seat_map_cache,
    )
    async with session_factory() as db:
        processed = await reconciler.run_once(db)
        assert processed == 1

    await assert_db_invariants(session_factory, app.state.seat_store, "show-test")


@pytest.mark.asyncio
async def test_crash_recovery_rebuild_hot_store_from_postgres(test_ctx):
    """Simulate complete Redis wipe/restart and rebuild hot state from Postgres."""
    app = test_ctx["app"]
    client = test_ctx["client"]
    session_factory = test_ctx["session_factory"]

    # User 1 buys R008-S001
    h1 = await client.post(
        "/shows/show-test/holds",
        json={"user_id": "buyer-1", "seat_ids": ["R008-S001"]},
    )
    p1 = await client.post(
        f"/holds/{h1.json()['hold_id']}/pay",
        headers={"Idempotency-Key": "idem-rebuild-1"},
        json={"user_id": "buyer-1"},
    )
    assert p1.status_code == 200

    # User 2 holds R008-S002 (unpaid active hold)
    h2 = await client.post(
        "/shows/show-test/holds",
        json={"user_id": "holder-2", "seat_ids": ["R008-S002"]},
    )
    assert h2.status_code == 201

    # Wipe hot store completely (simulating Redis crash/restart)
    fresh_store = MemorySeatStore()
    app.state.seat_store = fresh_store
    app.state.hold_service.store = fresh_store
    app.state.payment_service.store = fresh_store
    app.state.seat_map_cache.store = fresh_store

    async with session_factory() as db:
        show = await db.get(Show, "show-test")
        await app.state.hold_service.rebuild_store_from_db(db, show, test_ctx["seats"])

    # Verify sold seat cannot be held and active hold is still protected
    c1 = await client.post(
        "/shows/show-test/holds",
        json={"user_id": "intruder", "seat_ids": ["R008-S001"]},
    )
    c2 = await client.post(
        "/shows/show-test/holds",
        json={"user_id": "intruder", "seat_ids": ["R008-S002"]},
    )
    assert c1.status_code == 409
    assert c2.status_code == 409
    await assert_db_invariants(session_factory, fresh_store, "show-test")


@pytest.mark.asyncio
async def test_seat_map_bitmap_and_etag_and_ml_modules(test_ctx):
    """Verify compact bitmap + ETag 304 caching, waiting room bot penalty, and seat ranker."""
    app = test_ctx["app"]
    client = test_ctx["client"]

    # Bitmap & ETag
    r1 = await client.get("/shows/show-test/seats")
    assert r1.status_code == 200
    body = r1.json()
    assert body["total_seats"] == 100
    etag = body["etag"]

    r2 = await client.get("/shows/show-test/seats", headers={"If-None-Match": etag})
    assert r2.status_code == 304

    # Seat Ranker recommendations
    rec = await client.get("/shows/show-test/seats/recommendations?count=3&top_k=2")
    assert rec.status_code == 200
    assert len(rec.json()["recommendations"]) == 2
    assert len(rec.json()["recommendations"][0]["seat_ids"]) == 3

    # Waiting room + Bot detector penalty
    app.state.waiting_room.enabled = True
    human_q = await client.post(
        "/shows/show-test/queue",
        json={
            "user_id": "human-fan",
            "requests_per_min": 3.0,
            "hold_release_ratio": 0.0,
            "session_age_seconds": 120.0,
            "seats_requested": 2,
        },
    )
    bot_q = await client.post(
        "/shows/show-test/queue",
        json={
            "user_id": "scalper-bot",
            "requests_per_min": 180.0,
            "hold_release_ratio": 0.95,
            "session_age_seconds": 0.2,
            "seats_requested": 8,
        },
    )
    assert human_q.json()["bot_score"] < bot_q.json()["bot_score"]
    assert bot_q.json()["position"] > human_q.json()["position"] + 1000
