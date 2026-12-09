import asyncio
import json
from typing import Optional
from fastapi import APIRouter, Depends, Header, Query, Request, Response
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.schemas import (
    CreateHoldRequest,
    CreateShowRequest,
    HoldResponse,
    PayHoldRequest,
    QueueJoinRequest,
    QueueJoinResponse,
    SeatMapResponse,
)
from app.core.config import settings
from app.db.models import Show
from app.db.session import get_db_session
from app.domain.errors import HoldNotFoundError, ValidationDomainError, WaitingRoomAdmissionRequiredError
from app.domain.state_machine import generate_show_seat_ids
from app.ml.adaptive_ttl import HoldContextFeatures
from app.ml.bot_detector import UserBehaviorFeatures

router = APIRouter()


@router.get("/health")
async def healthcheck() -> dict:
    return {"status": "ok", "store_backend": settings.store_backend}


@router.post("/shows", status_code=201)
async def create_show(
    payload: CreateShowRequest,
    request: Request,
    db: AsyncSession = Depends(get_db_session),
) -> dict:
    existing = await db.get(Show, payload.show_id)
    if existing is not None:
        return {
            "show_id": existing.id,
            "name": existing.name,
            "venue": existing.venue,
            "total_seats": existing.total_seats,
            "rows": existing.rows,
            "cols": existing.cols,
        }

    total_seats = payload.rows * payload.cols
    show = Show(
        id=payload.show_id,
        name=payload.name,
        venue=payload.venue,
        total_seats=total_seats,
        rows=payload.rows,
        cols=payload.cols,
    )
    db.add(show)
    await db.commit()

    seat_ids = generate_show_seat_ids(payload.rows, payload.cols)
    await request.app.state.seat_store.init_show(payload.show_id, seat_ids)
    request.app.state.show_seat_ids[payload.show_id] = seat_ids
    return {
        "show_id": show.id,
        "name": show.name,
        "venue": show.venue,
        "total_seats": show.total_seats,
        "rows": show.rows,
        "cols": show.cols,
    }


@router.post("/shows/{show_id}/queue", response_model=QueueJoinResponse)
async def join_waiting_room(
    show_id: str,
    payload: QueueJoinRequest,
    request: Request,
) -> QueueJoinResponse:
    bot_detector = request.app.state.bot_detector
    waiting_room = request.app.state.waiting_room
    score = bot_detector.score_user(
        UserBehaviorFeatures(
            requests_per_min=payload.requests_per_min,
            hold_release_ratio=payload.hold_release_ratio,
            session_age_seconds=payload.session_age_seconds,
            seats_requested=payload.seats_requested,
        )
    )
    entry = waiting_room.enqueue(show_id=show_id, user_id=payload.user_id, bot_score=score)
    return QueueJoinResponse(
        queue_token=entry.token,
        show_id=entry.show_id,
        user_id=entry.user_id,
        position=entry.position,
        admitted=entry.admitted,
        bot_score=entry.bot_score,
    )


@router.get("/shows/{show_id}/seats", response_model=SeatMapResponse)
async def get_seat_map(
    show_id: str,
    request: Request,
    response: Response,
    if_none_match: Optional[str] = Header(default=None),
    db: AsyncSession = Depends(get_db_session),
):
    show = await db.get(Show, show_id)
    if show is None:
        raise ValidationDomainError(f"Show '{show_id}' not found")

    ordered_ids = request.app.state.show_seat_ids.get(show_id)
    if ordered_ids is None:
        ordered_ids = generate_show_seat_ids(show.rows, show.cols)
        request.app.state.show_seat_ids[show_id] = ordered_ids

    snap = await request.app.state.seat_map_cache.get_snapshot(show_id, ordered_ids)
    response.headers["ETag"] = snap.etag
    response.headers["Cache-Control"] = "public, max-age=1"
    if if_none_match and if_none_match == snap.etag:
        return Response(status_code=304, headers={"ETag": snap.etag, "Cache-Control": "public, max-age=1"})

    return SeatMapResponse(
        show_id=snap.show_id,
        total_seats=snap.total_seats,
        available_count=snap.available_count,
        held_count=snap.held_count,
        paying_count=snap.paying_count,
        sold_count=snap.sold_count,
        bitmap_b64=snap.bitmap_b64,
        etag=snap.etag,
    )


@router.get("/shows/{show_id}/seats/recommendations")
async def get_best_available_seats(
    show_id: str,
    request: Request,
    count: int = Query(default=2, ge=1, le=8),
    top_k: int = Query(default=5, ge=1, le=20),
    db: AsyncSession = Depends(get_db_session),
) -> dict:
    show = await db.get(Show, show_id)
    if show is None:
        raise ValidationDomainError(f"Show '{show_id}' not found")
    states = await request.app.state.seat_store.get_seat_states(show_id)
    recs = request.app.state.seat_ranker.recommend_contiguous(
        seat_states=states,
        count=count,
        total_rows=show.rows,
        total_cols=show.cols,
        top_k=top_k,
    )
    return {"show_id": show_id, "requested_count": count, "recommendations": recs}


@router.get("/shows/{show_id}/seats/stream")
async def stream_seat_deltas(show_id: str, request: Request):
    store = request.app.state.seat_store

    async def event_generator():
        yield f"event: connected\ndata: {json.dumps({'show_id': show_id})}\n\n"
        async for ev in store.subscribe(show_id):
            if await request.is_disconnected():
                break
            data = json.dumps(
                {
                    "show_id": ev.show_id,
                    "seat_ids": ev.seat_ids,
                    "status": ev.status.value,
                    "hold_id": ev.hold_id,
                    "booking_id": ev.booking_id,
                    "timestamp_ms": ev.timestamp_ms,
                }
            )
            yield f"event: seat_delta\ndata: {data}\n\n"
            await asyncio.sleep(0)

    return StreamingResponse(event_generator(), media_type="text/event-stream")


@router.post("/shows/{show_id}/holds", response_model=HoldResponse, status_code=201)
async def create_hold(
    show_id: str,
    payload: CreateHoldRequest,
    request: Request,
    x_queue_token: Optional[str] = Header(default=None),
    db: AsyncSession = Depends(get_db_session),
) -> HoldResponse:
    waiting_room = request.app.state.waiting_room
    if not waiting_room.is_user_admitted(show_id, payload.user_id, x_queue_token):
        # Auto-enqueue and admit if rate budget allows; otherwise reject with 429
        entry = waiting_room.enqueue(show_id=show_id, user_id=payload.user_id)
        if not entry.admitted:
            raise WaitingRoomAdmissionRequiredError(
                "Show is under high demand; please wait in queue",
                details={"queue_token": entry.token, "position": entry.position},
            )

    ttl = payload.ttl_seconds
    if ttl is None:
        ttl = request.app.state.adaptive_ttl.recommend_ttl_seconds(
            HoldContextFeatures(
                seats_count=len(payload.seat_ids),
                bot_score=0.0,
                on_checkout_page=payload.on_checkout_page,
            )
        )

    hold = await request.app.state.hold_service.create_hold(
        db=db,
        show_id=show_id,
        user_id=payload.user_id,
        seat_ids=payload.seat_ids,
        ttl_seconds=ttl,
    )
    return HoldResponse(
        hold_id=hold.hold_id,
        show_id=hold.show_id,
        user_id=hold.user_id,
        seat_ids=hold.seat_ids,
        status=hold.status.value,
        expires_at_ms=hold.expires_at_ms,
    )


@router.post("/holds/{hold_id}/pay")
async def pay_hold(
    hold_id: str,
    payload: PayHoldRequest,
    request: Request,
    idempotency_key: Optional[str] = Header(default=None, alias="Idempotency-Key"),
    db: AsyncSession = Depends(get_db_session),
) -> dict:
    if not idempotency_key:
        raise ValidationDomainError("Idempotency-Key header is required")

    return await request.app.state.payment_service.pay_for_hold(
        db=db,
        hold_id=hold_id,
        user_id=payload.user_id,
        idempotency_key=idempotency_key,
        simulate_gateway_failure=payload.simulate_gateway_failure,
        simulate_gateway_delay=payload.simulate_gateway_delay,
    )


@router.delete("/holds/{hold_id}")
async def release_hold(
    hold_id: str,
    request: Request,
    user_id: str = Query(..., min_length=1),
    db: AsyncSession = Depends(get_db_session),
) -> dict:
    hold = await request.app.state.hold_service.release_hold(
        db=db,
        hold_id=hold_id,
        user_id=user_id,
    )
    return {
        "hold_id": hold.hold_id,
        "status": hold.status.value,
        "released_seats": hold.seat_ids,
    }


@router.get("/bookings/{booking_id}")
async def get_booking(
    booking_id: str,
    request: Request,
    db: AsyncSession = Depends(get_db_session),
) -> dict:
    return await request.app.state.payment_service.get_booking(db=db, booking_id=booking_id)
