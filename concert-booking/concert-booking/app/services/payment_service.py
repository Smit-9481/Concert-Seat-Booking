import json
import uuid
from datetime import datetime, timezone
from typing import Dict, List
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.db.models import Booking, Hold, PaymentOutbox, Show, Ticket
from app.domain.errors import (
    BookingDomainError,
    HoldNotFoundError,
    PaymentGatewayError,
    PersistenceAfterChargeError,
    SeatUnavailableError,
)
from app.domain.models import HoldStatus
from app.domain.state_machine import seat_price_cents
from app.services.payment_gateway import MockPaymentGateway
from app.services.seat_map_cache import SeatMapCache
from app.store.base import SeatStore


class PaymentService:
    """
    Implements 'nobody pays for a seat they don't get':
      1. Return existing booking immediately if idempotency_key already succeeded.
      2. Lock hold first in hot store (HELD -> PAYING + extend TTL by grace window).
      3. Charge payment gateway with idempotency key.
      4. Persist Booking + Tickets (UNIQUE(show_id, seat_id)) + Outbox atomically in Postgres.
      5. Mark seats SOLD in hot store.
      6. On gateway failure -> release hold immediately.
      7. On DB failure after charge -> record CHARGED in outbox for reconciler retry/auto-refund.
    """

    def __init__(
        self,
        store: SeatStore,
        gateway: MockPaymentGateway,
        seat_map_cache: SeatMapCache,
    ) -> None:
        self.store = store
        self.gateway = gateway
        self.seat_map_cache = seat_map_cache
        self.simulate_db_crash_after_charge: bool = False

    async def pay_for_hold(
        self,
        db: AsyncSession,
        hold_id: str,
        user_id: str,
        idempotency_key: str,
        simulate_gateway_failure: bool = False,
        simulate_gateway_delay: float = 0.0,
    ) -> dict:
        # 1. Idempotent replay check before touching hold or gateway
        existing_booking_res = await db.execute(
            select(Booking).where(Booking.idempotency_key == idempotency_key)
        )
        existing_booking = existing_booking_res.scalar_one_or_none()
        if existing_booking is not None:
            tickets_res = await db.execute(
                select(Ticket).where(Ticket.booking_id == existing_booking.booking_id)
            )
            tickets = tickets_res.scalars().all()
            return self._serialize_booking(existing_booking, tickets)

        # 2. Lock first: verify hold ownership & validity, move HELD -> PAYING, extend TTL
        hold = await self.store.begin_payment(
            hold_id=hold_id,
            user_id=user_id,
            grace_ttl_ms=settings.payment_grace_ttl_seconds * 1000,
        )

        db_hold = await db.get(Hold, hold_id)
        if db_hold is not None:
            db_hold.status = HoldStatus.PAYING.value
            db_hold.expires_at = datetime.fromtimestamp(hold.expires_at_ms / 1000.0, tz=timezone.utc)
            await db.commit()

        show = await db.get(Show, hold.show_id)
        total_rows = show.rows if show else settings.default_show_rows
        seat_prices = {sid: seat_price_cents(sid, total_rows) for sid in hold.seat_ids}
        total_amount_cents = sum(seat_prices.values())

        # 3. Charge gateway second with idempotency key
        try:
            charge_res = await self.gateway.charge(
                idempotency_key=idempotency_key,
                user_id=user_id,
                amount_cents=total_amount_cents,
                simulate_failure=simulate_gateway_failure,
                simulate_delay_seconds=simulate_gateway_delay,
            )
        except PaymentGatewayError:
            # Release seats immediately on payment failure so others can buy
            await self.store.release_hold(hold_id=hold_id, user_id=user_id, force=True)
            if db_hold is not None:
                db_hold.status = HoldStatus.FAILED.value
                await db.commit()
            self.seat_map_cache.invalidate(hold.show_id)
            raise

        # 4. Persist durable booking & tickets in a single Postgres transaction
        booking_id = f"bk_{uuid.uuid4().hex[:16]}"
        try:
            if self.simulate_db_crash_after_charge:
                self.simulate_db_crash_after_charge = False
                raise RuntimeError("Simulated database crash immediately after payment charge")

            booking = Booking(
                booking_id=booking_id,
                hold_id=hold.hold_id,
                show_id=hold.show_id,
                user_id=hold.user_id,
                idempotency_key=idempotency_key,
                payment_reference=charge_res.payment_reference,
                amount_cents=total_amount_cents,
                status="CONFIRMED",
            )
            db.add(booking)
            await db.flush()

            tickets: List[Ticket] = []
            for sid in hold.seat_ids:
                t = Ticket(
                    booking_id=booking_id,
                    show_id=hold.show_id,
                    seat_id=sid,
                    user_id=hold.user_id,
                    price_cents=seat_prices[sid],
                )
                db.add(t)
                tickets.append(t)

            if db_hold is not None:
                db_hold.status = HoldStatus.COMPLETED.value

            outbox = PaymentOutbox(
                hold_id=hold.hold_id,
                show_id=hold.show_id,
                user_id=hold.user_id,
                idempotency_key=idempotency_key,
                payment_reference=charge_res.payment_reference,
                amount_cents=total_amount_cents,
                seat_ids_json=json.dumps(hold.seat_ids),
                state="COMMITTED",
                attempts=1,
            )
            db.add(outbox)
            await db.commit()

        except IntegrityError as exc:
            await db.rollback()
            # DB UNIQUE(show_id, seat_id) caught a double-sale; refund customer and release hold
            await self.gateway.refund(charge_res.payment_reference)
            await self.store.release_hold(hold_id=hold_id, force=True)
            self.seat_map_cache.invalidate(hold.show_id)
            raise SeatUnavailableError("Seat already sold in database; payment refunded") from exc

        except Exception as exc:
            await db.rollback()
            # Charge succeeded, DB commit failed -> write CHARGED outbox record for reconciler
            outbox_recovery = PaymentOutbox(
                hold_id=hold.hold_id,
                show_id=hold.show_id,
                user_id=hold.user_id,
                idempotency_key=idempotency_key,
                payment_reference=charge_res.payment_reference,
                amount_cents=total_amount_cents,
                seat_ids_json=json.dumps(hold.seat_ids),
                state="CHARGED",
                attempts=1,
                last_error=str(exc),
            )
            db.add(outbox_recovery)
            await db.commit()
            raise PersistenceAfterChargeError(
                "Payment captured; booking confirmation queued for automatic reconciliation"
            ) from exc

        # 5. Mark seats permanently SOLD in Redis/Memory hot store
        await self.store.mark_sold(hold_id=hold_id, booking_id=booking_id)
        self.seat_map_cache.invalidate(hold.show_id)
        return self._serialize_booking(booking, tickets)

    async def get_booking(self, db: AsyncSession, booking_id: str) -> dict:
        booking = await db.get(Booking, booking_id)
        if booking is None:
            raise HoldNotFoundError(f"Booking '{booking_id}' not found")
        tickets_res = await db.execute(select(Ticket).where(Ticket.booking_id == booking_id))
        return self._serialize_booking(booking, tickets_res.scalars().all())

    @staticmethod
    def _serialize_booking(booking: Booking, tickets: List[Ticket]) -> dict:
        return {
            "booking_id": booking.booking_id,
            "hold_id": booking.hold_id,
            "show_id": booking.show_id,
            "user_id": booking.user_id,
            "payment_reference": booking.payment_reference,
            "amount_cents": booking.amount_cents,
            "status": booking.status,
            "seats": [
                {"seat_id": t.seat_id, "price_cents": t.price_cents}
                for t in sorted(tickets, key=lambda x: x.seat_id)
            ],
            "created_at": booking.created_at.isoformat(),
        }
