import json
import logging
import uuid
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Booking, Hold, PaymentOutbox, Show, Ticket
from app.domain.models import HoldStatus
from app.domain.state_machine import seat_price_cents
from app.services.payment_gateway import MockPaymentGateway
from app.services.seat_map_cache import SeatMapCache
from app.store.base import SeatStore

logger = logging.getLogger(__name__)


class PaymentReconcilerWorker:
    """
    Processes PaymentOutbox rows in state='CHARGED' (where payment gateway succeeded
    but initial DB commit failed). Either completes the booking commit idempotently
    or issues an automatic refund if seats were already claimed.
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

    async def run_once(self, db: AsyncSession) -> int:
        res = await db.execute(
            select(PaymentOutbox).where(PaymentOutbox.state == "CHARGED").limit(100)
        )
        pending = res.scalars().all()
        processed = 0

        for entry in pending:
            processed += 1
            entry.attempts += 1
            seat_ids = json.loads(entry.seat_ids_json)
            show = await db.get(Show, entry.show_id)
            total_rows = show.rows if show else 500
            booking_id = f"bk_{uuid.uuid4().hex[:16]}"

            try:
                booking = Booking(
                    booking_id=booking_id,
                    hold_id=entry.hold_id,
                    show_id=entry.show_id,
                    user_id=entry.user_id,
                    idempotency_key=entry.idempotency_key,
                    payment_reference=entry.payment_reference,
                    amount_cents=entry.amount_cents,
                    status="CONFIRMED",
                )
                db.add(booking)
                await db.flush()

                for sid in seat_ids:
                    db.add(
                        Ticket(
                            booking_id=booking_id,
                            show_id=entry.show_id,
                            seat_id=sid,
                            user_id=entry.user_id,
                            price_cents=seat_price_cents(sid, total_rows),
                        )
                    )

                db_hold = await db.get(Hold, entry.hold_id)
                if db_hold is not None:
                    db_hold.status = HoldStatus.COMPLETED.value

                entry.state = "COMMITTED"
                entry.last_error = None
                await db.commit()

                try:
                    await self.store.mark_sold(hold_id=entry.hold_id, booking_id=booking_id)
                except Exception:
                    pass
                self.seat_map_cache.invalidate(entry.show_id)
                logger.info("Reconciled outbox id=%s into booking=%s", entry.id, booking_id)

            except IntegrityError as exc:
                await db.rollback()
                await self.gateway.refund(entry.payment_reference)
                await self.store.release_hold(hold_id=entry.hold_id, force=True)
                entry.state = "REFUNDED"
                entry.last_error = f"Seat conflict during reconciliation; auto-refunded: {exc}"
                db.add(entry)
                await db.commit()
                self.seat_map_cache.invalidate(entry.show_id)
                logger.warning("Auto-refunded outbox id=%s due to seat conflict", entry.id)

        return processed
