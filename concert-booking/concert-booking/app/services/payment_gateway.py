import asyncio
import uuid
from dataclasses import dataclass
from typing import Dict, Optional
from app.domain.errors import PaymentGatewayError


@dataclass(slots=True)
class GatewayChargeResult:
    payment_reference: str
    idempotency_key: str
    amount_cents: int
    status: str = "SUCCEEDED"


class MockPaymentGateway:
    """
    Mock payment processor supporting:
      - Idempotency-key deduplication (retries never double-charge)
      - Controlled latency & failure injection for resilience tests
    """

    def __init__(self) -> None:
        self._charges_by_idem_key: Dict[str, GatewayChargeResult] = {}
        self._lock = asyncio.Lock()
        self.force_fail_next: bool = False
        self.simulated_delay_seconds: float = 0.0
        self.charge_call_count: int = 0

    async def charge(
        self,
        idempotency_key: str,
        user_id: str,
        amount_cents: int,
        simulate_failure: bool = False,
        simulate_delay_seconds: float = 0.0,
    ) -> GatewayChargeResult:
        delay = max(self.simulated_delay_seconds, simulate_delay_seconds)
        if delay > 0:
            await asyncio.sleep(delay)

        async with self._lock:
            if idempotency_key in self._charges_by_idem_key:
                return self._charges_by_idem_key[idempotency_key]

            self.charge_call_count += 1
            if simulate_failure or self.force_fail_next:
                self.force_fail_next = False
                raise PaymentGatewayError("Payment gateway declined or timed out")

            result = GatewayChargeResult(
                payment_reference=f"pay_{uuid.uuid4().hex[:16]}",
                idempotency_key=idempotency_key,
                amount_cents=amount_cents,
            )
            self._charges_by_idem_key[idempotency_key] = result
            return result

    async def refund(self, payment_reference: str) -> str:
        return f"ref_{uuid.uuid4().hex[:16]}"
