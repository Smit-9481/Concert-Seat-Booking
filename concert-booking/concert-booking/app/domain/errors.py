class BookingDomainError(Exception):
    """Base error for concert booking domain."""

    status_code: int = 400
    error_code: str = "booking_error"

    def __init__(self, message: str, details: dict | None = None):
        super().__init__(message)
        self.message = message
        self.details = details or {}


class SeatUnavailableError(BookingDomainError):
    status_code = 409
    error_code = "seat_unavailable"


class HoldNotFoundError(BookingDomainError):
    status_code = 404
    error_code = "hold_not_found"


class HoldExpiredError(BookingDomainError):
    status_code = 410
    error_code = "hold_expired"


class HoldOwnershipError(BookingDomainError):
    status_code = 403
    error_code = "hold_forbidden"


class InvalidStateTransitionError(BookingDomainError):
    status_code = 409
    error_code = "invalid_state_transition"


class PaymentGatewayError(BookingDomainError):
    status_code = 502
    error_code = "payment_gateway_error"


class PersistenceAfterChargeError(BookingDomainError):
    status_code = 503
    error_code = "persistence_pending_reconciliation"


class WaitingRoomAdmissionRequiredError(BookingDomainError):
    status_code = 429
    error_code = "waiting_room_not_admitted"


class ValidationDomainError(BookingDomainError):
    status_code = 422
    error_code = "validation_error"
