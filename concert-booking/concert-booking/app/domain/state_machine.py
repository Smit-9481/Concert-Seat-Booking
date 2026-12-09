from app.domain.errors import InvalidStateTransitionError
from app.domain.models import SeatStatus

ALLOWED_TRANSITIONS: dict[SeatStatus, set[SeatStatus]] = {
    SeatStatus.AVAILABLE: {SeatStatus.HELD},
    SeatStatus.HELD: {SeatStatus.PAYING, SeatStatus.AVAILABLE},
    SeatStatus.PAYING: {SeatStatus.SOLD, SeatStatus.AVAILABLE},
    SeatStatus.SOLD: set(),
}


def assert_valid_transition(current: SeatStatus, target: SeatStatus) -> None:
    if target not in ALLOWED_TRANSITIONS.get(current, set()):
        raise InvalidStateTransitionError(
            f"Illegal seat state transition: {current.value} -> {target.value}"
        )


def seat_price_cents(seat_id: str, total_rows: int = 500) -> int:
    """Deterministic tier pricing based on row proximity to stage (R001..R500)."""
    row_num = parse_seat_coords(seat_id)[0]
    if row_num <= int(total_rows * 0.10):
        return 25000  # VIP Front: $250
    if row_num <= int(total_rows * 0.35):
        return 15000  # Lower Bowl: $150
    if row_num <= int(total_rows * 0.70):
        return 9500   # Mid Tier: $95
    return 5500       # Upper Deck: $55


def format_seat_id(row: int, col: int) -> str:
    return f"R{row:03d}-S{col:03d}"


def parse_seat_coords(seat_id: str) -> tuple[int, int]:
    # Format: R001-S001
    try:
        row_part, col_part = seat_id.split("-")
        return int(row_part[1:]), int(col_part[1:])
    except Exception:
        return (999, 999)


def generate_show_seat_ids(rows: int, cols: int) -> list[str]:
    return [format_seat_id(r, c) for r in range(1, rows + 1) for c in range(1, cols + 1)]
