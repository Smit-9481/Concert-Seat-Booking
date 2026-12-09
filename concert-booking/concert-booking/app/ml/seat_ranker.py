from typing import Dict, List
from app.domain.models import SeatStatus
from app.domain.state_machine import format_seat_id, parse_seat_coords, seat_price_cents


class SeatRanker:
    """
    Finds 'best available N contiguous seats together' using stage proximity,
    center-aisle bias, and price tier scoring. Runs only on read/conflict paths.
    """

    def __init__(self, enabled: bool = True) -> None:
        self.enabled = enabled

    def score_seat(self, row: int, col: int, total_rows: int, total_cols: int) -> float:
        row_score = 1.0 - ((row - 1) / max(1, total_rows))
        center_col = (total_cols + 1) / 2.0
        center_score = 1.0 - (abs(col - center_col) / max(1.0, center_col))
        return round(0.65 * row_score + 0.35 * center_score, 4)

    def recommend_contiguous(
        self,
        seat_states: Dict[str, SeatStatus],
        count: int = 2,
        total_rows: int = 500,
        total_cols: int = 100,
        top_k: int = 5,
    ) -> List[dict]:
        if count <= 0:
            return []

        candidates: List[dict] = []
        # Scan rows from front (row 1) outward for fast early-exit
        for r in range(1, total_rows + 1):
            streak: List[str] = []
            for c in range(1, total_cols + 1):
                sid = format_seat_id(r, c)
                if seat_states.get(sid) == SeatStatus.AVAILABLE:
                    streak.append(sid)
                    if len(streak) == count:
                        block = list(streak)
                        avg_score = sum(
                            self.score_seat(*parse_seat_coords(s), total_rows, total_cols)
                            for s in block
                        ) / count
                        total_price = sum(seat_price_cents(s, total_rows) for s in block)
                        candidates.append(
                            {
                                "seat_ids": block,
                                "score": round(avg_score, 4),
                                "total_price_cents": total_price,
                            }
                        )
                        streak.pop(0)
                else:
                    streak.clear()

            if len(candidates) >= top_k * 4 and r >= 25:
                break

        if self.enabled:
            candidates.sort(key=lambda x: x["score"], reverse=True)
        return candidates[:top_k]
