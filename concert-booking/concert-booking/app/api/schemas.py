from typing import List, Optional
from pydantic import BaseModel, Field


class CreateShowRequest(BaseModel):
    show_id: str = Field(..., min_length=1, max_length=64)
    name: str = Field(..., min_length=1, max_length=255)
    venue: str = Field(..., min_length=1, max_length=255)
    rows: int = Field(default=500, ge=1, le=2000)
    cols: int = Field(default=100, ge=1, le=500)


class QueueJoinRequest(BaseModel):
    user_id: str = Field(..., min_length=1, max_length=128)
    requests_per_min: float = Field(default=4.0, ge=0.0)
    hold_release_ratio: float = Field(default=0.0, ge=0.0, le=1.0)
    session_age_seconds: float = Field(default=60.0, ge=0.0)
    seats_requested: int = Field(default=2, ge=1, le=20)


class QueueJoinResponse(BaseModel):
    queue_token: str
    show_id: str
    user_id: str
    position: int
    admitted: bool
    bot_score: float


class CreateHoldRequest(BaseModel):
    user_id: str = Field(..., min_length=1, max_length=128)
    seat_ids: List[str] = Field(..., min_length=1, max_length=20)
    ttl_seconds: Optional[int] = Field(default=None, ge=5, le=900)
    on_checkout_page: bool = False


class HoldResponse(BaseModel):
    hold_id: str
    show_id: str
    user_id: str
    seat_ids: List[str]
    status: str
    expires_at_ms: int


class PayHoldRequest(BaseModel):
    user_id: str = Field(..., min_length=1, max_length=128)
    simulate_gateway_failure: bool = False
    simulate_gateway_delay: float = Field(default=0.0, ge=0.0, le=10.0)


class SeatMapResponse(BaseModel):
    show_id: str
    total_seats: int
    available_count: int
    held_count: int
    paying_count: int
    sold_count: int
    bitmap_b64: str
    etag: str
