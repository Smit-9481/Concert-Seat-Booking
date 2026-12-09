from dataclasses import dataclass


@dataclass(slots=True)
class HoldContextFeatures:
    seats_count: int
    bot_score: float
    on_checkout_page: bool


class AdaptiveTTLAdvisor:
    """
    Optional background/hold-sizing module:
      - Shortens hold TTL for high-abandonment / bot-like sessions
      - Extends hold TTL slightly for users actively on the checkout page
    """

    def __init__(self, enabled: bool = False, base_ttl_seconds: int = 180) -> None:
        self.enabled = enabled
        self.base_ttl_seconds = base_ttl_seconds

    def recommend_ttl_seconds(self, ctx: HoldContextFeatures) -> int:
        if not self.enabled:
            return self.base_ttl_seconds
        if ctx.bot_score >= 0.7:
            return max(45, int(self.base_ttl_seconds * 0.35))
        if ctx.on_checkout_page:
            return int(self.base_ttl_seconds * 1.25)
        return self.base_ttl_seconds
