from dataclasses import dataclass
import numpy as np
from sklearn.ensemble import IsolationForest


@dataclass(slots=True)
class UserBehaviorFeatures:
    requests_per_min: float
    hold_release_ratio: float
    session_age_seconds: float
    seats_requested: int


class BotDetector:
    """
    Isolated ML module (IsolationForest + deterministic heuristic fallback)
    scoring users at waiting-room entry to lower priority for scalper bots
    without putting ML in the transactional booking critical path.
    """

    def __init__(self, enabled: bool = True) -> None:
        self.enabled = enabled
        self._model = IsolationForest(n_estimators=50, contamination=0.1, random_state=42)
        self._fit_synthetic_baseline()

    def _fit_synthetic_baseline(self) -> None:
        rng = np.random.default_rng(42)
        # Normal human fans: low req/min, low hold-release churn, realistic session age, 1-4 seats
        humans = np.column_stack(
            [
                rng.uniform(1.0, 12.0, size=300),
                rng.uniform(0.0, 0.25, size=300),
                rng.uniform(15.0, 600.0, size=300),
                rng.integers(1, 5, size=300),
            ]
        )
        # Scalper bots: bursty req/min, frequent hold-then-release probing, brand new sessions, max seats
        bots = np.column_stack(
            [
                rng.uniform(45.0, 200.0, size=40),
                rng.uniform(0.6, 1.0, size=40),
                rng.uniform(0.1, 3.0, size=40),
                rng.integers(6, 9, size=40),
            ]
        )
        self._model.fit(np.vstack([humans, bots]))

    def score_user(self, features: UserBehaviorFeatures) -> float:
        """Returns risk score in [0.0, 1.0], where >= 0.7 indicates likely bot/scalper."""
        if not self.enabled:
            return self._heuristic_score(features)

        x = np.array(
            [[
                features.requests_per_min,
                features.hold_release_ratio,
                features.session_age_seconds,
                float(features.seats_requested),
            ]]
        )
        # decision_function > 0 for inliers, < 0 for outliers
        raw = float(self._model.decision_function(x)[0])
        ml_risk = float(np.clip(0.5 - raw * 1.5, 0.0, 1.0))
        heuristic = self._heuristic_score(features)
        return round(0.6 * ml_risk + 0.4 * heuristic, 4)

    @staticmethod
    def _heuristic_score(f: UserBehaviorFeatures) -> float:
        score = 0.0
        if f.requests_per_min > 30:
            score += 0.4
        if f.hold_release_ratio > 0.5:
            score += 0.3
        if f.session_age_seconds < 2.0:
            score += 0.2
        if f.seats_requested >= 6:
            score += 0.1
        return min(1.0, score)
