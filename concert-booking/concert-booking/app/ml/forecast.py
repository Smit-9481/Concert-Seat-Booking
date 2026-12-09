from typing import List
import numpy as np


class DemandForecaster:
    """
    Lightweight offline/background demand predictor estimating upcoming
    requests-per-second for queue admission tuning and pod autoscaling.
    """

    def __init__(self, enabled: bool = False) -> None:
        self.enabled = enabled

    def forecast_next_minute_rps(self, recent_rps_samples: List[float]) -> float:
        if not recent_rps_samples:
            return 830.0  # 500,000 users / 600 seconds baseline
        arr = np.asarray(recent_rps_samples, dtype=float)
        if not self.enabled or len(arr) < 3:
            return round(float(arr[-1]), 2)
        # Exponentially weighted moving trend
        weights = np.linspace(0.5, 1.5, num=len(arr))
        weighted_avg = float(np.average(arr, weights=weights))
        slope = float(arr[-1] - arr[-2])
        return round(max(1.0, weighted_avg + 0.5 * slope), 2)
