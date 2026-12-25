"""Sliding-window z-score detector for query latency."""

import math
import time
from collections import deque


class LatencyAnomalyDetector:
    def __init__(
        self,
        window: int = 200,
        threshold: float = 2.0,
        min_samples: int = 30,
        min_std_ms: float = 0.5,
    ) -> None:
        self._window: deque[float] = deque(maxlen=window)
        self._threshold = threshold
        self._min_samples = min_samples
        # On a very steady system sigma approaches 0 and harmless jitter would be
        # flagged, so sigma is never taken to be smaller than this.
        self._min_std = min_std_ms
        self.total = 0
        self.anomaly_count = 0
        self.recent: deque[dict] = deque(maxlen=50)

    def observe(self, latency_ms: float) -> bool:
        """Record a latency; return True if |x - mean| > threshold * sigma."""
        self.total += 1
        anomalous = False
        if len(self._window) >= self._min_samples:
            # Compare with the samples before this one, so that a spike does not
            # inflate the baseline it is judged against.
            mean, std = self._mean_std()
            z = (latency_ms - mean) / max(std, self._min_std)
            if abs(z) > self._threshold:
                anomalous = True
                self.anomaly_count += 1
                self.recent.append(
                    {
                        "at": time.time(),
                        "latency_ms": round(latency_ms, 2),
                        "mean_ms": round(mean, 2),
                        "z_score": round(z, 2),
                    }
                )
        self._window.append(latency_ms)
        return anomalous

    def _mean_std(self) -> tuple[float, float]:
        n = len(self._window)
        mean = sum(self._window) / n
        return mean, math.sqrt(sum((x - mean) ** 2 for x in self._window) / n)

    def summary(self) -> dict:
        result = {
            "queries": self.total,
            "anomaly_count": self.anomaly_count,
            "recent_anomalies": list(self.recent),
            "window": [round(x, 2) for x in self._window],
        }
        if self._window:
            mean, std = self._mean_std()
            ordered = sorted(self._window)
            result |= {"mean_ms": round(mean, 2), "std_ms": round(std, 2)}
            for p in (50, 95, 99):
                result[f"p{p}_ms"] = round(percentile(ordered, p), 2)
        return result


def percentile(ordered: list[float], p: float) -> float:
    """Nearest-rank percentile of an already sorted, non-empty list."""
    return ordered[max(0, math.ceil(len(ordered) * p / 100) - 1)]
