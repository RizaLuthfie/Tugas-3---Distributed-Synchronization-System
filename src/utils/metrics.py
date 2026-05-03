# src/utils/metrics.py
import time
import asyncio
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Dict, List, Optional
import structlog

logger = structlog.get_logger()


@dataclass
class MetricSnapshot:
    timestamp: float
    value: float
    labels: Dict[str, str] = field(default_factory=dict)


class MetricsCollector:
    """Collects and stores performance metrics for the distributed system."""

    def __init__(self, window_seconds: int = 60):
        self.window_seconds = window_seconds
        self._counters: Dict[str, float] = defaultdict(float)
        self._histograms: Dict[str, deque] = defaultdict(lambda: deque(maxlen=1000))
        self._gauges: Dict[str, float] = defaultdict(float)
        self._start_time = time.time()

    def increment(self, metric: str, value: float = 1.0, labels: Dict = None):
        """Increment a counter metric."""
        key = self._make_key(metric, labels)
        self._counters[key] += value

    def gauge(self, metric: str, value: float, labels: Dict = None):
        """Set a gauge metric."""
        key = self._make_key(metric, labels)
        self._gauges[key] = value

    def observe(self, metric: str, value: float, labels: Dict = None):
        """Record a histogram observation (e.g., latency)."""
        key = self._make_key(metric, labels)
        self._histograms[key].append(MetricSnapshot(
            timestamp=time.time(),
            value=value,
            labels=labels or {}
        ))

    def timer(self, metric: str, labels: Dict = None):
        """Context manager for timing operations."""
        return _TimerContext(self, metric, labels)

    def get_summary(self) -> Dict:
        """Get a summary of all collected metrics."""
        summary = {
            "uptime_seconds": time.time() - self._start_time,
            "counters": dict(self._counters),
            "gauges": dict(self._gauges),
            "histograms": {}
        }
        for key, snapshots in self._histograms.items():
            if snapshots:
                values = [s.value for s in snapshots]
                summary["histograms"][key] = {
                    "count": len(values),
                    "min": min(values),
                    "max": max(values),
                    "avg": sum(values) / len(values),
                    "p50": self._percentile(values, 50),
                    "p95": self._percentile(values, 95),
                    "p99": self._percentile(values, 99),
                }
        return summary

    def _make_key(self, metric: str, labels: Optional[Dict]) -> str:
        if not labels:
            return metric
        label_str = ",".join(f"{k}={v}" for k, v in sorted(labels.items()))
        return f"{metric}{{{label_str}}}"

    def _percentile(self, values: List[float], p: int) -> float:
        sorted_vals = sorted(values)
        idx = int(len(sorted_vals) * p / 100)
        return sorted_vals[min(idx, len(sorted_vals) - 1)]


class _TimerContext:
    def __init__(self, collector: MetricsCollector, metric: str, labels: Dict):
        self.collector = collector
        self.metric = metric
        self.labels = labels
        self.start = None

    def __enter__(self):
        self.start = time.perf_counter()
        return self

    def __exit__(self, *args):
        elapsed = (time.perf_counter() - self.start) * 1000  # ms
        self.collector.observe(self.metric, elapsed, self.labels)


# Global metrics instance
metrics = MetricsCollector()