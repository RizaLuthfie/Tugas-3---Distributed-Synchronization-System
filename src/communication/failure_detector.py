# src/communication/failure_detector.py
"""
Failure Detector for distributed nodes.
Uses heartbeat-based phi accrual detection.
"""
import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, Set
import aiohttp

logger = logging.getLogger(__name__)


@dataclass
class NodeHeartbeat:
    node_id: str
    last_seen: float = field(default_factory=time.time)
    missed_count: int = 0
    latencies: List[float] = field(default_factory=list)

    def record_success(self, latency: float):
        self.last_seen = time.time()
        self.missed_count = 0
        self.latencies.append(latency)
        if len(self.latencies) > 100:
            self.latencies.pop(0)

    def record_failure(self):
        self.missed_count += 1

    @property
    def avg_latency(self) -> float:
        if not self.latencies:
            return 0.0
        return sum(self.latencies) / len(self.latencies)

    @property
    def is_suspected(self) -> bool:
        return self.missed_count >= 3

    @property
    def is_failed(self) -> bool:
        return self.missed_count >= 5


class FailureDetector:
    """
    Heartbeat-based failure detector.
    Classifies nodes as: ALIVE, SUSPECTED, FAILED.
    """

    def __init__(self, node_id: str, check_interval: float = 1.0):
        self.node_id = node_id
        self.check_interval = check_interval
        self._nodes: Dict[str, NodeHeartbeat] = {}
        self._on_failure_callbacks: List[Callable] = []
        self._on_recovery_callbacks: List[Callable] = []
        self._failed_nodes: Set[str] = set()
        self._running = False

    def add_node(self, node_addr: str):
        """Register a node to monitor."""
        node_id = node_addr
        self._nodes[node_id] = NodeHeartbeat(node_id=node_id)

    def on_failure(self, callback: Callable):
        """Register callback for node failure events."""
        self._on_failure_callbacks.append(callback)

    def on_recovery(self, callback: Callable):
        """Register callback for node recovery events."""
        self._on_recovery_callbacks.append(callback)

    async def _check_node(self, addr: str, heartbeat: NodeHeartbeat):
        """Check if a node is alive via HTTP health check."""
        start = time.perf_counter()
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    f"http://{addr}/health",
                    timeout=aiohttp.ClientTimeout(total=0.5)
                ) as resp:
                    if resp.status == 200:
                        latency = (time.perf_counter() - start) * 1000
                        was_failed = addr in self._failed_nodes

                        heartbeat.record_success(latency)

                        if was_failed:
                            self._failed_nodes.discard(addr)
                            logger.info(f"Node {addr} RECOVERED")
                            for cb in self._on_recovery_callbacks:
                                asyncio.create_task(cb(addr))
                        return
        except Exception:
            pass

        heartbeat.record_failure()

        if heartbeat.is_failed and addr not in self._failed_nodes:
            self._failed_nodes.add(addr)
            logger.warning(f"Node {addr} FAILED (missed={heartbeat.missed_count})")
            for cb in self._on_failure_callbacks:
                asyncio.create_task(cb(addr))
        elif heartbeat.is_suspected:
            logger.debug(f"Node {addr} SUSPECTED (missed={heartbeat.missed_count})")

    async def run(self):
        """Main monitoring loop."""
        self._running = True
        logger.info(f"[{self.node_id}] FailureDetector monitoring {len(self._nodes)} nodes")

        while self._running:
            tasks = [
                self._check_node(addr, hb)
                for addr, hb in self._nodes.items()
            ]
            await asyncio.gather(*tasks, return_exceptions=True)
            await asyncio.sleep(self.check_interval)

    def get_status(self) -> Dict:
        return {
            "monitored_nodes": len(self._nodes),
            "failed_nodes": list(self._failed_nodes),
            "node_details": {
                addr: {
                    "last_seen": hb.last_seen,
                    "missed_count": hb.missed_count,
                    "avg_latency_ms": round(hb.avg_latency, 2),
                    "status": (
                        "FAILED" if hb.is_failed
                        else "SUSPECTED" if hb.is_suspected
                        else "ALIVE"
                    )
                }
                for addr, hb in self._nodes.items()
            }
        }

    def stop(self):
        self._running = False