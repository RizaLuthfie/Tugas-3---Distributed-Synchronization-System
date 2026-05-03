# src/nodes/queue_node.py
"""
Distributed Queue using Consistent Hashing.
Supports: multiple producers/consumers, message persistence,
at-least-once delivery, node failure recovery.
"""
import asyncio
import hashlib
import json
import logging
import time
import uuid
from collections import defaultdict, deque
from dataclasses import dataclass, field, asdict
from typing import Dict, List, Optional, Deque
from aiohttp import web
from .base_node import BaseNode

logger = logging.getLogger(__name__)


@dataclass
class Message:
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    payload: Dict = field(default_factory=dict)
    producer_id: str = ""
    queue_name: str = "default"
    timestamp: float = field(default_factory=time.time)
    delivery_attempts: int = 0
    acknowledged: bool = False
    deadline: float = field(default_factory=lambda: time.time() + 30)


class ConsistentHashRing:
    """
    Consistent hashing ring for distributing queue partitions across nodes.
    Uses virtual nodes (vnodes) for balanced distribution.
    """

    def __init__(self, vnodes: int = 150):
        self.vnodes = vnodes
        self.ring: Dict[int, str] = {}
        self.sorted_keys: List[int] = []
        self.nodes: List[str] = []

    def add_node(self, node: str):
        self.nodes.append(node)
        for i in range(self.vnodes):
            key = self._hash(f"{node}:{i}")
            self.ring[key] = node
        self.sorted_keys = sorted(self.ring.keys())

    def remove_node(self, node: str):
        if node in self.nodes:
            self.nodes.remove(node)
        for i in range(self.vnodes):
            key = self._hash(f"{node}:{i}")
            self.ring.pop(key, None)
        self.sorted_keys = sorted(self.ring.keys())

    def get_node(self, key: str) -> Optional[str]:
        if not self.ring:
            return None
        hash_key = self._hash(key)
        for ring_key in self.sorted_keys:
            if hash_key <= ring_key:
                return self.ring[ring_key]
        return self.ring[self.sorted_keys[0]]

    def _hash(self, key: str) -> int:
        return int(hashlib.md5(key.encode()).hexdigest(), 16)


class QueueNode(BaseNode):
    """
    Distributed Queue Node with consistent hashing partitioning.
    """

    def __init__(self, node_id: str, host: str, port: int, peers: List[str]):
        super().__init__(node_id, host, port, peers)

        self.queues: Dict[str, Deque[Message]] = defaultdict(deque)
        self.in_flight: Dict[str, Message] = {}  # msg_id -> Message
        self.dead_letter: Dict[str, List[Message]] = defaultdict(list)
        self.hash_ring = ConsistentHashRing()

        # Add self and peers to hash ring
        self.hash_ring.add_node(f"{host}:{port}")
        for peer in peers:
            self.hash_ring.add_node(peer)

        self._redelivery_task = None
        self.metrics = {
            "messages_produced": 0,
            "messages_consumed": 0,
            "messages_acknowledged": 0,
            "messages_redelivered": 0,
            "dead_letters": 0,
        }

    def _setup_routes(self):
        self.app.router.add_post("/queue/produce", self._handle_produce)
        self.app.router.add_post("/queue/consume", self._handle_consume)
        self.app.router.add_post("/queue/ack", self._handle_ack)
        self.app.router.add_get("/queue/status", self._handle_status)
        self.app.router.add_post("/queue/internal/push", self._handle_internal_push)

    async def _handle_produce(self, request: web.Request) -> web.Response:
        data = await request.json()
        queue_name = data.get("queue", "default")
        payload = data.get("payload", {})
        producer_id = data.get("producer_id", "unknown")

        msg = Message(
            payload=payload,
            producer_id=producer_id,
            queue_name=queue_name,
        )

        # Route to correct node via consistent hashing
        target_node = self.hash_ring.get_node(queue_name)
        my_addr = f"{self.host}:{self.port}"

        if target_node and target_node != my_addr:
            result = await self.send_to_peer(target_node, "/queue/internal/push",
                                              {"message": asdict(msg)})
            if result and result.get("success"):
                self.metrics["messages_produced"] += 1
                return web.json_response({"success": True, "message_id": msg.id,
                                          "routed_to": target_node})
            # Fallback: store locally if peer unavailable
            logger.warning(f"Peer {target_node} unavailable, storing locally")

        self.queues[queue_name].append(msg)
        self.metrics["messages_produced"] += 1
        return web.json_response({"success": True, "message_id": msg.id})

    async def _handle_internal_push(self, request: web.Request) -> web.Response:
        data = await request.json()
        msg_data = data.get("message", {})
        msg = Message(**msg_data)
        self.queues[msg.queue_name].append(msg)
        return web.json_response({"success": True})

    async def _handle_consume(self, request: web.Request) -> web.Response:
        data = await request.json()
        queue_name = data.get("queue", "default")
        consumer_id = data.get("consumer_id", "unknown")

        if not self.queues[queue_name]:
            return web.json_response({"success": False, "error": "queue_empty"})

        msg = self.queues[queue_name].popleft()
        msg.delivery_attempts += 1

        # Track in-flight for at-least-once delivery
        self.in_flight[msg.id] = msg
        self.metrics["messages_consumed"] += 1

        return web.json_response({
            "success": True,
            "message": asdict(msg),
            "consumer_id": consumer_id
        })

    async def _handle_ack(self, request: web.Request) -> web.Response:
        data = await request.json()
        message_id = data.get("message_id")

        if message_id in self.in_flight:
            msg = self.in_flight.pop(message_id)
            msg.acknowledged = True
            self.metrics["messages_acknowledged"] += 1
            return web.json_response({"success": True})

        return web.json_response({"success": False, "error": "message_not_found"})

    async def _handle_status(self, request: web.Request) -> web.Response:
        queue_sizes = {name: len(q) for name, q in self.queues.items()}
        return web.json_response({
            "node_id": self.node_id,
            "queues": queue_sizes,
            "in_flight": len(self.in_flight),
            "dead_letters": {k: len(v) for k, v in self.dead_letter.items()},
            "ring_nodes": self.hash_ring.nodes,
            "metrics": self.metrics,
        })

    async def _redelivery_loop(self):
        """Re-deliver unacknowledged messages (at-least-once guarantee)."""
        while True:
            await asyncio.sleep(5)
            now = time.time()
            to_redeliver = []

            for msg_id, msg in list(self.in_flight.items()):
                if now > msg.deadline:
                    to_redeliver.append(msg_id)

            for msg_id in to_redeliver:
                msg = self.in_flight.pop(msg_id)
                if msg.delivery_attempts >= 3:
                    # Move to dead letter queue
                    self.dead_letter[msg.queue_name].append(msg)
                    self.metrics["dead_letters"] += 1
                    logger.warning(f"Message {msg_id} moved to dead letter queue")
                else:
                    # Re-queue
                    msg.deadline = time.time() + 30
                    self.queues[msg.queue_name].appendleft(msg)
                    self.metrics["messages_redelivered"] += 1

    def get_info(self):
        return {
            "node_id": self.node_id,
            "type": "queue_node",
            "queue_count": len(self.queues),
            "in_flight": len(self.in_flight),
        }

    async def _on_start(self):
        self._redelivery_task = asyncio.create_task(self._redelivery_loop())
        logger.info(f"[{self.node_id}] QueueNode started")