# src/communication/message_passing.py
import asyncio
import json
import logging
import time
import uuid
from dataclasses import dataclass, field, asdict
from enum import Enum
from typing import Any, Callable, Dict, List, Optional
import aiohttp
from aiohttp import web

logger = logging.getLogger(__name__)


class MessageType(Enum):
    REQUEST = "request"
    RESPONSE = "response"
    BROADCAST = "broadcast"
    HEARTBEAT = "heartbeat"


@dataclass
class NetworkMessage:
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    type: MessageType = MessageType.REQUEST
    sender: str = ""
    recipient: str = ""
    payload: Dict[str, Any] = field(default_factory=dict)
    timestamp: float = field(default_factory=time.time)
    ttl: int = 3  # time-to-live in hops


class MessageBus:
    """
    Asynchronous message passing between distributed nodes.
    Supports: request/response, broadcast, and fire-and-forget.
    """

    def __init__(self, node_id: str):
        self.node_id = node_id
        self._handlers: Dict[str, Callable] = {}
        self._pending: Dict[str, asyncio.Future] = {}
        self.message_count = 0
        self.error_count = 0

    def register_handler(self, message_type: str, handler: Callable):
        """Register a handler for a specific message type."""
        self._handlers[message_type] = handler

    async def send(self, peer: str, message_type: str,
                   payload: Dict, timeout: float = 2.0) -> Optional[Dict]:
        """Send a message to a peer and wait for response."""
        msg = NetworkMessage(
            type=MessageType.REQUEST,
            sender=self.node_id,
            recipient=peer,
            payload={"type": message_type, **payload}
        )

        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    f"http://{peer}/message",
                    json=asdict(msg),
                    timeout=aiohttp.ClientTimeout(total=timeout)
                ) as resp:
                    self.message_count += 1
                    return await resp.json()
        except Exception as e:
            self.error_count += 1
            logger.debug(f"Message send failed to {peer}: {e}")
            return None

    async def broadcast(self, peers: List[str], message_type: str,
                        payload: Dict) -> List[Optional[Dict]]:
        """Broadcast a message to multiple peers."""
        tasks = [self.send(peer, message_type, payload) for peer in peers]
        return await asyncio.gather(*tasks, return_exceptions=True)

    async def handle_incoming(self, request: web.Request) -> web.Response:
        """HTTP handler for incoming messages."""
        data = await request.json()
        msg_type = data.get("payload", {}).get("type", "unknown")

        handler = self._handlers.get(msg_type)
        if handler:
            result = await handler(data)
            return web.json_response(result or {"ok": True})

        return web.json_response({"error": "unknown_message_type"}, status=400)

    def get_stats(self) -> Dict:
        return {
            "messages_sent": self.message_count,
            "errors": self.error_count,
            "registered_handlers": list(self._handlers.keys()),
        }