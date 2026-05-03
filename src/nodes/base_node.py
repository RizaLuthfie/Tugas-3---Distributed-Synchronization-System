# src/nodes/base_node.py
import asyncio
import logging
import time
from abc import ABC, abstractmethod
from typing import Dict, List, Optional
import aiohttp
from aiohttp import web

logger = logging.getLogger(__name__)


class BaseNode(ABC):
    """
    Base class for all distributed system nodes.
    Provides HTTP communication, health checking, and peer discovery.
    """

    def __init__(self, node_id: str, host: str, port: int, peers: List[str]):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.peers = peers
        self.is_running = False
        self.start_time = time.time()

        self.app = web.Application()
        self._setup_base_routes()
        self._setup_routes()

    def _setup_base_routes(self):
        self.app.router.add_get("/health", self._handle_health)
        self.app.router.add_get("/info", self._handle_info)

    @abstractmethod
    def _setup_routes(self):
        """Subclasses must implement their own routes."""
        pass

    async def _handle_health(self, request: web.Request) -> web.Response:
        import json as _json
        # Gunakan web.json_response agar header JSON otomatis terpasang dengan benar
        return web.json_response({
            "status": "ok",
            "node_id": self.node_id,
            "uptime": round(time.time() - self.start_time, 2)
        })

    async def _handle_info(self, request: web.Request) -> web.Response:
        return web.json_response(self.get_info())

    @abstractmethod
    def get_info(self) -> Dict:
        """Return node information dict."""
        pass

    async def send_to_peer(self, peer: str, path: str, data: Dict) -> Optional[Dict]:
        """Send HTTP POST to a peer node."""
        try:
            url = f"http://{peer}{path}"
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    url, json=data,
                    timeout=aiohttp.ClientTimeout(total=1.0)
                ) as resp:
                    return await resp.json()
        except Exception as e:
            logger.debug(f"[{self.node_id}] Failed to reach {peer}: {e}")
            return None

    async def get_from_peer(self, peer: str, path: str) -> Optional[Dict]:
        """Send HTTP GET to a peer node."""
        try:
            url = f"http://{peer}{path}"
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    url,
                    timeout=aiohttp.ClientTimeout(total=1.0)
                ) as resp:
                    return await resp.json()
        except Exception as e:
            logger.debug(f"[{self.node_id}] Failed to reach {peer}: {e}")
            return None

    async def broadcast(self, path: str, data: Dict) -> List[Optional[Dict]]:
        """Broadcast a message to all peers."""
        tasks = [self.send_to_peer(peer, path, data) for peer in self.peers]
        return await asyncio.gather(*tasks, return_exceptions=True)

    async def check_peers_health(self) -> Dict[str, bool]:
        """Check which peers are alive."""
        results = {}
        tasks = {peer: asyncio.create_task(self.get_from_peer(peer, "/health"))
                 for peer in self.peers}
        for peer, task in tasks.items():
            result = await task
            results[peer] = result is not None and result.get("status") == "ok"
        return results

    async def start(self):
        """Start the node's HTTP server and background tasks."""
        self.is_running = True
        runner = web.AppRunner(self.app)
        await runner.setup()
        site = web.TCPSite(runner, self.host, self.port)
        await site.start()
        logger.info(f"[{self.node_id}] Node started at {self.host}:{self.port}")
        await self._on_start()

    async def _on_start(self):
        """Override in subclasses for startup logic."""
        pass