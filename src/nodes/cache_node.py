# src/nodes/cache_node.py
"""
Distributed Cache with MESI Coherence Protocol.
States: Modified, Exclusive, Shared, Invalid
Supports: LRU/LFU replacement, invalidation broadcast, metrics.
"""
import asyncio
import logging
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional
from aiohttp import web
from .base_node import BaseNode

logger = logging.getLogger(__name__)


class MESIState(Enum):
    MODIFIED = "M"   # Dirty, only copy
    EXCLUSIVE = "E"  # Clean, only copy
    SHARED = "S"     # Clean, may exist in other caches
    INVALID = "I"    # Not valid


@dataclass
class CacheEntry:
    key: str
    value: Any
    mesi_state: MESIState = MESIState.EXCLUSIVE
    created_at: float = field(default_factory=time.time)
    last_accessed: float = field(default_factory=time.time)
    access_count: int = 0
    size_bytes: int = 0

    def touch(self):
        self.last_accessed = time.time()
        self.access_count += 1


class LRUCache:
    """LRU eviction using OrderedDict."""

    def __init__(self, max_size: int = 1000):
        self.max_size = max_size
        self._cache: OrderedDict[str, CacheEntry] = OrderedDict()

    def get(self, key: str) -> Optional[CacheEntry]:
        if key in self._cache:
            entry = self._cache[key]
            if entry.mesi_state == MESIState.INVALID:
                return None
            self._cache.move_to_end(key)  # Mark as recently used
            entry.touch()
            return entry
        return None

    def put(self, key: str, entry: CacheEntry):
        if key in self._cache:
            self._cache.move_to_end(key)
        self._cache[key] = entry
        if len(self._cache) > self.max_size:
            evicted_key, _ = self._cache.popitem(last=False)
            logger.debug(f"LRU evicted: {evicted_key}")

    def invalidate(self, key: str):
        if key in self._cache:
            self._cache[key].mesi_state = MESIState.INVALID

    def delete(self, key: str):
        self._cache.pop(key, None)

    def keys(self) -> List[str]:
        return list(self._cache.keys())

    def __len__(self):
        return len(self._cache)


class CacheNode(BaseNode):
    """
    Distributed Cache Node implementing MESI coherence protocol.
    """

    def __init__(self, node_id: str, host: str, port: int,
                 peers: List[str], max_size: int = 1000):
        super().__init__(node_id, host, port, peers)
        self.cache = LRUCache(max_size)
        self.metrics = {
            "hits": 0,
            "misses": 0,
            "invalidations_sent": 0,
            "invalidations_received": 0,
            "evictions": 0,
            "writes": 0,
        }

    def _setup_routes(self):
        self.app.router.add_get("/cache/get/{key}", self._handle_get)
        self.app.router.add_post("/cache/put", self._handle_put)
        self.app.router.add_delete("/cache/delete/{key}", self._handle_delete)
        self.app.router.add_post("/cache/invalidate", self._handle_invalidate)
        self.app.router.add_get("/cache/status", self._handle_status)

    async def _handle_get(self, request: web.Request) -> web.Response:
        key = request.match_info["key"]
        entry = self.cache.get(key)

        if entry is None:
            self.metrics["misses"] += 1
            return web.json_response({"found": False, "key": key})

        self.metrics["hits"] += 1
        return web.json_response({
            "found": True,
            "key": key,
            "value": entry.value,
            "mesi_state": entry.mesi_state.value,
            "access_count": entry.access_count,
        })

    async def _handle_put(self, request: web.Request) -> web.Response:
        data = await request.json()
        key = data.get("key")
        value = data.get("value")
        broadcast_invalidate = data.get("broadcast", True)

        if not key:
            return web.json_response({"success": False, "error": "missing_key"})

        # If we're writing, we need to transition to MODIFIED state
        # and invalidate all other copies (MESI protocol)
        if broadcast_invalidate:
            await self._broadcast_invalidation(key)
            mesi_state = MESIState.MODIFIED
        else:
            mesi_state = MESIState.EXCLUSIVE

        entry = CacheEntry(
            key=key,
            value=value,
            mesi_state=mesi_state,
            size_bytes=len(str(value))
        )
        self.cache.put(key, entry)
        self.metrics["writes"] += 1

        return web.json_response({"success": True, "key": key, "state": mesi_state.value})

    async def _handle_delete(self, request: web.Request) -> web.Response:
        key = request.match_info["key"]
        self.cache.delete(key)
        await self._broadcast_invalidation(key)
        return web.json_response({"success": True, "key": key})

    async def _handle_invalidate(self, request: web.Request) -> web.Response:
        """Receive invalidation from another node (MESI protocol)."""
        data = await request.json()
        key = data.get("key")
        source = data.get("source", "unknown")

        self.cache.invalidate(key)
        self.metrics["invalidations_received"] += 1
        logger.debug(f"[{self.node_id}] Invalidated {key} from {source}")

        return web.json_response({"success": True})

    async def _handle_status(self, request: web.Request) -> web.Response:
        hit_rate = 0.0
        total = self.metrics["hits"] + self.metrics["misses"]
        if total > 0:
            hit_rate = self.metrics["hits"] / total

        return web.json_response({
            "node_id": self.node_id,
            "cache_size": len(self.cache),
            "hit_rate": round(hit_rate, 3),
            "metrics": self.metrics,
            "cached_keys": self.cache.keys()[:20],  # Show first 20
        })

    async def _broadcast_invalidation(self, key: str):
        """
        MESI Protocol: Broadcast invalidation to all peers
        when a key is written/deleted.
        """
        payload = {"key": key, "source": self.node_id}
        tasks = [self.send_to_peer(peer, "/cache/invalidate", payload)
                 for peer in self.peers]
        await asyncio.gather(*tasks, return_exceptions=True)
        self.metrics["invalidations_sent"] += len(self.peers)

    def get_info(self):
        return {
            "node_id": self.node_id,
            "type": "cache_node",
            "cache_size": len(self.cache),
            "metrics": self.metrics,
        }

    async def _on_start(self):
        logger.info(f"[{self.node_id}] CacheNode started with MESI protocol")