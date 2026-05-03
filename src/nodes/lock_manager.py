# src/nodes/lock_manager.py
import asyncio
import logging
import os
from typing import List
from aiohttp import web
from .base_node import BaseNode
from ..consensus.raft import RaftNode

logger = logging.getLogger(__name__)


class LockManagerNode(BaseNode):
    """
    Distributed Lock Manager using Raft Consensus.
    Supports shared and exclusive locks with deadlock detection.
    """

    def __init__(self, node_id: str, host: str, port: int, peers: List[str]):
        super().__init__(node_id, host, port, peers)
        # Raft peers pakai port+100 (raft port), peers format host:raft_port
        raft_peers = []
        for peer in peers:
            h, p = peer.split(":")
            raft_peers.append(f"{h}:{int(p) + 100}")
        self.raft = RaftNode(node_id, raft_peers, host, port + 100)

    def _setup_routes(self):
        self.app.router.add_post("/lock/acquire", self._handle_acquire)
        self.app.router.add_post("/lock/release", self._handle_release)
        self.app.router.add_get("/lock/status", self._handle_lock_status)
        self.app.router.add_get("/raft/status", self._handle_raft_status)
        self.app.router.add_get("/status", self._handle_raft_status)

    async def _handle_acquire(self, request: web.Request) -> web.Response:
        data = await request.json()
        resource = data.get("resource", "default")
        requester = data.get("requester", self.node_id)
        lock_type = data.get("type", "exclusive")

        # Forward to Raft leader if we're not the leader
        from ..consensus.raft import NodeState
        if self.raft.state != NodeState.LEADER:
            leader = self.raft.leader_id
            if leader:
                result = await self.send_to_peer(leader, "/lock/acquire", data)
                if result:
                    return web.json_response(result)
            return web.json_response({"success": False, "error": "no_leader"})

        result = await self.raft._acquire_lock(resource, requester, lock_type)
        return web.json_response(result)

    async def _handle_release(self, request: web.Request) -> web.Response:
        data = await request.json()
        resource = data.get("resource", "default")
        requester = data.get("requester", self.node_id)

        from ..consensus.raft import NodeState
        if self.raft.state != NodeState.LEADER:
            leader = self.raft.leader_id
            if leader:
                result = await self.send_to_peer(leader, "/lock/release", data)
                if result:
                    return web.json_response(result)
            return web.json_response({"success": False, "error": "no_leader"})

        result = await self.raft._release_lock(resource, requester)
        return web.json_response(result)

    async def _handle_lock_status(self, request: web.Request) -> web.Response:
        return web.json_response({
            "held_locks": self.raft._held_locks,
            "lock_queues": {k: v for k, v in self.raft._lock_queue.items()},
            "node_id": self.node_id,
        })

    async def _handle_raft_status(self, request: web.Request) -> web.Response:
        return web.json_response({
            "node_id": self.raft.node_id,
            "state": self.raft.state.value,
            "term": self.raft.raft_state.current_term,
            "leader_id": self.raft.leader_id,
            "log_length": len(self.raft.raft_state.log),
            "metrics": self.raft.metrics,
        })

    def get_info(self):
        return {
            "node_id": self.node_id,
            "type": "lock_manager",
            "raft_state": self.raft.state.value,
        }

    async def _on_start(self):
        """Start Raft consensus in background."""
        asyncio.create_task(self.raft.run())
        logger.info(f"[{self.node_id}] LockManager started with Raft consensus")