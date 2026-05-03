# src/consensus/raft.py
"""
Raft Consensus Algorithm Implementation
Reference: https://raft.github.io/raft.pdf
Covers: Leader Election, Log Replication, and Fault Tolerance
"""

import asyncio
import random
import time
import json
import logging
from enum import Enum
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Any
import aiohttp
from aiohttp import web

logger = logging.getLogger(__name__)


class NodeState(Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass
class LogEntry:
    term: int
    index: int
    command: Dict[str, Any]
    timestamp: float = field(default_factory=time.time)


@dataclass
class RaftState:
    # Persistent state
    current_term: int = 0
    voted_for: Optional[str] = None
    log: List[LogEntry] = field(default_factory=list)

    # Volatile state
    commit_index: int = 0
    last_applied: int = 0

    # Leader volatile state
    next_index: Dict[str, int] = field(default_factory=dict)
    match_index: Dict[str, int] = field(default_factory=dict)


class RaftNode:
    """
    Raft Consensus Node implementation.
    
    Implements:
    - Leader Election with randomized timeouts
    - Log Replication with majority acknowledgment
    - Heartbeat mechanism
    - Network partition handling
    """

    def __init__(self, node_id: str, peers: List[str], host: str = "0.0.0.0", port: int = 8001):
        self.node_id = node_id
        self.peers = peers  # list of "host:port" strings
        self.host = host
        self.port = port

        self.state = NodeState.FOLLOWER
        self.raft_state = RaftState()
        self.leader_id: Optional[str] = None

        # Timing
        self.election_timeout = self._random_election_timeout()
        self.last_heartbeat = time.time()
        self.heartbeat_interval = 0.05  # 50ms

        # Locks and distributed resources
        self._held_locks: Dict[str, str] = {}  # resource -> owner_node
        self._lock_queue: Dict[str, List[str]] = {}  # resource -> waiting nodes
        self._deadlock_graph: Dict[str, List[str]] = {}  # for deadlock detection

        # HTTP app
        self.app = web.Application()
        self._setup_routes()
        self._running = False

        # Metrics
        self.metrics = {
            "elections_started": 0,
            "elections_won": 0,
            "log_entries_appended": 0,
            "heartbeats_sent": 0,
            "lock_acquisitions": 0,
            "lock_releases": 0,
        }

    def _setup_routes(self):
        self.app.router.add_post("/raft/vote", self.handle_request_vote)
        self.app.router.add_post("/raft/append", self.handle_append_entries)
        self.app.router.add_post("/lock/acquire", self.handle_lock_acquire)
        self.app.router.add_post("/lock/release", self.handle_lock_release)
        self.app.router.add_get("/status", self.handle_status)
        self.app.router.add_get("/health", self.handle_health)

    def _random_election_timeout(self) -> float:
        """Randomized timeout between 150-300ms to prevent split votes."""
        return random.uniform(0.15, 0.30)

    # =========================================================
    # HTTP HANDLERS
    # =========================================================

    async def handle_request_vote(self, request: web.Request) -> web.Response:
        data = await request.json()
        result = await self._process_vote_request(data)
        return web.json_response(result)

    async def handle_append_entries(self, request: web.Request) -> web.Response:
        data = await request.json()
        result = await self._process_append_entries(data)
        return web.json_response(result)

    async def handle_lock_acquire(self, request: web.Request) -> web.Response:
        data = await request.json()
        resource = data.get("resource")
        requester = data.get("requester")
        lock_type = data.get("type", "exclusive")  # shared or exclusive

        if self.state != NodeState.LEADER:
            return web.json_response({
                "success": False,
                "error": "not_leader",
                "leader_id": self.leader_id
            })

        result = await self._acquire_lock(resource, requester, lock_type)
        return web.json_response(result)

    async def handle_lock_release(self, request: web.Request) -> web.Response:
        data = await request.json()
        resource = data.get("resource")
        requester = data.get("requester")

        if self.state != NodeState.LEADER:
            return web.json_response({
                "success": False,
                "error": "not_leader",
                "leader_id": self.leader_id
            })

        result = await self._release_lock(resource, requester)
        return web.json_response(result)

    async def handle_status(self, request: web.Request) -> web.Response:
        return web.json_response({
            "node_id": self.node_id,
            "state": self.state.value,
            "term": self.raft_state.current_term,
            "leader_id": self.leader_id,
            "log_length": len(self.raft_state.log),
            "commit_index": self.raft_state.commit_index,
            "held_locks": self._held_locks,
            "peers": self.peers,
            "metrics": self.metrics,
        })

    async def handle_health(self, request: web.Request) -> web.Response:
        return web.json_response({"status": "ok", "node_id": self.node_id})

    # =========================================================
    # RAFT CORE LOGIC
    # =========================================================

    async def _process_vote_request(self, data: Dict) -> Dict:
        """Handle RequestVote RPC from a candidate."""
        term = data["term"]
        candidate_id = data["candidate_id"]
        last_log_index = data.get("last_log_index", 0)
        last_log_term = data.get("last_log_term", 0)

        # Update term if we see a higher one
        if term > self.raft_state.current_term:
            self.raft_state.current_term = term
            self.raft_state.voted_for = None
            self.state = NodeState.FOLLOWER

        vote_granted = False

        if term < self.raft_state.current_term:
            pass  # Deny vote - stale term
        elif (self.raft_state.voted_for is None or
              self.raft_state.voted_for == candidate_id):
            # Check log is at least as up-to-date as ours
            my_last_term = self.raft_state.log[-1].term if self.raft_state.log else 0
            my_last_index = len(self.raft_state.log)

            if (last_log_term > my_last_term or
                    (last_log_term == my_last_term and last_log_index >= my_last_index)):
                vote_granted = True
                self.raft_state.voted_for = candidate_id
                self.last_heartbeat = time.time()  # Reset election timer

        logger.info(f"[{self.node_id}] Vote for {candidate_id}: {vote_granted} (term={term})")
        return {
            "term": self.raft_state.current_term,
            "vote_granted": vote_granted
        }

    async def _process_append_entries(self, data: Dict) -> Dict:
        """Handle AppendEntries RPC (heartbeat + log replication)."""
        term = data["term"]
        leader_id = data["leader_id"]
        entries = data.get("entries", [])
        leader_commit = data.get("leader_commit", 0)
        prev_log_index = data.get("prev_log_index", 0)
        prev_log_term = data.get("prev_log_term", 0)

        if term < self.raft_state.current_term:
            return {"term": self.raft_state.current_term, "success": False}

        # Valid leader found - reset to follower
        self.last_heartbeat = time.time()
        self.state = NodeState.FOLLOWER
        self.leader_id = leader_id

        if term > self.raft_state.current_term:
            self.raft_state.current_term = term
            self.raft_state.voted_for = None

        # Check previous log consistency
        if prev_log_index > 0:
            if len(self.raft_state.log) < prev_log_index:
                return {"term": self.raft_state.current_term, "success": False}
            if self.raft_state.log[prev_log_index - 1].term != prev_log_term:
                # Delete conflicting entries
                self.raft_state.log = self.raft_state.log[:prev_log_index - 1]
                return {"term": self.raft_state.current_term, "success": False}

        # Append new entries
        for entry_data in entries:
            entry = LogEntry(
                term=entry_data["term"],
                index=entry_data["index"],
                command=entry_data["command"]
            )
            # Remove conflicting entries and append
            if entry.index <= len(self.raft_state.log):
                self.raft_state.log = self.raft_state.log[:entry.index - 1]
            self.raft_state.log.append(entry)
            self.metrics["log_entries_appended"] += 1

        # Update commit index
        if leader_commit > self.raft_state.commit_index:
            self.raft_state.commit_index = min(leader_commit, len(self.raft_state.log))
            await self._apply_committed_entries()

        return {"term": self.raft_state.current_term, "success": True}

    async def _apply_committed_entries(self):
        """Apply committed log entries to state machine."""
        while self.raft_state.last_applied < self.raft_state.commit_index:
            self.raft_state.last_applied += 1
            entry = self.raft_state.log[self.raft_state.last_applied - 1]
            await self._execute_command(entry.command)

    async def _execute_command(self, command: Dict):
        """Execute a committed command on the state machine."""
        cmd_type = command.get("type")
        if cmd_type == "acquire_lock":
            resource = command["resource"]
            owner = command["owner"]
            self._held_locks[resource] = owner
        elif cmd_type == "release_lock":
            resource = command["resource"]
            self._held_locks.pop(resource, None)

    # =========================================================
    # ELECTION LOGIC
    # =========================================================

    async def _start_election(self):
        """Start a new leader election."""
        self.state = NodeState.CANDIDATE
        self.raft_state.current_term += 1
        self.raft_state.voted_for = self.node_id
        self.election_timeout = self._random_election_timeout()
        self.metrics["elections_started"] += 1

        logger.info(f"[{self.node_id}] Starting election for term {self.raft_state.current_term}")

        votes = 1  # Vote for self
        last_log_index = len(self.raft_state.log)
        last_log_term = self.raft_state.log[-1].term if self.raft_state.log else 0

        vote_tasks = []
        for peer in self.peers:
            task = asyncio.create_task(
                self._request_vote(peer, last_log_index, last_log_term)
            )
            vote_tasks.append(task)

        results = await asyncio.gather(*vote_tasks, return_exceptions=True)

        for result in results:
            if isinstance(result, dict) and result.get("vote_granted"):
                votes += 1

        majority = (len(self.peers) + 1) // 2 + 1
        # Jika tidak ada peers, node bisa jadi leader sendiri
        if len(self.peers) == 0:
            majority = 1
        if votes >= majority and self.state == NodeState.CANDIDATE:
            await self._become_leader()

    async def _become_leader(self):
        """Transition to leader state and initialize leader state."""
        self.state = NodeState.LEADER
        self.leader_id = self.node_id
        self.metrics["elections_won"] += 1

        logger.info(f"[{self.node_id}] Became LEADER for term {self.raft_state.current_term}")

        # Initialize nextIndex and matchIndex for all peers
        next_idx = len(self.raft_state.log) + 1
        for peer in self.peers:
            self.raft_state.next_index[peer] = next_idx
            self.raft_state.match_index[peer] = 0

        # Send immediate heartbeat
        await self._send_heartbeats()

    async def _request_vote(self, peer: str, last_log_index: int, last_log_term: int) -> Dict:
        """Send RequestVote RPC to a peer."""
        try:
            url = f"http://{peer}/raft/vote"
            payload = {
                "term": self.raft_state.current_term,
                "candidate_id": self.node_id,
                "last_log_index": last_log_index,
                "last_log_term": last_log_term,
            }
            async with aiohttp.ClientSession() as session:
                async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=0.1)) as resp:
                    return await resp.json()
        except Exception as e:
            logger.debug(f"[{self.node_id}] Failed to get vote from {peer}: {e}")
            return {"vote_granted": False}

    async def _send_heartbeats(self):
        """Send heartbeat (empty AppendEntries) to all peers."""
        if self.state != NodeState.LEADER:
            return

        tasks = []
        for peer in self.peers:
            task = asyncio.create_task(self._send_append_entries(peer))
            tasks.append(task)

        await asyncio.gather(*tasks, return_exceptions=True)
        self.metrics["heartbeats_sent"] += 1

    async def _send_append_entries(self, peer: str, entries: List[LogEntry] = None):
        """Send AppendEntries RPC to a peer."""
        try:
            prev_log_index = 0
            prev_log_term = 0

            if self.raft_state.log:
                prev_log_index = len(self.raft_state.log)
                prev_log_term = self.raft_state.log[-1].term

            entries_data = []
            if entries:
                entries_data = [
                    {"term": e.term, "index": e.index, "command": e.command}
                    for e in entries
                ]

            payload = {
                "term": self.raft_state.current_term,
                "leader_id": self.node_id,
                "prev_log_index": prev_log_index,
                "prev_log_term": prev_log_term,
                "entries": entries_data,
                "leader_commit": self.raft_state.commit_index,
            }

            url = f"http://{peer}/raft/append"
            async with aiohttp.ClientSession() as session:
                async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=0.1)) as resp:
                    result = await resp.json()

                    if result.get("term", 0) > self.raft_state.current_term:
                        self.raft_state.current_term = result["term"]
                        self.state = NodeState.FOLLOWER
                        self.raft_state.voted_for = None

                    return result
        except Exception as e:
            logger.debug(f"[{self.node_id}] Append entries to {peer} failed: {e}")
            return {"success": False}

    async def replicate_command(self, command: Dict) -> bool:
        """Replicate a command to majority of nodes."""
        if self.state != NodeState.LEADER:
            return False

        entry = LogEntry(
            term=self.raft_state.current_term,
            index=len(self.raft_state.log) + 1,
            command=command
        )
        self.raft_state.log.append(entry)

        # Send to all peers and wait for majority
        ack_count = 1  # Leader counts itself
        tasks = [asyncio.create_task(self._send_append_entries(peer, [entry]))
                 for peer in self.peers]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        for result in results:
            if isinstance(result, dict) and result.get("success"):
                ack_count += 1

        majority = (len(self.peers) + 1) // 2 + 1
        if ack_count >= majority:
            self.raft_state.commit_index = entry.index
            await self._apply_committed_entries()
            return True

        return False

    # =========================================================
    # DISTRIBUTED LOCK MANAGER
    # =========================================================

    async def _acquire_lock(self, resource: str, requester: str, lock_type: str) -> Dict:
        """Acquire a distributed lock using Raft consensus."""
        # Check if lock is already held
        current_holder = self._held_locks.get(resource)

        if current_holder is not None:
            if lock_type == "shared" and not resource.endswith("_exclusive"):
                # Multiple shared locks allowed
                pass
            else:
                # Add to queue and check for deadlock
                if resource not in self._lock_queue:
                    self._lock_queue[resource] = []
                self._lock_queue[resource].append(requester)

                # Deadlock detection
                if self._detect_deadlock(requester, resource):
                    self._lock_queue[resource].remove(requester)
                    return {
                        "success": False,
                        "error": "deadlock_detected",
                        "holder": current_holder
                    }

                return {
                    "success": False,
                    "error": "lock_held",
                    "holder": current_holder,
                    "queued": True
                }

        # Replicate lock acquisition via Raft
        command = {
            "type": "acquire_lock",
            "resource": resource,
            "owner": requester,
            "lock_type": lock_type
        }

        success = await self.replicate_command(command)
        if success:
            self.metrics["lock_acquisitions"] += 1
            return {"success": True, "resource": resource, "owner": requester}

        return {"success": False, "error": "replication_failed"}

    async def _release_lock(self, resource: str, requester: str) -> Dict:
        """Release a distributed lock."""
        current_holder = self._held_locks.get(resource)

        if current_holder != requester:
            return {"success": False, "error": "not_lock_owner"}

        command = {
            "type": "release_lock",
            "resource": resource,
            "owner": requester
        }

        success = await self.replicate_command(command)
        if success:
            self.metrics["lock_releases"] += 1

            # Process queue - grant lock to next waiter
            if resource in self._lock_queue and self._lock_queue[resource]:
                next_requester = self._lock_queue[resource].pop(0)
                asyncio.create_task(
                    self._acquire_lock(resource, next_requester, "exclusive")
                )

            return {"success": True, "resource": resource}

        return {"success": False, "error": "replication_failed"}

    def _detect_deadlock(self, requester: str, resource: str) -> bool:
        """
        Detect deadlock using cycle detection in wait-for graph.
        Returns True if granting would cause deadlock.
        """
        # Build wait-for graph
        wait_for = {}
        for res, holder in self._held_locks.items():
            if res in self._lock_queue:
                for waiter in self._lock_queue[res]:
                    if waiter not in wait_for:
                        wait_for[waiter] = set()
                    wait_for[waiter].add(holder)

        # Add current request to graph
        holder = self._held_locks.get(resource)
        if holder:
            if requester not in wait_for:
                wait_for[requester] = set()
            wait_for[requester].add(holder)

        # DFS cycle detection
        visited = set()
        rec_stack = set()

        def has_cycle(node):
            visited.add(node)
            rec_stack.add(node)
            for neighbor in wait_for.get(node, set()):
                if neighbor not in visited:
                    if has_cycle(neighbor):
                        return True
                elif neighbor in rec_stack:
                    return True
            rec_stack.discard(node)
            return False

        return has_cycle(requester)

    # =========================================================
    # MAIN LOOP
    # =========================================================

    async def run(self):
        """Main event loop for the Raft node."""
        self._running = True
        runner = web.AppRunner(self.app)
        await runner.setup()
        site = web.TCPSite(runner, self.host, self.port)
        await site.start()
        logger.info(f"[{self.node_id}] Started on {self.host}:{self.port}")

        try:
            while self._running:
                now = time.time()

                if self.state == NodeState.LEADER:
                    # Send heartbeats periodically
                    if now - self.last_heartbeat >= self.heartbeat_interval:
                        await self._send_heartbeats()
                        self.last_heartbeat = now

                elif self.state in (NodeState.FOLLOWER, NodeState.CANDIDATE):
                    # Check election timeout
                    if now - self.last_heartbeat >= self.election_timeout:
                        logger.info(f"[{self.node_id}] Election timeout, starting election")
                        await self._start_election()
                        self.last_heartbeat = now

                await asyncio.sleep(0.01)  # 10ms loop

        except asyncio.CancelledError:
            pass
        finally:
            await runner.cleanup()

    def stop(self):
        self._running = False