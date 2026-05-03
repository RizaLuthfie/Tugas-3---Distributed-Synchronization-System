# tests/unit/test_raft.py
import pytest
import asyncio
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))

from src.consensus.raft import RaftNode, NodeState, LogEntry


@pytest.mark.asyncio
async def test_raft_initial_state():
    node = RaftNode("test_node", [], "127.0.0.1", 19001)
    assert node.state == NodeState.FOLLOWER
    assert node.raft_state.current_term == 0
    assert node.raft_state.voted_for is None
    assert len(node.raft_state.log) == 0


@pytest.mark.asyncio
async def test_vote_request_newer_term():
    node = RaftNode("node_1", [], "127.0.0.1", 19002)
    node.raft_state.current_term = 1

    result = await node._process_vote_request({
        "term": 2,
        "candidate_id": "node_2",
        "last_log_index": 0,
        "last_log_term": 0,
    })
    assert result["vote_granted"] is True
    assert node.raft_state.current_term == 2


@pytest.mark.asyncio
async def test_vote_denied_stale_term():
    node = RaftNode("node_1", [], "127.0.0.1", 19003)
    node.raft_state.current_term = 5

    result = await node._process_vote_request({
        "term": 3,
        "candidate_id": "node_2",
        "last_log_index": 0,
        "last_log_term": 0,
    })
    assert result["vote_granted"] is False


@pytest.mark.asyncio
async def test_no_double_vote():
    node = RaftNode("node_1", [], "127.0.0.1", 19004)
    node.raft_state.current_term = 1

    await node._process_vote_request({
        "term": 1, "candidate_id": "node_2",
        "last_log_index": 0, "last_log_term": 0
    })
    result2 = await node._process_vote_request({
        "term": 1, "candidate_id": "node_3",
        "last_log_index": 0, "last_log_term": 0
    })
    assert result2["vote_granted"] is False


def test_deadlock_detection():
    node = RaftNode("node_1", [], "127.0.0.1", 19005)
    # No deadlock when empty
    assert not node._detect_deadlock("client_A", "resource_1")


@pytest.mark.asyncio
async def test_append_entries_updates_follower():
    node = RaftNode("node_1", [], "127.0.0.1", 19006)

    result = await node._process_append_entries({
        "term": 1,
        "leader_id": "leader",
        "entries": [],
        "leader_commit": 0,
        "prev_log_index": 0,
        "prev_log_term": 0,
    })
    assert result["success"] is True
    assert node.state == NodeState.FOLLOWER
    assert node.leader_id == "leader"