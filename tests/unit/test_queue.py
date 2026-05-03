# tests/unit/test_queue.py
import pytest
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))

from src.nodes.queue_node import ConsistentHashRing, Message


def test_consistent_hash_ring_basic():
    ring = ConsistentHashRing()
    ring.add_node("node1:8001")
    ring.add_node("node2:8002")
    ring.add_node("node3:8003")

    # Should assign keys to nodes
    nodes = set()
    for i in range(100):
        node = ring.get_node(f"queue_{i}")
        assert node is not None
        nodes.add(node)

    # Should distribute across multiple nodes
    assert len(nodes) > 1


def test_consistent_hash_ring_node_removal():
    ring = ConsistentHashRing()
    ring.add_node("node1:8001")
    ring.add_node("node2:8002")

    before = ring.get_node("test_key")
    ring.remove_node("node1:8001")

    # Key should still be assigned after removal
    after = ring.get_node("test_key")
    assert after is not None


def test_message_creation():
    msg = Message(payload={"data": "test"}, queue_name="my_queue")
    assert msg.id is not None
    assert msg.delivery_attempts == 0
    assert not msg.acknowledged
    assert msg.queue_name == "my_queue"