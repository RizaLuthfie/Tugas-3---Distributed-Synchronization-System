# tests/unit/test_cache.py
import pytest
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))

from src.nodes.cache_node import LRUCache, CacheEntry, MESIState


def test_lru_basic_operations():
    cache = LRUCache(max_size=3)
    entry = CacheEntry(key="k1", value="v1")
    cache.put("k1", entry)
    assert cache.get("k1") is not None
    assert cache.get("k1").value == "v1"


def test_lru_eviction():
    cache = LRUCache(max_size=3)
    for i in range(4):
        cache.put(f"key{i}", CacheEntry(key=f"key{i}", value=i))
    # key0 should have been evicted
    assert cache.get("key0") is None
    assert cache.get("key3") is not None


def test_mesi_invalidation():
    cache = LRUCache(max_size=10)
    entry = CacheEntry(key="k1", value="v1", mesi_state=MESIState.SHARED)
    cache.put("k1", entry)
    cache.invalidate("k1")
    assert cache.get("k1") is None  # Invalid entries return None


def test_lru_order():
    cache = LRUCache(max_size=3)
    for k in ["a", "b", "c"]:
        cache.put(k, CacheEntry(key=k, value=k))
    cache.get("a")  # Access 'a' to make it recently used
    cache.put("d", CacheEntry(key="d", value="d"))
    # 'b' should be evicted (least recently used)
    assert cache.get("b") is None
    assert cache.get("a") is not None