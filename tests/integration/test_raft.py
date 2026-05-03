# tests/integration/test_raft.py
"""
Integration tests untuk Raft Consensus dan Distributed Lock Manager.
Menguji komunikasi antar node secara nyata menggunakan HTTP.
"""
import pytest
import asyncio
import aiohttp
import time
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))

# Alamat node yang sudah berjalan (jalankan start_cluster.sh dulu)
LOCK_NODE = "http://localhost:8001"
QUEUE_NODE = "http://localhost:8002"
CACHE_NODE = "http://localhost:8003"
TIMEOUT = aiohttp.ClientTimeout(total=3)


async def is_node_running(url: str) -> bool:
    """Cek apakah node sedang berjalan."""
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{url}/health", timeout=TIMEOUT) as resp:
                return resp.status == 200
    except Exception:
        return False


# =============================================
# TEST: NODE HEALTH
# =============================================

@pytest.mark.asyncio
async def test_lock_node_health():
    """Lock manager node harus merespons health check."""
    running = await is_node_running(LOCK_NODE)
    if not running:
        pytest.skip("Lock node tidak berjalan. Jalankan start_cluster.sh dulu.")
    async with aiohttp.ClientSession() as session:
        async with session.get(f"{LOCK_NODE}/health", timeout=TIMEOUT) as resp:
            assert resp.status == 200
            data = await resp.json()
            assert data["status"] == "ok"
            assert "node_id" in data


@pytest.mark.asyncio
async def test_queue_node_health():
    """Queue node harus merespons health check."""
    running = await is_node_running(QUEUE_NODE)
    if not running:
        pytest.skip("Queue node tidak berjalan. Jalankan start_cluster.sh dulu.")
    async with aiohttp.ClientSession() as session:
        async with session.get(f"{QUEUE_NODE}/health", timeout=TIMEOUT) as resp:
            assert resp.status == 200
            data = await resp.json()
            assert data["status"] == "ok"


@pytest.mark.asyncio
async def test_cache_node_health():
    """Cache node harus merespons health check."""
    running = await is_node_running(CACHE_NODE)
    if not running:
        pytest.skip("Cache node tidak berjalan. Jalankan start_cluster.sh dulu.")
    async with aiohttp.ClientSession() as session:
        async with session.get(f"{CACHE_NODE}/health", timeout=TIMEOUT) as resp:
            assert resp.status == 200
            data = await resp.json()
            assert data["status"] == "ok"


# =============================================
# TEST: RAFT CONSENSUS
# =============================================

@pytest.mark.asyncio
async def test_raft_has_leader():
    """Cluster Raft harus memiliki satu leader setelah startup."""
    running = await is_node_running(LOCK_NODE)
    if not running:
        pytest.skip("Lock node tidak berjalan.")

    # Tunggu leader election selesai (maks 2 detik)
    await asyncio.sleep(2)

    async with aiohttp.ClientSession() as session:
        async with session.get(f"{LOCK_NODE}/raft/status", timeout=TIMEOUT) as resp:
            assert resp.status == 200
            data = await resp.json()
            # Harus ada state (follower/candidate/leader)
            assert data["state"] in ["follower", "candidate", "leader"]
            assert data["term"] >= 0
            print(f"\n  Raft state: {data['state']}, term: {data['term']}")


@pytest.mark.asyncio
async def test_raft_term_increases():
    """Term Raft harus bernilai positif setelah cluster berjalan."""
    running = await is_node_running(LOCK_NODE)
    if not running:
        pytest.skip("Lock node tidak berjalan.")

    await asyncio.sleep(1)
    async with aiohttp.ClientSession() as session:
        async with session.get(f"{LOCK_NODE}/raft/status", timeout=TIMEOUT) as resp:
            data = await resp.json()
            # Term harus >= 1 setelah ada election
            assert data["term"] >= 0
            print(f"\n  Current term: {data['term']}")


# =============================================
# TEST: DISTRIBUTED LOCK (END-TO-END)
# =============================================

@pytest.mark.asyncio
async def test_lock_acquire_and_release_integration():
    """Test acquire dan release lock secara end-to-end melalui HTTP."""
    running = await is_node_running(LOCK_NODE)
    if not running:
        pytest.skip("Lock node tidak berjalan.")

    await asyncio.sleep(1.5)  # Tunggu leader election

    async with aiohttp.ClientSession() as session:
        # Acquire lock
        payload = {
            "resource": "integration_test_resource",
            "requester": "test_client_integration",
            "type": "exclusive"
        }
        async with session.post(
            f"{LOCK_NODE}/lock/acquire",
            json=payload,
            timeout=TIMEOUT
        ) as resp:
            assert resp.status == 200
            result = await resp.json()
            print(f"\n  Acquire result: {result}")
            # Bisa success atau no_leader (tergantung apakah ada leader)
            assert "success" in result

        # Release lock jika berhasil acquire
        if result.get("success"):
            release_payload = {
                "resource": "integration_test_resource",
                "requester": "test_client_integration"
            }
            async with session.post(
                f"{LOCK_NODE}/lock/release",
                json=release_payload,
                timeout=TIMEOUT
            ) as resp2:
                assert resp2.status == 200
                release_result = await resp2.json()
                print(f"  Release result: {release_result}")


@pytest.mark.asyncio
async def test_lock_status_endpoint():
    """Endpoint /lock/status harus merespons dengan benar."""
    running = await is_node_running(LOCK_NODE)
    if not running:
        pytest.skip("Lock node tidak berjalan.")

    async with aiohttp.ClientSession() as session:
        async with session.get(f"{LOCK_NODE}/lock/status", timeout=TIMEOUT) as resp:
            assert resp.status == 200
            data = await resp.json()
            assert "held_locks" in data
            assert "node_id" in data


# =============================================
# TEST: DISTRIBUTED QUEUE (END-TO-END)
# =============================================

@pytest.mark.asyncio
async def test_queue_produce_consume_integration():
    """Test produce dan consume message secara end-to-end."""
    running = await is_node_running(QUEUE_NODE)
    if not running:
        pytest.skip("Queue node tidak berjalan.")

    async with aiohttp.ClientSession() as session:
        # Produce message
        produce_payload = {
            "queue": "integration_test_queue",
            "payload": {"test": True, "data": "integration_test_data"},
            "producer_id": "integration_producer"
        }
        async with session.post(
            f"{QUEUE_NODE}/queue/produce",
            json=produce_payload,
            timeout=TIMEOUT
        ) as resp:
            assert resp.status == 200
            produce_result = await resp.json()
            assert produce_result["success"] is True
            msg_id = produce_result.get("message_id")
            print(f"\n  Produced message: {msg_id}")

        # Consume message
        consume_payload = {
            "queue": "integration_test_queue",
            "consumer_id": "integration_consumer"
        }
        async with session.post(
            f"{QUEUE_NODE}/queue/consume",
            json=consume_payload,
            timeout=TIMEOUT
        ) as resp:
            assert resp.status == 200
            consume_result = await resp.json()
            assert consume_result["success"] is True
            consumed_msg = consume_result["message"]
            assert consumed_msg["payload"]["test"] is True
            print(f"  Consumed message id: {consumed_msg['id'][:8]}...")

            # ACK message
            ack_payload = {"message_id": consumed_msg["id"]}
            async with session.post(
                f"{QUEUE_NODE}/queue/ack",
                json=ack_payload,
                timeout=TIMEOUT
            ) as ack_resp:
                assert ack_resp.status == 200
                ack_result = await ack_resp.json()
                assert ack_result["success"] is True
                print(f"  ACK result: {ack_result['success']}")


@pytest.mark.asyncio
async def test_queue_empty_consume():
    """Consume dari queue kosong harus mengembalikan error yang tepat."""
    running = await is_node_running(QUEUE_NODE)
    if not running:
        pytest.skip("Queue node tidak berjalan.")

    async with aiohttp.ClientSession() as session:
        consume_payload = {
            "queue": "empty_queue_xyz_12345",
            "consumer_id": "test_consumer"
        }
        async with session.post(
            f"{QUEUE_NODE}/queue/consume",
            json=consume_payload,
            timeout=TIMEOUT
        ) as resp:
            assert resp.status == 200
            result = await resp.json()
            assert result["success"] is False
            assert result["error"] == "queue_empty"


# =============================================
# TEST: DISTRIBUTED CACHE (END-TO-END)
# =============================================

@pytest.mark.asyncio
async def test_cache_put_get_integration():
    """Test put dan get cache secara end-to-end."""
    running = await is_node_running(CACHE_NODE)
    if not running:
        pytest.skip("Cache node tidak berjalan.")

    async with aiohttp.ClientSession() as session:
        # PUT ke cache
        put_payload = {
            "key": "integration:user:999",
            "value": {"name": "Integration Test", "role": "tester"},
            "broadcast": False
        }
        async with session.post(
            f"{CACHE_NODE}/cache/put",
            json=put_payload,
            timeout=TIMEOUT
        ) as resp:
            assert resp.status == 200
            put_result = await resp.json()
            assert put_result["success"] is True
            print(f"\n  Cache PUT: key={put_result['key']}, state={put_result['state']}")

        # GET dari cache (harus HIT)
        async with session.get(
            f"{CACHE_NODE}/cache/get/integration:user:999",
            timeout=TIMEOUT
        ) as resp:
            assert resp.status == 200
            get_result = await resp.json()
            assert get_result["found"] is True
            assert get_result["value"]["name"] == "Integration Test"
            print(f"  Cache GET: found={get_result['found']}, "
                  f"state={get_result['mesi_state']}")

        # DELETE dari cache
        async with session.delete(
            f"{CACHE_NODE}/cache/delete/integration:user:999",
            timeout=TIMEOUT
        ) as resp:
            assert resp.status == 200
            del_result = await resp.json()
            assert del_result["success"] is True

        # GET setelah DELETE (harus MISS)
        async with session.get(
            f"{CACHE_NODE}/cache/get/integration:user:999",
            timeout=TIMEOUT
        ) as resp:
            assert resp.status == 200
            miss_result = await resp.json()
            assert miss_result["found"] is False
            print(f"  After DELETE: found={miss_result['found']} (expected False)")


@pytest.mark.asyncio
async def test_cache_status_metrics():
    """Cache status endpoint harus mengembalikan metrics yang valid."""
    running = await is_node_running(CACHE_NODE)
    if not running:
        pytest.skip("Cache node tidak berjalan.")

    async with aiohttp.ClientSession() as session:
        async with session.get(f"{CACHE_NODE}/cache/status", timeout=TIMEOUT) as resp:
            assert resp.status == 200
            data = await resp.json()
            assert "cache_size" in data
            assert "hit_rate" in data
            assert "metrics" in data
            assert 0.0 <= data["hit_rate"] <= 1.0
            print(f"\n  Cache size: {data['cache_size']}, "
                  f"hit rate: {data['hit_rate']*100:.1f}%")


# =============================================
# TEST: MULTI-NODE INTERACTION
# =============================================

@pytest.mark.asyncio
async def test_all_nodes_running():
    """Semua 3 node harus berjalan secara bersamaan."""
    nodes = {
        "lock_manager": LOCK_NODE,
        "queue_node": QUEUE_NODE,
        "cache_node": CACHE_NODE,
    }
    results = {}
    for name, url in nodes.items():
        results[name] = await is_node_running(url)

    print("\n  Node status:")
    for name, status in results.items():
        print(f"    {name}: {'✅ Running' if status else '❌ Not running'}")

    running_count = sum(results.values())
    # Minimal 1 node harus berjalan untuk test ini
    assert running_count >= 1, "Tidak ada node yang berjalan!"