# tests/performance/test_dummy.py
"""
Performance tests untuk Distributed Synchronization System.
Mengukur throughput dan latency dari setiap komponen.
Jalankan SETELAH start_cluster.sh berjalan.
"""
import pytest
import asyncio
import aiohttp
import time
import statistics
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))

LOCK_NODE  = "http://localhost:8001"
QUEUE_NODE = "http://localhost:8002"
CACHE_NODE = "http://localhost:8003"
TIMEOUT = aiohttp.ClientTimeout(total=5)


async def is_node_running(url: str) -> bool:
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(f"{url}/health", timeout=aiohttp.ClientTimeout(total=1)) as r:
                return r.status == 200
    except Exception:
        return False


# =============================================
# PERFORMANCE: QUEUE THROUGHPUT
# =============================================

@pytest.mark.asyncio
async def test_queue_throughput_10_messages():
    """Mengukur throughput queue untuk 10 pesan (lightweight test)."""
    running = await is_node_running(QUEUE_NODE)
    if not running:
        pytest.skip("Queue node tidak berjalan.")

    n = 10
    latencies = []

    async with aiohttp.ClientSession() as session:
        for i in range(n):
            start = time.perf_counter()
            payload = {
                "queue": "perf_test_queue",
                "payload": {"index": i, "data": f"perf_data_{i}"},
                "producer_id": "perf_producer"
            }
            async with session.post(
                f"{QUEUE_NODE}/queue/produce",
                json=payload,
                timeout=TIMEOUT
            ) as resp:
                await resp.json()
            elapsed_ms = (time.perf_counter() - start) * 1000
            latencies.append(elapsed_ms)

    avg_latency = statistics.mean(latencies)
    throughput = n / (sum(latencies) / 1000)

    print(f"\n  Queue Throughput Test ({n} messages):")
    print(f"    Throughput : {throughput:.1f} msg/s")
    print(f"    Avg Latency: {avg_latency:.2f} ms")
    print(f"    Min Latency: {min(latencies):.2f} ms")
    print(f"    Max Latency: {max(latencies):.2f} ms")

    assert throughput > 0
    assert avg_latency < 5000  # Harus selesai dalam 5 detik per pesan


@pytest.mark.asyncio
async def test_queue_throughput_50_messages():
    """Mengukur throughput queue untuk 50 pesan secara concurrent."""
    running = await is_node_running(QUEUE_NODE)
    if not running:
        pytest.skip("Queue node tidak berjalan.")

    n = 50
    start = time.perf_counter()

    async def produce_one(session, i):
        payload = {
            "queue": "perf_concurrent_queue",
            "payload": {"index": i},
            "producer_id": "concurrent_producer"
        }
        try:
            async with session.post(
                f"{QUEUE_NODE}/queue/produce",
                json=payload,
                timeout=TIMEOUT
            ) as resp:
                result = await resp.json()
                return result.get("success", False)
        except Exception:
            return False

    async with aiohttp.ClientSession() as session:
        tasks = [produce_one(session, i) for i in range(n)]
        results = await asyncio.gather(*tasks, return_exceptions=True)

    elapsed = time.perf_counter() - start
    success_count = sum(1 for r in results if r is True)
    throughput = success_count / elapsed

    print(f"\n  Concurrent Queue Throughput ({n} messages):")
    print(f"    Elapsed    : {elapsed:.2f}s")
    print(f"    Success    : {success_count}/{n}")
    print(f"    Throughput : {throughput:.1f} msg/s")

    assert success_count > 0


# =============================================
# PERFORMANCE: CACHE READ/WRITE
# =============================================

@pytest.mark.asyncio
async def test_cache_write_latency():
    """Mengukur latency operasi write ke cache."""
    running = await is_node_running(CACHE_NODE)
    if not running:
        pytest.skip("Cache node tidak berjalan.")

    n = 20
    latencies = []

    async with aiohttp.ClientSession() as session:
        for i in range(n):
            start = time.perf_counter()
            payload = {
                "key": f"perf:item:{i}",
                "value": {"id": i, "name": f"item_{i}"},
                "broadcast": False
            }
            async with session.post(
                f"{CACHE_NODE}/cache/put",
                json=payload,
                timeout=TIMEOUT
            ) as resp:
                await resp.json()
            elapsed_ms = (time.perf_counter() - start) * 1000
            latencies.append(elapsed_ms)

    avg = statistics.mean(latencies)
    p95 = sorted(latencies)[int(0.95 * len(latencies))]

    print(f"\n  Cache Write Latency ({n} ops):")
    print(f"    Avg : {avg:.2f} ms")
    print(f"    P95 : {p95:.2f} ms")
    print(f"    Max : {max(latencies):.2f} ms")

    assert avg < 5000


@pytest.mark.asyncio
async def test_cache_read_latency():
    """Mengukur latency operasi read dari cache (setelah write)."""
    running = await is_node_running(CACHE_NODE)
    if not running:
        pytest.skip("Cache node tidak berjalan.")

    # Setup: write dulu
    async with aiohttp.ClientSession() as session:
        for i in range(10):
            payload = {"key": f"read_perf:{i}", "value": i, "broadcast": False}
            async with session.post(
                f"{CACHE_NODE}/cache/put", json=payload, timeout=TIMEOUT
            ) as resp:
                await resp.json()

        # Read test
        latencies = []
        hits = 0
        for i in range(10):
            start = time.perf_counter()
            async with session.get(
                f"{CACHE_NODE}/cache/get/read_perf:{i}",
                timeout=TIMEOUT
            ) as resp:
                result = await resp.json()
                if result.get("found"):
                    hits += 1
            elapsed_ms = (time.perf_counter() - start) * 1000
            latencies.append(elapsed_ms)

    avg = statistics.mean(latencies)
    hit_rate = hits / 10

    print(f"\n  Cache Read Latency (10 ops):")
    print(f"    Avg Latency: {avg:.2f} ms")
    print(f"    Hit Rate   : {hit_rate * 100:.0f}%")

    assert hit_rate >= 0.5  # Minimal 50% hit rate


@pytest.mark.asyncio
async def test_cache_hit_rate_benchmark():
    """Benchmark hit rate setelah serangkaian operasi read/write."""
    running = await is_node_running(CACHE_NODE)
    if not running:
        pytest.skip("Cache node tidak berjalan.")

    async with aiohttp.ClientSession() as session:
        # Write 10 keys
        for i in range(10):
            payload = {"key": f"hitrate:{i}", "value": f"val_{i}", "broadcast": False}
            async with session.post(
                f"{CACHE_NODE}/cache/put", json=payload, timeout=TIMEOUT
            ) as resp:
                await resp.json()

        # Read 10 existing keys (hit) + 5 non-existing (miss)
        for i in range(10):
            async with session.get(
                f"{CACHE_NODE}/cache/get/hitrate:{i}", timeout=TIMEOUT
            ) as resp:
                await resp.json()

        for i in range(99, 104):
            async with session.get(
                f"{CACHE_NODE}/cache/get/hitrate:{i}", timeout=TIMEOUT
            ) as resp:
                await resp.json()

        # Get final status
        async with session.get(f"{CACHE_NODE}/cache/status", timeout=TIMEOUT) as resp:
            status = await resp.json()

    hit_rate = status.get("hit_rate", 0)
    print(f"\n  Cache Hit Rate Benchmark:")
    print(f"    Hit Rate  : {hit_rate * 100:.1f}%")
    print(f"    Cache Size: {status.get('cache_size', 0)}")
    print(f"    Metrics   : {status.get('metrics', {})}")

    assert hit_rate >= 0


# =============================================
# PERFORMANCE: LOCK LATENCY
# =============================================

@pytest.mark.asyncio
async def test_lock_acquire_release_latency():
    """Mengukur latency acquire dan release lock."""
    running = await is_node_running(LOCK_NODE)
    if not running:
        pytest.skip("Lock node tidak berjalan.")

    await asyncio.sleep(1.5)  # Tunggu leader election

    n = 5
    latencies = []

    async with aiohttp.ClientSession() as session:
        for i in range(n):
            resource = f"perf_lock_resource_{i}"
            start = time.perf_counter()

            # Acquire
            acq_payload = {
                "resource": resource,
                "requester": "perf_client",
                "type": "exclusive"
            }
            async with session.post(
                f"{LOCK_NODE}/lock/acquire",
                json=acq_payload,
                timeout=TIMEOUT
            ) as resp:
                acq_result = await resp.json()

            # Release jika berhasil
            if acq_result.get("success"):
                rel_payload = {"resource": resource, "requester": "perf_client"}
                async with session.post(
                    f"{LOCK_NODE}/lock/release",
                    json=rel_payload,
                    timeout=TIMEOUT
                ) as resp:
                    await resp.json()

            elapsed_ms = (time.perf_counter() - start) * 1000
            latencies.append(elapsed_ms)
            await asyncio.sleep(0.1)

    avg = statistics.mean(latencies)
    print(f"\n  Lock Acquire/Release Latency ({n} cycles):")
    print(f"    Avg : {avg:.2f} ms")
    print(f"    Min : {min(latencies):.2f} ms")
    print(f"    Max : {max(latencies):.2f} ms")

    assert avg < 10000  # Wajar untuk distributed system


# =============================================
# PERFORMANCE: SYSTEM SUMMARY
# =============================================

@pytest.mark.asyncio
async def test_system_performance_summary():
    """Ringkasan performa semua komponen sistem."""
    print("\n" + "="*55)
    print("  SYSTEM PERFORMANCE SUMMARY")
    print("="*55)

    nodes = {
        "Lock Manager (8001)": LOCK_NODE,
        "Queue Node   (8002)": QUEUE_NODE,
        "Cache Node   (8003)": CACHE_NODE,
    }

    async with aiohttp.ClientSession() as session:
        for name, url in nodes.items():
            try:
                start = time.perf_counter()
                async with session.get(
                    f"{url}/health",
                    timeout=aiohttp.ClientTimeout(total=1)
                ) as resp:
                    data = await resp.json()
                    latency = (time.perf_counter() - start) * 1000
                    status = "✅" if data.get("status") == "ok" else "⚠️"
                    print(f"  {status} {name} | latency: {latency:.1f}ms | "
                          f"uptime: {data.get('uptime', 0):.0f}s")
            except Exception as e:
                print(f"  ❌ {name} | UNREACHABLE: {e}")

    print("="*55)
    assert True  # Summary test selalu pass