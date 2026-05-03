# demo.py
"""
Demo script showing all features of the distributed system.
Run this AFTER starting 3 nodes with start_cluster.sh
"""
import asyncio
import aiohttp
import json
import time
import logging

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [DEMO] %(message)s")
logger = logging.getLogger(__name__)

LOCK_NODE = "http://localhost:8001"
QUEUE_NODE = "http://localhost:8002"
CACHE_NODE = "http://localhost:8003"


async def demo_distributed_lock():
    print("\n" + "="*60)
    print("  DEMO 1: DISTRIBUTED LOCK MANAGER (Raft Consensus)")
    print("="*60)

    async with aiohttp.ClientSession() as session:
        # Check Raft status
        print("\n[1] Checking Raft cluster status...")
        async with session.get(f"{LOCK_NODE}/raft/status") as resp:
            status = await resp.json()
            print(f"    Node state: {status.get('state')}")
            print(f"    Term: {status.get('term')}")
            print(f"    Leader: {status.get('leader_id')}")

        # Acquire exclusive lock
        print("\n[2] Acquiring EXCLUSIVE lock on 'database_resource'...")
        payload = {"resource": "database_resource", "requester": "client_A", "type": "exclusive"}
        async with session.post(f"{LOCK_NODE}/lock/acquire", json=payload) as resp:
            result = await resp.json()
            print(f"    Result: {json.dumps(result, indent=4)}")

        # Try to acquire same lock from another client
        print("\n[3] Client B trying to acquire the SAME lock (should queue/fail)...")
        payload2 = {"resource": "database_resource", "requester": "client_B", "type": "exclusive"}
        async with session.post(f"{LOCK_NODE}/lock/acquire", json=payload2) as resp:
            result2 = await resp.json()
            print(f"    Result: {json.dumps(result2, indent=4)}")

        # Check lock status
        print("\n[4] Current lock status...")
        async with session.get(f"{LOCK_NODE}/lock/status") as resp:
            lock_status = await resp.json()
            print(f"    Held locks: {json.dumps(lock_status.get('held_locks'), indent=4)}")

        # Release lock
        print("\n[5] Client A releasing the lock...")
        release_payload = {"resource": "database_resource", "requester": "client_A"}
        async with session.post(f"{LOCK_NODE}/lock/release", json=release_payload) as resp:
            release_result = await resp.json()
            print(f"    Result: {json.dumps(release_result, indent=4)}")

        # Acquire shared locks
        print("\n[6] Multiple clients acquiring SHARED locks...")
        for client in ["client_C", "client_D"]:
            shared_payload = {"resource": "read_resource", "requester": client, "type": "shared"}
            async with session.post(f"{LOCK_NODE}/lock/acquire", json=shared_payload) as resp:
                r = await resp.json()
                print(f"    {client}: {r.get('success')}")


async def demo_distributed_queue():
    print("\n" + "="*60)
    print("  DEMO 2: DISTRIBUTED QUEUE (Consistent Hashing)")
    print("="*60)

    async with aiohttp.ClientSession() as session:
        # Produce messages
        print("\n[1] Producing messages to queue...")
        for i in range(5):
            payload = {
                "queue": "task_queue",
                "payload": {"task_id": i, "data": f"process_item_{i}", "priority": i % 3},
                "producer_id": "producer_1"
            }
            async with session.post(f"{QUEUE_NODE}/queue/produce", json=payload) as resp:
                result = await resp.json()
                print(f"    Message {i}: id={result.get('message_id', 'N/A')[:8]}...")

        # Check queue status
        print("\n[2] Queue status after producing...")
        async with session.get(f"{QUEUE_NODE}/queue/status") as resp:
            status = await resp.json()
            print(f"    Queue sizes: {status.get('queues')}")
            print(f"    In-flight: {status.get('in_flight')}")

        # Consume messages
        print("\n[3] Consuming messages (at-least-once delivery)...")
        consumed_ids = []
        for _ in range(3):
            payload = {"queue": "task_queue", "consumer_id": "consumer_1"}
            async with session.post(f"{QUEUE_NODE}/queue/consume", json=payload) as resp:
                result = await resp.json()
                if result.get("success"):
                    msg = result["message"]
                    consumed_ids.append(msg["id"])
                    print(f"    Got: task_id={msg['payload'].get('task_id')}, "
                          f"id={msg['id'][:8]}...")

        # Acknowledge messages
        print("\n[4] Acknowledging consumed messages...")
        for msg_id in consumed_ids:
            ack_payload = {"message_id": msg_id}
            async with session.post(f"{QUEUE_NODE}/queue/ack", json=ack_payload) as resp:
                r = await resp.json()
                print(f"    ACK {msg_id[:8]}: {r.get('success')}")

        # Show metrics
        async with session.get(f"{QUEUE_NODE}/queue/status") as resp:
            final = await resp.json()
            print(f"\n[5] Final metrics: {json.dumps(final.get('metrics'), indent=4)}")


async def demo_cache_coherence():
    print("\n" + "="*60)
    print("  DEMO 3: DISTRIBUTED CACHE COHERENCE (MESI Protocol)")
    print("="*60)

    async with aiohttp.ClientSession() as session:
        # Write to cache
        print("\n[1] Writing 'user:1001' to cache node...")
        payload = {"key": "user:1001", "value": {"name": "Alice", "role": "admin"}, "broadcast": True}
        async with session.post(f"{CACHE_NODE}/cache/put", json=payload) as resp:
            result = await resp.json()
            print(f"    Write result: {json.dumps(result, indent=4)}")

        # Read from cache (cache hit)
        print("\n[2] Reading 'user:1001' from cache (should be HIT)...")
        async with session.get(f"{CACHE_NODE}/cache/get/user:1001") as resp:
            result = await resp.json()
            print(f"    Cache hit: {result.get('found')}")
            print(f"    Value: {result.get('value')}")
            print(f"    MESI State: {result.get('mesi_state')}")

        # Cache miss
        print("\n[3] Reading non-existent key (should be MISS)...")
        async with session.get(f"{CACHE_NODE}/cache/get/user:9999") as resp:
            result = await resp.json()
            print(f"    Cache hit: {result.get('found')} (expected False)")

        # Multiple writes to show MESI invalidation
        print("\n[4] Writing multiple keys to demonstrate LRU eviction preparation...")
        for i in range(5):
            kv_payload = {"key": f"product:{i}", "value": {"id": i, "name": f"Product {i}"}}
            async with session.post(f"{CACHE_NODE}/cache/put", json=kv_payload) as resp:
                pass
        print("    Written 5 product entries")

        # Cache status
        print("\n[5] Cache status and hit rate...")
        async with session.get(f"{CACHE_NODE}/cache/status") as resp:
            status = await resp.json()
            print(f"    Cache size: {status.get('cache_size')}")
            print(f"    Hit rate: {status.get('hit_rate') * 100:.1f}%")
            print(f"    Metrics: {json.dumps(status.get('metrics'), indent=4)}")

        # Test invalidation
        print("\n[6] Testing MESI cache invalidation on delete...")
        async with session.delete(f"{CACHE_NODE}/cache/delete/user:1001") as resp:
            result = await resp.json()
            print(f"    Delete result: {result}")
        async with session.get(f"{CACHE_NODE}/cache/get/user:1001") as resp:
            result = await resp.json()
            print(f"    After delete, cache hit: {result.get('found')} (expected False)")


async def demo_failure_detection():
    print("\n" + "="*60)
    print("  DEMO 4: NODE HEALTH & FAILURE DETECTION")
    print("="*60)

    async with aiohttp.ClientSession() as session:
        nodes = [
            ("Lock Manager (node_1)", f"{LOCK_NODE}/health"),
            ("Queue Node (node_2)", f"{QUEUE_NODE}/health"),
            ("Cache Node (node_3)", f"{CACHE_NODE}/health"),
        ]

        print("\n[1] Checking health of all nodes...")
        for name, url in nodes:
            try:
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=3)) as resp:
                    data = await resp.json()
                    print(f"    {name}: [OK] {data.get('status')} (uptime: {data.get('uptime', 0):.1f}s)")
            except Exception:
                print(f"    {name}: [FAILED] UNREACHABLE")

        print("\n[2] Checking Raft cluster info...")
        try:
            async with session.get(f"{LOCK_NODE}/status") as resp:
                info = await resp.json()
                print(f"    Node ID: {info.get('node_id')}")
                print(f"    Raft State: {info.get('state')}")
                print(f"    Log entries: {info.get('log_length')}")
        except Exception as e:
            print(f"    Could not reach lock manager: {e}")


async def run_performance_benchmark():
    print("\n" + "="*60)
    print("  PERFORMANCE BENCHMARK")
    print("="*60)

    async with aiohttp.ClientSession() as session:
        # Queue throughput
        print("\n[1] Queue throughput test (100 messages)...")
        start = time.time()
        tasks = []
        for i in range(100):
            payload = {"queue": "bench_queue", "payload": {"n": i}, "producer_id": "bench"}
            tasks.append(session.post(f"{QUEUE_NODE}/queue/produce", json=payload))

        results = await asyncio.gather(*tasks, return_exceptions=True)
        elapsed = time.time() - start
        success = sum(1 for r in results if not isinstance(r, Exception))
        print(f"    100 messages in {elapsed:.2f}s = {100/elapsed:.1f} msg/s")
        print(f"    Successful: {success}/100")

        # Cache throughput
        print("\n[2] Cache read/write throughput (100 ops)...")
        start = time.time()
        write_tasks = []
        for i in range(50):
            write_tasks.append(
                session.post(f"{CACHE_NODE}/cache/put",
                             json={"key": f"bench:{i}", "value": i, "broadcast": False})
            )
        await asyncio.gather(*write_tasks, return_exceptions=True)

        read_tasks = []
        for i in range(50):
            read_tasks.append(session.get(f"{CACHE_NODE}/cache/get/bench:{i}"))
        await asyncio.gather(*read_tasks, return_exceptions=True)

        elapsed = time.time() - start
        print(f"    100 cache ops in {elapsed:.2f}s = {100/elapsed:.1f} ops/s")

        # Lock throughput
        print("\n[3] Lock acquire/release cycle (10 cycles)...")
        start = time.time()
        for i in range(10):
            acq = {"resource": f"bench_res_{i}", "requester": "bench_client", "type": "exclusive"}
            async with session.post(f"{LOCK_NODE}/lock/acquire", json=acq) as r:
                res = await r.json()
            if res.get("success"):
                rel = {"resource": f"bench_res_{i}", "requester": "bench_client"}
                async with session.post(f"{LOCK_NODE}/lock/release", json=rel):
                    pass
        elapsed = time.time() - start
        print(f"    10 lock cycles in {elapsed:.2f}s = {10/elapsed:.1f} cycles/s")


async def main():
    print("\n" + "*"*60)
    print("  DISTRIBUTED SYNCHRONIZATION SYSTEM - LIVE DEMO")
    print("*"*60)
    print("\nMake sure all 3 nodes are running before proceeding.")
    print("Run: ./start_cluster.sh in another terminal\n")

    await asyncio.sleep(1)

    try:
        await demo_distributed_lock()
        await asyncio.sleep(0.5)
        await demo_distributed_queue()
        await asyncio.sleep(0.5)
        await demo_cache_coherence()
        await asyncio.sleep(0.5)
        await demo_failure_detection()
        await asyncio.sleep(0.5)
        await run_performance_benchmark()

        print("\n" + "*"*60)
        print("  [SUCCESS] ALL DEMOS COMPLETED SUCCESSFULLY!")
        print("*"*60 + "\n")

    except aiohttp.ClientConnectorError as e:
        print(f"\n[ERROR] Cannot connect to nodes: {e}")
        print("Make sure to run ./start_cluster.sh first!")


if __name__ == "__main__":
    asyncio.run(main())