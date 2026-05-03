# benchmarks/load_test_scenarios.py
"""
Load Test Scenarios untuk Distributed Synchronization System.
Menggunakan asyncio untuk simulasi concurrent load.

Cara menjalankan:
    python benchmarks/load_test_scenarios.py

Pastikan cluster sudah berjalan dulu:
    ./start_cluster.sh
"""
import asyncio
import aiohttp
import time
import statistics
import json
from dataclasses import dataclass, field
from typing import List, Dict
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

LOCK_NODE  = "http://localhost:8001"
QUEUE_NODE = "http://localhost:8002"
CACHE_NODE = "http://localhost:8003"


@dataclass
class BenchmarkResult:
    name: str
    total_ops: int
    success_count: int
    failed_count: int
    elapsed_seconds: float
    latencies_ms: List[float] = field(default_factory=list)

    @property
    def throughput(self) -> float:
        return self.success_count / self.elapsed_seconds if self.elapsed_seconds > 0 else 0

    @property
    def avg_latency(self) -> float:
        return statistics.mean(self.latencies_ms) if self.latencies_ms else 0

    @property
    def p95_latency(self) -> float:
        if not self.latencies_ms:
            return 0
        sorted_l = sorted(self.latencies_ms)
        return sorted_l[int(0.95 * len(sorted_l))]

    @property
    def p99_latency(self) -> float:
        if not self.latencies_ms:
            return 0
        sorted_l = sorted(self.latencies_ms)
        return sorted_l[int(0.99 * len(sorted_l))]

    def print_report(self):
        print(f"\n{'─'*50}")
        print(f"  Benchmark: {self.name}")
        print(f"{'─'*50}")
        print(f"  Total Ops   : {self.total_ops}")
        print(f"  Success     : {self.success_count}")
        print(f"  Failed      : {self.failed_count}")
        print(f"  Elapsed     : {self.elapsed_seconds:.2f}s")
        print(f"  Throughput  : {self.throughput:.1f} ops/s")
        if self.latencies_ms:
            print(f"  Avg Latency : {self.avg_latency:.2f} ms")
            print(f"  P95 Latency : {self.p95_latency:.2f} ms")
            print(f"  P99 Latency : {self.p99_latency:.2f} ms")
            print(f"  Min Latency : {min(self.latencies_ms):.2f} ms")
            print(f"  Max Latency : {max(self.latencies_ms):.2f} ms")


# =============================================
# SCENARIO 1: Queue Throughput
# =============================================

async def bench_queue_produce(n: int = 100) -> BenchmarkResult:
    """Benchmark: Produce N messages ke queue."""
    latencies = []
    success = 0
    failed = 0

    print(f"\n[Benchmark] Queue Produce - {n} messages...")

    start_total = time.perf_counter()
    async with aiohttp.ClientSession() as session:
        for i in range(n):
            t0 = time.perf_counter()
            try:
                payload = {
                    "queue": "bench_main_queue",
                    "payload": {"seq": i, "data": f"bench_payload_{i}" * 2},
                    "producer_id": "bench_producer"
                }
                async with session.post(
                    f"{QUEUE_NODE}/queue/produce",
                    json=payload,
                    timeout=aiohttp.ClientTimeout(total=2)
                ) as resp:
                    result = await resp.json()
                    if result.get("success"):
                        success += 1
                    else:
                        failed += 1
            except Exception:
                failed += 1
            latencies.append((time.perf_counter() - t0) * 1000)

    elapsed = time.perf_counter() - start_total
    return BenchmarkResult(
        name=f"Queue Produce ({n} msgs)",
        total_ops=n,
        success_count=success,
        failed_count=failed,
        elapsed_seconds=elapsed,
        latencies_ms=latencies
    )


async def bench_queue_concurrent(n: int = 50) -> BenchmarkResult:
    """Benchmark: Produce N messages secara concurrent (parallel)."""
    print(f"\n[Benchmark] Queue Concurrent Produce - {n} messages...")
    latencies = []
    results_list = []

    async def produce_one(session, i):
        t0 = time.perf_counter()
        try:
            payload = {
                "queue": "bench_concurrent_queue",
                "payload": {"seq": i},
                "producer_id": f"producer_{i % 5}"
            }
            async with session.post(
                f"{QUEUE_NODE}/queue/produce",
                json=payload,
                timeout=aiohttp.ClientTimeout(total=2)
            ) as resp:
                result = await resp.json()
                elapsed = (time.perf_counter() - t0) * 1000
                return result.get("success", False), elapsed
        except Exception:
            return False, (time.perf_counter() - t0) * 1000

    start_total = time.perf_counter()
    async with aiohttp.ClientSession() as session:
        tasks = [produce_one(session, i) for i in range(n)]
        results_list = await asyncio.gather(*tasks)

    elapsed = time.perf_counter() - start_total
    success = sum(1 for r, _ in results_list if r)
    failed = n - success
    latencies = [lat for _, lat in results_list]

    return BenchmarkResult(
        name=f"Queue Concurrent Produce ({n} msgs)",
        total_ops=n,
        success_count=success,
        failed_count=failed,
        elapsed_seconds=elapsed,
        latencies_ms=latencies
    )


# =============================================
# SCENARIO 2: Cache Read/Write
# =============================================

async def bench_cache_write(n: int = 100) -> BenchmarkResult:
    """Benchmark: Write N keys ke cache."""
    print(f"\n[Benchmark] Cache Write - {n} ops...")
    latencies = []
    success = 0
    failed = 0

    start_total = time.perf_counter()
    async with aiohttp.ClientSession() as session:
        for i in range(n):
            t0 = time.perf_counter()
            try:
                payload = {
                    "key": f"bench:key:{i}",
                    "value": {"id": i, "data": f"value_{i}"},
                    "broadcast": False
                }
                async with session.post(
                    f"{CACHE_NODE}/cache/put",
                    json=payload,
                    timeout=aiohttp.ClientTimeout(total=2)
                ) as resp:
                    result = await resp.json()
                    if result.get("success"):
                        success += 1
                    else:
                        failed += 1
            except Exception:
                failed += 1
            latencies.append((time.perf_counter() - t0) * 1000)

    elapsed = time.perf_counter() - start_total
    return BenchmarkResult(
        name=f"Cache Write ({n} ops)",
        total_ops=n,
        success_count=success,
        failed_count=failed,
        elapsed_seconds=elapsed,
        latencies_ms=latencies
    )


async def bench_cache_read(n: int = 100) -> BenchmarkResult:
    """Benchmark: Read N keys dari cache (setelah write)."""
    print(f"\n[Benchmark] Cache Read - {n} ops...")
    latencies = []
    hits = 0
    misses = 0

    # Pre-populate cache
    async with aiohttp.ClientSession() as session:
        for i in range(n):
            payload = {"key": f"read_bench:{i}", "value": i, "broadcast": False}
            async with session.post(
                f"{CACHE_NODE}/cache/put",
                json=payload,
                timeout=aiohttp.ClientTimeout(total=2)
            ) as resp:
                await resp.json()

        # Read benchmark
        start_total = time.perf_counter()
        for i in range(n):
            t0 = time.perf_counter()
            try:
                async with session.get(
                    f"{CACHE_NODE}/cache/get/read_bench:{i}",
                    timeout=aiohttp.ClientTimeout(total=2)
                ) as resp:
                    result = await resp.json()
                    if result.get("found"):
                        hits += 1
                    else:
                        misses += 1
            except Exception:
                misses += 1
            latencies.append((time.perf_counter() - t0) * 1000)

    elapsed = time.perf_counter() - start_total
    print(f"    Hit Rate: {hits/n*100:.1f}% ({hits} hits, {misses} misses)")

    return BenchmarkResult(
        name=f"Cache Read ({n} ops)",
        total_ops=n,
        success_count=hits,
        failed_count=misses,
        elapsed_seconds=elapsed,
        latencies_ms=latencies
    )


# =============================================
# SCENARIO 3: Lock Acquire/Release
# =============================================

async def bench_lock_cycles(n: int = 20) -> BenchmarkResult:
    """Benchmark: N siklus acquire+release lock."""
    print(f"\n[Benchmark] Lock Acquire/Release - {n} cycles...")

    # Tunggu leader election
    await asyncio.sleep(2)

    latencies = []
    success = 0
    failed = 0

    start_total = time.perf_counter()
    async with aiohttp.ClientSession() as session:
        for i in range(n):
            t0 = time.perf_counter()
            resource = f"bench_resource_{i}"
            try:
                # Acquire
                acq = {"resource": resource, "requester": "bench_client", "type": "exclusive"}
                async with session.post(
                    f"{LOCK_NODE}/lock/acquire",
                    json=acq,
                    timeout=aiohttp.ClientTimeout(total=3)
                ) as resp:
                    acq_result = await resp.json()

                if acq_result.get("success"):
                    # Release
                    rel = {"resource": resource, "requester": "bench_client"}
                    async with session.post(
                        f"{LOCK_NODE}/lock/release",
                        json=rel,
                        timeout=aiohttp.ClientTimeout(total=3)
                    ) as resp:
                        await resp.json()
                    success += 1
                else:
                    failed += 1
            except Exception:
                failed += 1
            latencies.append((time.perf_counter() - t0) * 1000)
            await asyncio.sleep(0.05)

    elapsed = time.perf_counter() - start_total
    return BenchmarkResult(
        name=f"Lock Acquire/Release ({n} cycles)",
        total_ops=n,
        success_count=success,
        failed_count=failed,
        elapsed_seconds=elapsed,
        latencies_ms=latencies
    )


# =============================================
# SCENARIO 4: Single vs Distributed Comparison
# =============================================

async def bench_single_vs_distributed():
    """Perbandingan single-node vs distributed throughput."""
    print("\n[Benchmark] Single vs Distributed Comparison...")

    # Single node: hanya tulis ke 1 node tanpa broadcast
    single_latencies = []
    async with aiohttp.ClientSession() as session:
        for i in range(30):
            t0 = time.perf_counter()
            payload = {"key": f"single:{i}", "value": i, "broadcast": False}
            try:
                async with session.post(
                    f"{CACHE_NODE}/cache/put",
                    json=payload,
                    timeout=aiohttp.ClientTimeout(total=2)
                ) as resp:
                    await resp.json()
            except Exception:
                pass
            single_latencies.append((time.perf_counter() - t0) * 1000)

        # Distributed: tulis dengan broadcast invalidation ke semua node
        dist_latencies = []
        for i in range(30):
            t0 = time.perf_counter()
            payload = {"key": f"dist:{i}", "value": i, "broadcast": True}
            try:
                async with session.post(
                    f"{CACHE_NODE}/cache/put",
                    json=payload,
                    timeout=aiohttp.ClientTimeout(total=2)
                ) as resp:
                    await resp.json()
            except Exception:
                pass
            dist_latencies.append((time.perf_counter() - t0) * 1000)

    single_avg = statistics.mean(single_latencies) if single_latencies else 0
    dist_avg = statistics.mean(dist_latencies) if dist_latencies else 0
    overhead = dist_avg - single_avg

    print(f"\n  Single-Node  avg latency: {single_avg:.2f} ms")
    print(f"  Distributed  avg latency: {dist_avg:.2f} ms")
    print(f"  Distribution overhead   : {overhead:.2f} ms")
    print(f"  (Overhead = cost of MESI broadcast invalidation)")


# =============================================
# MAIN RUNNER
# =============================================

async def main():
    print("\n" + "🔥 "*18)
    print("  DISTRIBUTED SYNC SYSTEM - LOAD TEST SCENARIOS")
    print("🔥 "*18)
    print("\nPastikan cluster berjalan: ./start_cluster.sh\n")

    all_results = []

    try:
        # Scenario 1: Queue
        r1 = await bench_queue_produce(n=50)
        r1.print_report()
        all_results.append(r1)

        r2 = await bench_queue_concurrent(n=30)
        r2.print_report()
        all_results.append(r2)

        # Scenario 2: Cache
        r3 = await bench_cache_write(n=50)
        r3.print_report()
        all_results.append(r3)

        r4 = await bench_cache_read(n=50)
        r4.print_report()
        all_results.append(r4)

        # Scenario 3: Lock
        r5 = await bench_lock_cycles(n=10)
        r5.print_report()
        all_results.append(r5)

        # Scenario 4: Comparison
        await bench_single_vs_distributed()

    except aiohttp.ClientConnectorError:
        print("\n❌ Tidak bisa konek ke node!")
        print("   Jalankan: ./start_cluster.sh\n")
        return

    # Final Summary
    print("\n\n" + "="*55)
    print("  FINAL PERFORMANCE SUMMARY")
    print("="*55)
    print(f"  {'Benchmark':<35} {'Throughput':>10} {'Avg Lat':>10}")
    print(f"  {'-'*35} {'-'*10} {'-'*10}")
    for r in all_results:
        print(f"  {r.name:<35} {r.throughput:>9.1f}/s {r.avg_latency:>9.1f}ms")
    print("="*55)

    # Save JSON report
    report = {
        "timestamp": time.time(),
        "results": [
            {
                "name": r.name,
                "throughput_ops_per_sec": round(r.throughput, 2),
                "avg_latency_ms": round(r.avg_latency, 2),
                "p95_latency_ms": round(r.p95_latency, 2),
                "p99_latency_ms": round(r.p99_latency, 2),
                "success_rate": round(r.success_count / r.total_ops * 100, 1)
                if r.total_ops > 0 else 0
            }
            for r in all_results
        ]
    }

    report_path = "benchmarks/benchmark_results.json"
    with open(report_path, "w") as f:
        json.dump(report, f, indent=2)
    print(f"\n  📊 Results saved to: {report_path}")


if __name__ == "__main__":
    asyncio.run(main())