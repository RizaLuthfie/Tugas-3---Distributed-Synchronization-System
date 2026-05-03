# Arsitektur Sistem - Distributed Synchronization System

## Overview

Sistem ini mengimplementasikan distributed synchronization dengan tiga komponen utama yang berkomunikasi melalui HTTP/REST API menggunakan Python asyncio dan aiohttp.

## Diagram Arsitektur

```
┌─────────────────────────────────────────────────────────────────┐
│                   DISTRIBUTED SYNC SYSTEM                        │
│                                                                   │
│  ┌──────────────┐   ┌──────────────┐   ┌──────────────────────┐ │
│  │ Lock Manager │   │  Queue Node  │   │     Cache Node       │ │
│  │  (port 8001) │   │  (port 8002) │   │     (port 8003)      │ │
│  │              │   │              │   │                      │ │
│  │ ┌──────────┐ │   │ ┌──────────┐ │   │ ┌──────────────────┐ │ │
│  │ │   Raft   │ │   │ │Consistent│ │   │ │  MESI Protocol   │ │ │
│  │ │Consensus │ │   │ │ Hashing  │ │   │ │  Cache Coherence │ │ │
│  │ └──────────┘ │   │ └──────────┘ │   │ └──────────────────┘ │ │
│  │ ┌──────────┐ │   │ ┌──────────┐ │   │ ┌──────────────────┐ │ │
│  │ │Deadlock  │ │   │ │At-least- │ │   │ │  LRU Eviction    │ │ │
│  │ │Detection │ │   │ │  once    │ │   │ │  (OrderedDict)   │ │ │
│  │ └──────────┘ │   │ └──────────┘ │   │ └──────────────────┘ │ │
│  └──────┬───────┘   └──────┬───────┘   └──────────┬───────────┘ │
│         │                  │                       │             │
│         └──────────────────┴───────────────────────┘             │
│                        HTTP/REST APIs                             │
│                      (aiohttp + asyncio)                          │
│                             │                                     │
│                   ┌─────────┴──────────┐                         │
│                   │  Failure Detector  │                         │
│                   │  (Heartbeat-based) │                         │
│                   └────────────────────┘                         │
└─────────────────────────────────────────────────────────────────┘
```

## Komponen Utama

### 1. Distributed Lock Manager (port 8001)

Menggunakan **Raft Consensus Algorithm** untuk menjamin consistency.

**Alur kerja:**
```
Client → POST /lock/acquire
         ↓
    [Apakah node adalah Leader?]
         ↓ Ya                    ↓ Tidak
    Replicate ke majority    Redirect ke Leader
         ↓
    Commit ke state machine
         ↓
    Return success/failure
```

**Raft States:**
```
FOLLOWER ──(timeout)──→ CANDIDATE ──(majority votes)──→ LEADER
   ↑                        │                              │
   └────────────────────────┘ (higher term discovered)     │
   └──────────────────────────────────────────────────────┘
```

### 2. Distributed Queue (port 8002)

Menggunakan **Consistent Hashing** untuk distribusi partisi.

**Consistent Hash Ring:**
```
         node_1:8001
              │
    node_3 ───┼─── node_2
              │
         (150 vnodes each)
```

**Message Lifecycle:**
```
Producer → /queue/produce
           ↓
    [Hash(queue_name) → Target Node]
           ↓
    Store in deque
           ↓
Consumer → /queue/consume
           ↓
    Message in-flight (tracked)
           ↓
Consumer → /queue/ack
           ↓
    Remove from in-flight
    (if no ACK dalam 30s → redeliver)
    (if 3x failed → dead letter queue)
```

### 3. Distributed Cache dengan MESI (port 8003)

**MESI State Transitions:**
```
         INVALID
        ↗       ↖
   read/miss   invalidate
      ↗             ↖
EXCLUSIVE ←→ SHARED
      ↘
    write
      ↘
   MODIFIED
```

- **M (Modified)**: Data dirty, hanya di node ini, broadcast invalidation ke semua
- **E (Exclusive)**: Data clean, hanya di node ini
- **S (Shared)**: Data clean, mungkin ada di node lain
- **I (Invalid)**: Data tidak valid, harus di-fetch ulang

### 4. Failure Detector

Menggunakan **heartbeat-based detection** dengan threshold:
- Missed 1-2 heartbeats → `SUSPECTED`
- Missed 3+ heartbeats → `ALIVE` check tiap 1 detik
- Missed 5+ heartbeats → `FAILED`, trigger callback

## Komunikasi Antar Node

```
Node A ──POST /raft/append──→ Node B (AppendEntries RPC)
Node A ←──JSON response──── Node B

Node A ──POST /raft/vote───→ Node B (RequestVote RPC)
Node A ←──JSON response──── Node B

Node A ──POST /cache/invalidate──→ Node B (MESI Protocol)
Node A ──POST /queue/internal/push──→ Node B (Queue routing)
```

## Stack Teknologi

| Layer | Teknologi | Fungsi |
|---|---|---|
| Language | Python 3.8+ | Core implementation |
| HTTP | aiohttp | Async HTTP server & client |
| Async | asyncio | Non-blocking I/O |
| Container | Docker | Node isolation |
| Orchestration | Docker Compose | Multi-node management |
| Testing | pytest + pytest-asyncio | Unit & integration tests |

## Skalabilitas

Sistem dirancang untuk scale horizontal:
- Raft: optimal 3, 5, atau 7 nodes (odd number untuk majority)
- Queue: consistent hashing otomatis rebalance saat node bertambah/berkurang
- Cache: broadcast invalidation ke semua peers

## Fault Tolerance

| Skenario | Penanganan |
|---|---|
| Leader crash | Raft election timeout → elect new leader |
| Follower crash | Heartbeat failure → mark as FAILED, sistem tetap jalan |
| Network partition | Minority partition tidak bisa commit (Raft majority rule) |
| Queue node down | Fallback ke local storage, consistent hashing skip node mati |
| Cache node down | Stale data tetap available, invalidation gagal diabaikan |