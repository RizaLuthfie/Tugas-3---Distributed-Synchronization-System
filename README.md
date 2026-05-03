# Distributed Synchronization System

**Mata Kuliah:** Sistem Paralel dan Terdistribusi
**Kelas:** B  
**Tugas:** Tugas 3 - Implementasi Distributed Synchronization System   
**NIM:** 11231088  
**Nama:** Riza Luthfie Rusmana  

---

## Deskripsi Sistem

Sistem sinkronisasi terdistribusi yang mengimplementasikan tiga komponen utama:
- **Distributed Lock Manager** menggunakan algoritma Raft Consensus
- **Distributed Queue** menggunakan Consistent Hashing
- **Distributed Cache** menggunakan protokol MESI

---

## Arsitektur Sistem
┌─────────────────────────────────────────────────────────────┐
│                  Distributed Sync System                     │
├─────────────────┬──────────────────┬────────────────────────┤
│  Lock Manager   │   Queue Node     │      Cache Node        │
│  (port 8001)    │   (port 8002)    │      (port 8003)       │
│                 │                  │                        │
│ Raft Consensus  │ Consistent       │  MESI Cache            │
│ + Distributed   │ Hashing +        │  Coherence Protocol    │
│ Lock (mutex)    │ At-least-once    │  + LRU Eviction        │
│ + Deadlock      │ Delivery         │  + Invalidation        │
│ Detection       │ + Dead Letter Q  │  Broadcast             │
└─────────────────┴──────────────────┴────────────────────────┘
│                 │                    │
└─────────────────┴────────────────────┘
HTTP/REST APIs
(aiohttp + asyncio)
│
┌─────────┴──────────┐
│  Failure Detector  │
│  (Heartbeat-based) │
└────────────────────┘

---

## Algoritma yang Digunakan

| Komponen | Algoritma | Referensi |
|---|---|---|
| Distributed Lock | Raft Consensus (Leader Election + Log Replication) | Ongaro & Ousterhout, 2014 |
| Distributed Queue | Consistent Hashing dengan Virtual Nodes | Kleppmann, 2017 |
| Cache Coherence | MESI Protocol (Modified/Exclusive/Shared/Invalid) | Tanenbaum & Van Steen |
| Cache Eviction | LRU (Least Recently Used) dengan OrderedDict | - |
| Failure Detection | Heartbeat-based Phi Accrual | - |
| Deadlock Detection | DFS Cycle Detection pada Wait-for Graph | - |

---

## Struktur Project
distributed-sync-system/
├── src/
│   ├── init.py
│   ├── nodes/
│   │   ├── init.py
│   │   ├── base_node.py          # Abstract base class untuk semua node
│   │   ├── lock_manager.py       # Distributed Lock Manager
│   │   ├── queue_node.py         # Distributed Queue dengan Consistent Hashing
│   │   └── cache_node.py         # Cache Node dengan MESI Protocol
│   ├── consensus/
│   │   ├── init.py
│   │   └── raft.py               # Implementasi Raft Consensus Algorithm
│   ├── communication/
│   │   ├── init.py
│   │   ├── message_passing.py    # Async message bus antar node
│   │   └── failure_detector.py   # Node failure detection via heartbeat
│   └── utils/
│       ├── init.py
│       ├── config.py             # Konfigurasi sistem
│       └── metrics.py            # Performance metrics collector
├── tests/
│   ├── integration/
│   │   └── test_raft.py          # Integration test Raft
│   ├── performance/
│   │   └── test_dummy.py         # Performance load test
│   └── unit/
│       ├── test_raft.py          # Unit test Raft consensus
│       ├── test_cache.py         # Unit test LRU cache dan MESI
│       └── test_queue.py         # Unit test consistent hashing
├── docker/
│   ├── Dockerfile.node           # Docker image untuk node
│   └── docker-compose.yml        # Orchestration 3 node
├── docs/
│   ├── architecture.md           # Dokumentasi arsitektur
│   ├── api_spec.yaml             # OpenAPI specification
│   └── deployment_guide.md       # Panduan deployment
├── benchmarks/
│   └── load_test_scenarios.py    # Performance benchmarking
├── logs/                         # Log output dari setiap node
├── run_node.py                   # Entry point menjalankan node
├── demo.py                       # Script demo semua fitur
├── start_cluster.sh              # Script start 3 node sekaligus
├── stop_cluster.sh               # Script stop semua node
├── requirements.txt
├── .env.example
└── README.md

---

## Cara Menjalankan

### Prasyarat

```bash
# Python 3.8+
python --version

# Install dependencies
pip install -r requirements.txt
```

### Method 1: Tanpa Docker (Recommended untuk Demo)

**Step 1 — Buat folder logs**
```bash
mkdir -p logs
```

**Step 2 — Jalankan cluster (3 node sekaligus)**
```bash
# Linux/Mac
chmod +x start_cluster.sh
./start_cluster.sh

# Windows (jalankan manual di 3 terminal terpisah)
python run_node.py --type lock --id node_1 --port 8001
python run_node.py --type queue --id node_2 --port 8002 --peers localhost:8001,localhost:8003
python run_node.py --type cache --id node_3 --port 8003 --peers localhost:8001,localhost:8002
```

**Step 3 — Tunggu 3 detik, lalu jalankan demo**
```bash
python demo.py
```

**Step 4 — Stop cluster**
```bash
# Linux/Mac
./stop_cluster.sh

# Windows
# Tekan Ctrl + C di masing-masing dari 3 terminal node yang sedang berjalan

### Method 2: Docker Compose

```bash
cd docker
docker-compose up --build
```

### Menjalankan Tests

```bash
pip install pytest pytest-asyncio
pytest tests/ -v
```

---

## API Endpoints

### Lock Manager Node — `http://localhost:8001`

| Method | Endpoint | Deskripsi | Body |
|--------|----------|-----------|------|
| POST | `/lock/acquire` | Acquire distributed lock | `{"resource": "name", "requester": "id", "type": "exclusive"}` |
| POST | `/lock/release` | Release distributed lock | `{"resource": "name", "requester": "id"}` |
| GET | `/lock/status` | Lihat semua held locks | - |
| GET | `/raft/status` | Status Raft consensus | - |
| GET | `/health` | Health check | - |

### Queue Node — `http://localhost:8002`

| Method | Endpoint | Deskripsi | Body |
|--------|----------|-----------|------|
| POST | `/queue/produce` | Publish message ke queue | `{"queue": "name", "payload": {}, "producer_id": "id"}` |
| POST | `/queue/consume` | Consume message dari queue | `{"queue": "name", "consumer_id": "id"}` |
| POST | `/queue/ack` | Acknowledge message | `{"message_id": "uuid"}` |
| GET | `/queue/status` | Status dan metrics queue | - |

### Cache Node — `http://localhost:8003`

| Method | Endpoint | Deskripsi | Body |
|--------|----------|-----------|------|
| GET | `/cache/get/{key}` | Get nilai dari cache | - |
| POST | `/cache/put` | Set nilai ke cache | `{"key": "k", "value": "v", "broadcast": true}` |
| DELETE | `/cache/delete/{key}` | Hapus key dan broadcast invalidasi | - |
| GET | `/cache/status` | Cache metrics dan hit rate | - |

---

## Contoh Penggunaan API (cURL)

```bash
# Acquire lock
curl -X POST http://localhost:8001/lock/acquire \
  -H "Content-Type: application/json" \
  -d '{"resource": "database", "requester": "client_A", "type": "exclusive"}'

# Produce message
curl -X POST http://localhost:8002/queue/produce \
  -H "Content-Type: application/json" \
  -d '{"queue": "tasks", "payload": {"job": "process_data"}, "producer_id": "worker_1"}'

# Put cache
curl -X POST http://localhost:8003/cache/put \
  -H "Content-Type: application/json" \
  -d '{"key": "user:1", "value": {"name": "Alice"}, "broadcast": true}'

# Get cache
curl http://localhost:8003/cache/get/user:1
```

---

## Fitur yang Diimplementasikan

### Core Requirements 

**A. Distributed Lock Manager**
- [x] Implementasi Raft Consensus Algorithm (Leader Election + Log Replication)
- [x] Minimum 3 nodes yang saling berkomunikasi
- [x] Support shared dan exclusive locks
- [x] Handle network partition scenarios (node tidak merespons)
- [x] Deadlock detection menggunakan DFS pada wait-for graph

**B. Distributed Queue System**
- [x] Consistent Hashing dengan virtual nodes (150 vnodes per node)
- [x] Support multiple producers dan consumers
- [x] Message persistence in-memory dengan redelivery
- [x] Handle node failure dengan fallback ke local storage
- [x] At-least-once delivery guarantee via ACK mechanism

**C. Distributed Cache Coherence**
- [x] MESI Protocol (Modified, Exclusive, Shared, Invalid)
- [x] Support multiple cache nodes dengan broadcast invalidation
- [x] Cache invalidation saat write/delete
- [x] LRU replacement policy menggunakan OrderedDict
- [x] Performance monitoring (hit rate, latency, throughput)

**D. Containerization**
- [x] Dockerfile untuk setiap node
- [x] Docker Compose untuk orchestration 3 node
- [x] Environment configuration via .env files
- [x] Support scaling nodes

### Documentation & Reporting 

- [x] Arsitektur sistem dengan diagram ASCII
- [x] Penjelasan algoritma yang digunakan
- [x] API documentation lengkap
- [x] Deployment guide

### Video Demonstration 

- [ ] Video YouTube (link: _akan ditambahkan_)

---

## Stack Teknologi

| Kategori | Teknologi |
|---|---|
| Language | Python 3.8+ |
| HTTP Framework | aiohttp (async) |
| Async Runtime | asyncio |
| Containerization | Docker & Docker Compose |
| Testing | pytest, pytest-asyncio |
| Logging | Python logging + structlog |

---

## Referensi

1. Ongaro, D., & Ousterhout, J. (2014). *In Search of an Understandable Consensus Algorithm*. Stanford University.
2. Kleppmann, M. (2017). *Designing Data-Intensive Applications*. O'Reilly Media.
3. Tanenbaum, A., & Van Steen, M. (2023). *Distributed Systems: Principles and Paradigms*.
4. Redis Documentation. *Distributed Locks with Redis (Redlock Algorithm)*. https://redis.io/docs/manual/patterns/distributed-locks/
5. Mixu. (2013). *Distributed Systems for Fun and Profit*. https://book.mixu.net/distsys/

---

## Link

- **GitHub Repository:** https://github.com/RizaLuthfie/Tugas-3---Distributed-Synchronization-System
- **Video Demo YouTube:** https://youtu.be/jRbRF4uue94?si=LYyy_Oi4AU3KX8DL