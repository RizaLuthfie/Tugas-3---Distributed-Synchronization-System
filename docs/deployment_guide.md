# Deployment Guide - Distributed Synchronization System

## Prasyarat

| Software | Versi Minimum | Cek Perintah |
|---|---|---|
| Python | 3.8+ | `python --version` |
| pip | 21+ | `pip --version` |
| Docker | 20+ | `docker --version` |
| Docker Compose | 2+ | `docker-compose --version` |

---

## Method 1: Tanpa Docker (Local Development)

### Step 1 — Clone / Buat Project

```bash
cd distributed-sync-system
```

### Step 2 — Install Dependencies

```bash
pip install -r requirements.txt
```

### Step 3 — Konfigurasi Environment

```bash
cp .env.example .env
# Edit .env sesuai kebutuhan (opsional, default sudah cukup)
```

### Step 4 — Buat Folder Logs

```bash
mkdir -p logs
```

### Step 5 — Jalankan Cluster

**Opsi A: Gunakan script (Linux/Mac)**
```bash
chmod +x start_cluster.sh
./start_cluster.sh
```

**Opsi B: Manual di 3 terminal terpisah (Windows/Linux/Mac)**

Terminal 1 — Lock Manager:
```bash
python run_node.py --type lock --id node_1 --port 8001 \
  --peers localhost:8002,localhost:8003
```

Terminal 2 — Queue Node:
```bash
python run_node.py --type queue --id node_2 --port 8002 \
  --peers localhost:8001,localhost:8003
```

Terminal 3 — Cache Node:
```bash
python run_node.py --type cache --id node_3 --port 8003 \
  --peers localhost:8001,localhost:8002
```

### Step 6 — Verifikasi Cluster Berjalan

```bash
# Cek health semua node
curl http://localhost:8001/health
curl http://localhost:8002/health
curl http://localhost:8003/health

# Cek Raft status
curl http://localhost:8001/raft/status
```

### Step 7 — Jalankan Demo

```bash
python demo.py
```

### Step 8 — Jalankan Tests

```bash
# Unit tests (tidak perlu cluster)
pytest tests/unit/ -v

# Integration tests (perlu cluster berjalan)
pytest tests/integration/ -v

# Performance tests (perlu cluster berjalan)
pytest tests/performance/ -v

# Semua tests
pytest tests/ -v
```

### Step 9 — Stop Cluster

```bash
./stop_cluster.sh
# atau
pkill -f run_node.py
```

---

## Method 2: Docker Compose

### Step 1 — Build dan Start

```bash
cd docker
docker-compose up --build
```

### Step 2 — Jalankan di Background

```bash
docker-compose up --build -d
```

### Step 3 — Lihat Logs

```bash
# Semua node
docker-compose logs -f

# Node tertentu
docker-compose logs -f lock-manager
docker-compose logs -f queue-node
docker-compose logs -f cache-node
```

### Step 4 — Stop

```bash
docker-compose down
```

---

## Konfigurasi Environment Variables

File `.env`:

```env
# Node Configuration
NODE_ID=node_1
NODE_HOST=0.0.0.0
NODE_PORT=8001

# Cluster Configuration
CLUSTER_NODES=node_1:8001,node_2:8002,node_3:8003

# Raft Timing (milliseconds)
RAFT_ELECTION_TIMEOUT_MIN=150
RAFT_ELECTION_TIMEOUT_MAX=300
RAFT_HEARTBEAT_INTERVAL=50

# Cache Configuration
CACHE_MAX_SIZE=1000
CACHE_REPLACEMENT_POLICY=LRU

# Logging
LOG_LEVEL=INFO
```

---

## Troubleshooting

### Port sudah dipakai

```bash
# Cek port yang dipakai
lsof -i :8001
lsof -i :8002
lsof -i :8003

# Kill process
kill -9 <PID>
# atau
./stop_cluster.sh
```

### Import Error saat jalankan

```bash
# Pastikan berada di root folder project
cd distributed-sync-system
python run_node.py --type lock --id node_1 --port 8001
```

### Node tidak bisa saling komunikasi

```bash
# Cek apakah peers sudah benar
python run_node.py --type lock --id node_1 --port 8001 \
  --peers localhost:8002,localhost:8003
```

### Raft tidak bisa elect leader

- Pastikan minimal 2 dari 3 node berjalan
- Tunggu 300-500ms untuk election timeout
- Cek log di `logs/node_*.log`

### aiohttp not found

```bash
pip install aiohttp==3.9.1
# atau
pip install -r requirements.txt
```

---

## Monitoring

### Cek status semua node

```bash
for port in 8001 8002 8003; do
  echo "--- Port $port ---"
  curl -s http://localhost:$port/health | python -m json.tool
done
```

### Cek Raft leader

```bash
curl -s http://localhost:8001/raft/status | python -m json.tool
```

### Cek lock yang aktif

```bash
curl -s http://localhost:8001/lock/status | python -m json.tool
```

### Cek queue metrics

```bash
curl -s http://localhost:8002/queue/status | python -m json.tool
```

### Cek cache hit rate

```bash
curl -s http://localhost:8003/cache/status | python -m json.tool
```

---

## Load Testing

```bash
# Jalankan benchmark
python benchmarks/load_test_scenarios.py
```

Hasil benchmark akan disimpan di `benchmarks/benchmark_results.json`.