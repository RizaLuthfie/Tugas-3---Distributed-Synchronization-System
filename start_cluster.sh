#!/bin/bash
# start_cluster.sh - Start all 3 nodes of the distributed system

echo "🚀 Starting Distributed Sync System Cluster..."
echo ""

# Kill any existing node processes
echo "Stopping any existing nodes..."
pkill -f "run_node.py" 2>/dev/null || true
sleep 1

# Start Lock Manager Node (node_1) on port 8001
echo "Starting Lock Manager Node (node_1) on port 8001..."
python run_node.py \
  --type lock \
  --id node_1 \
  --port 8001 \
  --peers "localhost:8002,localhost:8003" \
  > logs/node_1.log 2>&1 &
echo "  PID: $!"

# Start Queue Node (node_2) on port 8002
echo "Starting Queue Node (node_2) on port 8002..."
python run_node.py \
  --type queue \
  --id node_2 \
  --port 8002 \
  --peers "localhost:8001,localhost:8003" \
  > logs/node_2.log 2>&1 &
echo "  PID: $!"

# Start Cache Node (node_3) on port 8003
echo "Starting Cache Node (node_3) on port 8003..."
python run_node.py \
  --type cache \
  --id node_3 \
  --port 8003 \
  --peers "localhost:8001,localhost:8002" \
  > logs/node_3.log 2>&1 &
echo "  PID: $!"

echo ""
echo "⏳ Waiting for nodes to start..."
sleep 3

# Health checks
echo ""
echo "🔍 Health checks:"
for port in 8001 8002 8003; do
  response=$(curl -s -o /dev/null -w "%{http_code}" "http://localhost:$port/health" 2>/dev/null)
  if [ "$response" = "200" ]; then
    echo "  Port $port: ✅ OK"
  else
    echo "  Port $port: ❌ Not responding (check logs/node_*.log)"
  fi
done

echo ""
echo "📊 Cluster is ready!"
echo ""
echo "  Lock Manager: http://localhost:8001"
echo "  Queue Node:   http://localhost:8002"  
echo "  Cache Node:   http://localhost:8003"
echo ""
echo "Run demo: python demo.py"
echo "Stop all: ./stop_cluster.sh"