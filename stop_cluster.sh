#!/bin/bash
# stop_cluster.sh
echo "Stopping all nodes..."
pkill -f "run_node.py" 2>/dev/null
echo "All nodes stopped."