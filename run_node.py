# run_node.py
"""
Entry point for running a distributed system node.
Usage:
  python run_node.py --type lock --id node_1 --port 8001
  python run_node.py --type queue --id node_2 --port 8002
  python run_node.py --type cache --id node_3 --port 8003
"""
import asyncio
import argparse
import logging
import os
import sys

# Add src to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from src.nodes import LockManagerNode, QueueNode, CacheNode
from src.communication import FailureDetector

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger(__name__)


def parse_args():
    parser = argparse.ArgumentParser(description="Run a distributed system node")
    parser.add_argument("--type", choices=["lock", "queue", "cache"], required=True)
    parser.add_argument("--id", default="node_1", help="Node ID")
    parser.add_argument("--port", type=int, default=8001, help="Port to listen on")
    parser.add_argument("--host", default="0.0.0.0", help="Host to bind")
    parser.add_argument("--peers", default="", help="Comma-separated peer addresses (host:port)")
    return parser.parse_args()


async def main():
    args = parse_args()
    peers = [p.strip() for p in args.peers.split(",") if p.strip()]

    logger.info(f"Starting {args.type} node '{args.id}' on port {args.port}")
    logger.info(f"Peers: {peers}")

    # Create node based on type
    if args.type == "lock":
        node = LockManagerNode(args.id, args.host, args.port, peers)
    elif args.type == "queue":
        node = QueueNode(args.id, args.host, args.port, peers)
    elif args.type == "cache":
        node = CacheNode(args.id, args.host, args.port, peers)
    else:
        raise ValueError(f"Unknown node type: {args.type}")

    # Start failure detector
    detector = FailureDetector(args.id)
    for peer in peers:
        detector.add_node(peer)

    async def on_node_failure(failed_node: str):
        logger.warning(f"!!! Node {failed_node} has FAILED !!!")

    async def on_node_recovery(recovered_node: str):
        logger.info(f"*** Node {recovered_node} has RECOVERED ***")

    detector.on_failure(on_node_failure)
    detector.on_recovery(on_node_recovery)

    # Start everything
    await node.start()

    if peers:
        asyncio.create_task(detector.run())

    logger.info(f"Node '{args.id}' is ready at http://{args.host}:{args.port}")

    # Keep running
    try:
        while True:
            await asyncio.sleep(1)
    except (KeyboardInterrupt, asyncio.CancelledError):
        logger.info(f"Shutting down node '{args.id}'")


if __name__ == "__main__":
    asyncio.run(main())