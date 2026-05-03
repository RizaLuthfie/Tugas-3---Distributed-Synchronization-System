# src/utils/config.py
import os
from dataclasses import dataclass, field
from typing import List
from dotenv import load_dotenv

load_dotenv()


@dataclass
class NodeConfig:
    node_id: str = os.getenv("NODE_ID", "node_1")
    host: str = os.getenv("NODE_HOST", "0.0.0.0")
    port: int = int(os.getenv("NODE_PORT", "8001"))
    cluster_nodes: List[str] = field(default_factory=lambda: [
        n.strip() for n in os.getenv(
            "CLUSTER_NODES", "node_1:8001,node_2:8002,node_3:8003"
        ).split(",")
    ])


@dataclass
class RedisConfig:
    host: str = os.getenv("REDIS_HOST", "localhost")
    port: int = int(os.getenv("REDIS_PORT", "6379"))
    db: int = int(os.getenv("REDIS_DB", "0"))


@dataclass
class RaftConfig:
    election_timeout_min: int = int(os.getenv("RAFT_ELECTION_TIMEOUT_MIN", "150"))
    election_timeout_max: int = int(os.getenv("RAFT_ELECTION_TIMEOUT_MAX", "300"))
    heartbeat_interval: int = int(os.getenv("RAFT_HEARTBEAT_INTERVAL", "50"))


@dataclass
class CacheConfig:
    max_size: int = int(os.getenv("CACHE_MAX_SIZE", "1000"))
    replacement_policy: str = os.getenv("CACHE_REPLACEMENT_POLICY", "LRU")


@dataclass
class AppConfig:
    node: NodeConfig = field(default_factory=NodeConfig)
    redis: RedisConfig = field(default_factory=RedisConfig)
    raft: RaftConfig = field(default_factory=RaftConfig)
    cache: CacheConfig = field(default_factory=CacheConfig)
    log_level: str = os.getenv("LOG_LEVEL", "INFO")


# Singleton config instance
config = AppConfig()