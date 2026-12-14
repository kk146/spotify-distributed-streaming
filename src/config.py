"""Central configuration for the Spotify Distributed Streaming System."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import List


@dataclass
class SystemConfig:
    """Runtime configuration loaded from environment variables with safe defaults."""

    environment: str = field(default_factory=lambda: os.getenv("SPOTIFY_ENV", "local"))
    service_host: str = field(default_factory=lambda: os.getenv("SERVICE_HOST", "127.0.0.1"))
    gateway_port: int = field(default_factory=lambda: int(os.getenv("GATEWAY_PORT", "8080")))

    # Security & Encryption
    jwt_secret: str = field(
        default_factory=lambda: os.getenv(
            "JWT_SECRET", "dev-only-change-in-prod-spotify-distributed-key-2026"
        )
    )
    jwt_ttl_seconds: int = field(default_factory=lambda: int(os.getenv("JWT_TTL_SECONDS", "3600")))
    encryption_master_key: str = field(
        default_factory=lambda: os.getenv(
            "ENCRYPTION_MASTER_KEY", "spotify-aes256-master-key-rotate-via-keyvault"
        )
    )
    pii_salt: str = field(
        default_factory=lambda: os.getenv("PII_HASH_SALT", "gdpr-ccpa-salted-pseudonym-v1")
    )

    # Distributed Event Broker (Kafka / Azure Event Hubs / Local Partitioned Broker)
    broker_backend: str = field(default_factory=lambda: os.getenv("BROKER_BACKEND", "local"))
    kafka_bootstrap_servers: str = field(
        default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    )
    eventhub_connection_str: str = field(
        default_factory=lambda: os.getenv("AZURE_EVENTHUB_CONNECTION_STR", "")
    )
    playback_topic: str = field(default_factory=lambda: os.getenv("PLAYBACK_TOPIC", "playback-events"))
    broker_partitions: int = field(default_factory=lambda: int(os.getenv("BROKER_PARTITIONS", "8")))

    # Distributed Object Storage (Azure Blob / MinIO / Local Sharded Replicated Store)
    storage_backend: str = field(default_factory=lambda: os.getenv("STORAGE_BACKEND", "local"))
    azure_blob_connection_str: str = field(
        default_factory=lambda: os.getenv("AZURE_STORAGE_CONNECTION_STRING", "")
    )
    azure_blob_container: str = field(
        default_factory=lambda: os.getenv("AZURE_BLOB_CONTAINER", "audio-chunks")
    )
    storage_nodes: List[str] = field(
        default_factory=lambda: os.getenv("STORAGE_NODES", "node-1,node-2,node-3,node-4").split(",")
    )
    replication_factor: int = field(default_factory=lambda: int(os.getenv("REPLICATION_FACTOR", "2")))

    # Rate Limiting & Scalability
    rate_limit_rps: float = field(default_factory=lambda: float(os.getenv("RATE_LIMIT_RPS", "500.0")))
    rate_limit_burst: int = field(default_factory=lambda: int(os.getenv("RATE_LIMIT_BURST", "1000")))
    streaming_replicas: int = field(default_factory=lambda: int(os.getenv("STREAMING_REPLICAS", "3")))
    window_seconds: int = field(default_factory=lambda: int(os.getenv("STREAM_WINDOW_SECONDS", "60")))


DEFAULT_CONFIG = SystemConfig()
