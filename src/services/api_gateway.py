"""API Gateway with Load Balancing, Rate Limiting, AuthN/AuthZ, and Observability.

Implements:
- Token-bucket rate limiter per client IP / user to defend against DDoS & abuse.
- Round-robin load balancer across stateless StreamingServiceReplica pods with
  automatic circuit-breaking and failover if a replica becomes unhealthy.
- JWT verification and RBAC permission enforcement before routing requests.
- Real-time latency, throughput, and error-rate telemetry.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from typing import Any, Deque, Dict, List, Optional

from src.common.broker import PartitionedEventBroker
from src.common.security import DataEncryptor, JWTManager, PrivacyGuard, Role, SecurityError
from src.common.storage import DistributedObjectStore
from src.config import DEFAULT_CONFIG, SystemConfig
from src.services.auth_service import AuthService
from src.services.recommendation_service import RecommendationService
from src.services.stream_processor import RealTimeStreamProcessor
from src.services.streaming_service import DEFAULT_CATALOG, StreamingServiceReplica


class RateLimitError(Exception):
    """Raised when a client exceeds its token bucket quota."""


class TokenBucketRateLimiter:
    """Thread-safe per-key token bucket rate limiter."""

    def __init__(self, rate_per_sec: float, burst: int):
        self.rate = rate_per_sec
        self.burst = float(burst)
        self._lock = threading.Lock()
        self._buckets: Dict[str, List[float]] = {}

    def allow(self, key: str) -> bool:
        now = time.monotonic()
        with self._lock:
            bucket = self._buckets.get(key)
            if bucket is None:
                self._buckets[key] = [self.burst - 1.0, now]
                return True
            tokens, last_ts = bucket
            elapsed = max(0.0, now - last_ts)
            tokens = min(self.burst, tokens + elapsed * self.rate)
            if tokens >= 1.0:
                self._buckets[key] = [tokens - 1.0, now]
                return True
            self._buckets[key] = [tokens, now]
            return False


class SpotifyDistributedPlatform:
    """Facade wiring the API Gateway and all distributed microservices together."""

    def __init__(self, config: Optional[SystemConfig] = None):
        self.config = config or DEFAULT_CONFIG
        self._lock = threading.RLock()

        # Core security & privacy primitives
        self.jwt_manager = JWTManager(
            secret=self.config.jwt_secret,
            ttl_seconds=self.config.jwt_ttl_seconds,
        )
        self.encryptor = DataEncryptor(self.config.encryption_master_key)
        self.privacy = PrivacyGuard(self.config.pii_salt)

        # Distributed infrastructure primitives
        self.storage = DistributedObjectStore(
            node_ids=list(self.config.storage_nodes),
            replication_factor=self.config.replication_factor,
        )
        self.broker = PartitionedEventBroker(num_partitions=self.config.broker_partitions)

        # Microservices
        self.auth_service = AuthService(self.jwt_manager, self.encryptor, self.privacy)
        self.streaming_replicas: List[StreamingServiceReplica] = []
        for idx in range(self.config.streaming_replicas):
            replica = StreamingServiceReplica(
                replica_id=f"stream-pod-{idx + 1}",
                storage=self.storage,
                broker=self.broker,
                playback_topic=self.config.playback_topic,
            )
            if idx == 0:
                replica.seed_catalog(DEFAULT_CATALOG)
            else:
                replica.register_catalog_reference(DEFAULT_CATALOG)
            self.streaming_replicas.append(replica)

        self.stream_processor = RealTimeStreamProcessor(
            broker=self.broker,
            storage=self.storage,
            topic=self.config.playback_topic,
            window_seconds=self.config.window_seconds,
        )
        self.recommendation_service = RecommendationService(
            catalog=DEFAULT_CATALOG,
            stream_processor=self.stream_processor,
        )

        # Gateway controls & metrics
        self.rate_limiter = TokenBucketRateLimiter(
            rate_per_sec=self.config.rate_limit_rps,
            burst=self.config.rate_limit_burst,
        )
        self._rr_index = 0
        self.total_requests = 0
        self.total_errors = 0
        self.rate_limited_requests = 0
        self.failover_routes = 0
        self._latencies_ms: Deque[float] = deque(maxlen=10_000)

    def scale_streaming_replicas(self, target_replicas: int) -> int:
        """Horizontally scale streaming worker pods up or down (HPA simulation)."""
        if target_replicas < 1:
            raise ValueError("At least 1 replica is required.")
        with self._lock:
            current = len(self.streaming_replicas)
            if target_replicas > current:
                for idx in range(current, target_replicas):
                    replica = StreamingServiceReplica(
                        replica_id=f"stream-pod-{idx + 1}",
                        storage=self.storage,
                        broker=self.broker,
                        playback_topic=self.config.playback_topic,
                    )
                    replica.register_catalog_reference(DEFAULT_CATALOG)
                    self.streaming_replicas.append(replica)
            elif target_replicas < current:
                self.streaming_replicas = self.streaming_replicas[:target_replicas]
            return len(self.streaming_replicas)

    def _select_healthy_replica(self) -> StreamingServiceReplica:
        with self._lock:
            n = len(self.streaming_replicas)
            for attempt in range(n):
                idx = (self._rr_index + attempt) % n
                replica = self.streaming_replicas[idx]
                if replica.healthy:
                    self._rr_index = (idx + 1) % n
                    if attempt > 0:
                        self.failover_routes += 1
                    return replica
            raise RuntimeError("503 Service Unavailable: No healthy streaming replicas.")

    def _check_rate_limit(self, client_key: str) -> None:
        if not self.rate_limiter.allow(client_key):
            with self._lock:
                self.rate_limited_requests += 1
            raise RateLimitError("429 Too Many Requests: Rate limit exceeded.")

    def handle_stream_request(
        self,
        token: str,
        track_id: str,
        chunk_index: int = 0,
        action: str = "play",
        region: str = "us-east",
        device: str = "mobile",
        client_ip: str = "127.0.0.1",
    ) -> Dict[str, Any]:
        start = time.perf_counter()
        try:
            self._check_rate_limit(client_ip)
            claims = self.auth_service.authorize(token, "stream:play")
            replica = self._select_healthy_replica()
            result = replica.stream_chunk(
                pseudonym_id=claims["pid"],
                track_id=track_id,
                chunk_index=chunk_index,
                action=action,
                region=region,
                device=device,
            )
            return result
        except Exception:
            with self._lock:
                self.total_errors += 1
            raise
        finally:
            elapsed_ms = (time.perf_counter() - start) * 1000.0
            with self._lock:
                self.total_requests += 1
                self._latencies_ms.append(elapsed_ms)

    def handle_recommendations_request(
        self, token: str, limit: int = 5, client_ip: str = "127.0.0.1"
    ) -> Dict[str, Any]:
        start = time.perf_counter()
        try:
            self._check_rate_limit(client_ip)
            claims = self.auth_service.authorize(token, "recommendation:read")
            return self.recommendation_service.recommend(claims["pid"], limit=limit)
        except Exception:
            with self._lock:
                self.total_errors += 1
            raise
        finally:
            elapsed_ms = (time.perf_counter() - start) * 1000.0
            with self._lock:
                self.total_requests += 1
                self._latencies_ms.append(elapsed_ms)

    def handle_gdpr_export(self, token: str) -> Dict[str, Any]:
        claims = self.auth_service.authorize(token, "privacy:export_self")
        data = self.auth_service.export_personal_data(claims["sub"])
        data["realtime_profile"] = self.stream_processor.get_user_profile(claims["pid"])
        return data

    def handle_gdpr_erasure(self, token: str) -> Dict[str, Any]:
        claims = self.auth_service.authorize(token, "privacy:delete_self")
        self.stream_processor.erase_user_profile(claims["pid"])
        self.recommendation_service.invalidate_user(claims["pid"])
        self.jwt_manager.revoke_token(claims["jti"])
        return self.auth_service.erase_user_data(claims["sub"])

    def get_metrics(self) -> Dict[str, Any]:
        with self._lock:
            lat = sorted(self._latencies_ms)
            p50 = lat[len(lat) // 2] if lat else 0.0
            p95 = lat[int(len(lat) * 0.95)] if lat else 0.0
            p99 = lat[int(len(lat) * 0.99)] if lat else 0.0
            return {
                "gateway": {
                    "total_requests": self.total_requests,
                    "total_errors": self.total_errors,
                    "rate_limited": self.rate_limited_requests,
                    "failover_routes": self.failover_routes,
                    "latency_ms": {
                        "p50": round(p50, 3),
                        "p95": round(p95, 3),
                        "p99": round(p99, 3),
                    },
                    "replicas": [
                        {
                            "replica_id": r.replica_id,
                            "healthy": r.healthy,
                            "requests_served": r.requests_served,
                        }
                        for r in self.streaming_replicas
                    ],
                },
                "broker": self.broker.stats(),
                "stream_processor": self.stream_processor.stats(),
                "recommendations": self.recommendation_service.stats(),
                "storage": self.storage.stats(),
            }
