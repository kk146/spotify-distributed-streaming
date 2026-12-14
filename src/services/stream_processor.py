"""Real-Time Stream Processing Engine.

Consumes pseudonymized playback events from PartitionedEventBroker in real time,
maintains tumbling/sliding-window trending charts, builds user affinity profiles
for personalized recommendations, and flushes partitioned analytics batches into
the DistributedObjectStore (simulating HDFS / ADLS Gen2 Data Lake).
"""

from __future__ import annotations

import json
import threading
import time
from collections import Counter, defaultdict, deque
from typing import Any, Deque, Dict, List, Tuple

from src.common.broker import EventRecord, PartitionedEventBroker
from src.common.security import PrivacyGuard
from src.common.storage import DistributedObjectStore


class RealTimeStreamProcessor:
    """Low-latency stream aggregator mirroring Apache Spark Structured Streaming."""

    ACTION_WEIGHTS = {
        "play": 1.0,
        "complete": 2.0,
        "like": 3.0,
        "pause": 0.2,
        "skip": -0.5,
    }

    def __init__(
        self,
        broker: PartitionedEventBroker,
        storage: DistributedObjectStore,
        topic: str = "playback-events",
        window_seconds: int = 60,
    ):
        self.broker = broker
        self.storage = storage
        self.topic = topic
        self.window_seconds = window_seconds
        self._lock = threading.RLock()

        # Sliding window of (timestamp, track_id, genre, region)
        self._window_events: Deque[Tuple[float, str, str, str]] = deque()
        # User listening affinity: pseudonym_id -> {track_id: score}
        self._user_track_scores: Dict[str, Dict[str, float]] = defaultdict(lambda: defaultdict(float))
        self._user_genre_scores: Dict[str, Dict[str, float]] = defaultdict(lambda: defaultdict(float))
        self._global_track_plays: Counter[str] = Counter()
        self._regional_counts: Counter[str] = Counter()
        self._cold_batch_buffer: List[Dict[str, Any]] = []
        self.events_processed = 0
        self.batches_flushed = 0
        self._processing_latencies_ms: Deque[float] = deque(maxlen=5000)

        self.broker.subscribe(self.topic, self.process_record)

    def process_record(self, record: EventRecord) -> None:
        start = time.perf_counter()
        payload = record.payload
        pseudonym_id = payload["pseudonym_id"]
        track_id = payload["track_id"]
        genre = payload.get("genre", "unknown")
        action = payload.get("action", "play")
        region = payload.get("region", "unknown")
        event_ts = float(payload.get("event_ts", record.timestamp))
        weight = self.ACTION_WEIGHTS.get(action, 1.0)

        with self._lock:
            self._window_events.append((event_ts, track_id, genre, region))
            self._evict_expired_window(time.time())

            self._user_track_scores[pseudonym_id][track_id] += weight
            self._user_genre_scores[pseudonym_id][genre] += weight
            if action in ("play", "complete", "like"):
                self._global_track_plays[track_id] += 1
            self._regional_counts[region] += 1
            self.events_processed += 1

            self._cold_batch_buffer.append(
                {
                    "pid": pseudonym_id,
                    "track_id": track_id,
                    "genre": genre,
                    "action": action,
                    "region": region,
                    "partition": record.partition,
                    "offset": record.offset,
                    "ts": event_ts,
                }
            )
            if len(self._cold_batch_buffer) >= 50:
                self._flush_to_data_lake_locked()

            elapsed_ms = (time.perf_counter() - start) * 1000.0
            self._processing_latencies_ms.append(elapsed_ms)

    def _evict_expired_window(self, now: float) -> None:
        cutoff = now - self.window_seconds
        while self._window_events and self._window_events[0][0] < cutoff:
            self._window_events.popleft()

    def _flush_to_data_lake_locked(self) -> None:
        if not self._cold_batch_buffer:
            return
        self.batches_flushed += 1
        date_partition = time.strftime("%Y-%m-%d", time.gmtime())
        key = f"datalake/playback/dt={date_partition}/batch_{self.batches_flushed:06d}.jsonl"
        body = "\n".join(json.dumps(item) for item in self._cold_batch_buffer).encode("utf-8")
        self.storage.put(key, body)
        self._cold_batch_buffer.clear()

    def flush(self) -> None:
        with self._lock:
            self._flush_to_data_lake_locked()

    def get_trending_tracks(self, top_k: int = 5, differential_privacy: bool = False) -> List[Dict[str, Any]]:
        """Return top trending tracks in the active sliding window."""
        with self._lock:
            self._evict_expired_window(time.time())
            counts: Counter[str] = Counter()
            for _, track_id, _, _ in self._window_events:
                counts[track_id] += 1

            source = counts if counts else self._global_track_plays
            results = []
            for track_id, count in source.most_common(top_k):
                reported = (
                    round(PrivacyGuard.add_laplace_noise(float(count), epsilon=1.0), 1)
                    if differential_privacy
                    else count
                )
                results.append({"track_id": track_id, "plays": reported})
            return results

    def get_user_profile(self, pseudonym_id: str) -> Dict[str, Dict[str, float]]:
        with self._lock:
            return {
                "tracks": dict(self._user_track_scores.get(pseudonym_id, {})),
                "genres": dict(self._user_genre_scores.get(pseudonym_id, {})),
            }

    def erase_user_profile(self, pseudonym_id: str) -> None:
        """GDPR Right to Erasure hook for real-time state stores."""
        with self._lock:
            self._user_track_scores.pop(pseudonym_id, None)
            self._user_genre_scores.pop(pseudonym_id, None)

    def stats(self) -> Dict[str, Any]:
        with self._lock:
            latencies = sorted(self._processing_latencies_ms)
            p50 = latencies[len(latencies) // 2] if latencies else 0.0
            p99 = latencies[int(len(latencies) * 0.99)] if latencies else 0.0
            return {
                "events_processed": self.events_processed,
                "active_window_events": len(self._window_events),
                "batches_flushed_to_lake": self.batches_flushed,
                "regional_distribution": dict(self._regional_counts),
                "p50_process_ms": round(p50, 4),
                "p99_process_ms": round(p99, 4),
            }
