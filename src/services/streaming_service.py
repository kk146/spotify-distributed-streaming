"""Distributed Music Streaming Service."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from src.common.broker import PartitionedEventBroker
from src.common.storage import DistributedObjectStore


@dataclass
class Track:
    track_id: str
    title: str
    artist: str
    genre: str
    bpm: int
    energy: float
    valence: float
    duration_sec: int
    chunk_count: int = 4


DEFAULT_CATALOG: List[Track] = [
    Track("trk_001", "Midnight Pulse", "Nova Synth", "electronic", 124, 0.85, 0.72, 214),
    Track("trk_002", "Velvet Horizon", "Luna Echo", "indie", 98, 0.55, 0.64, 242),
    Track("trk_003", "Neon Drift", "Nova Synth", "electronic", 128, 0.90, 0.78, 198),
    Track("trk_004", "Golden Hour Rain", "Sora & The Pines", "acoustic", 84, 0.35, 0.58, 260),
    Track("trk_005", "Bassline Orbit", "Kairo Beats", "hiphop", 95, 0.82, 0.61, 205),
    Track("trk_006", "Starlight Cinema", "Luna Echo", "indie", 102, 0.60, 0.70, 228),
    Track("trk_007", "Solar Flare", "Vektor", "electronic", 132, 0.94, 0.80, 190),
    Track("trk_008", "Quiet Espresso", "Miles & Co", "jazz", 76, 0.28, 0.52, 275),
    Track("trk_009", "Urban Mirage", "Kairo Beats", "hiphop", 92, 0.79, 0.55, 210),
    Track("trk_010", "Blue Velvet Night", "Miles & Co", "jazz", 80, 0.32, 0.48, 290),
    Track("trk_011", "Cascade", "Sora & The Pines", "acoustic", 88, 0.40, 0.66, 236),
    Track("trk_012", "Hyperdrive", "Vektor", "electronic", 136, 0.96, 0.75, 185),
]


class StreamingServiceReplica:
    """Stateless horizontally scalable streaming worker replica."""

    def __init__(
        self,
        replica_id: str,
        storage: DistributedObjectStore,
        broker: PartitionedEventBroker,
        playback_topic: str = "playback-events",
    ):
        self.replica_id = replica_id
        self.storage = storage
        self.broker = broker
        self.playback_topic = playback_topic
        self.healthy = True
        self.requests_served = 0
        self._lock = threading.RLock()
        self._catalog: Dict[str, Track] = {}

    def seed_catalog(self, tracks: Optional[List[Track]] = None) -> None:
        for track in tracks or DEFAULT_CATALOG:
            self._catalog[track.track_id] = track
            for chunk_idx in range(track.chunk_count):
                key = f"audio/{track.track_id}/chunk_{chunk_idx:03d}.ogg"
                payload = f"OGG_CHUNK:{track.track_id}:{chunk_idx}:".encode("utf-8").ljust(4096, b"\x00")
                self.storage.put(key, payload)

    def register_catalog_reference(self, tracks: List[Track]) -> None:
        for track in tracks:
            self._catalog[track.track_id] = track

    def list_catalog(self) -> List[Dict[str, Any]]:
        return [
            {
                "track_id": t.track_id,
                "title": t.title,
                "artist": t.artist,
                "genre": t.genre,
                "bpm": t.bpm,
                "duration_sec": t.duration_sec,
            }
            for t in self._catalog.values()
        ]

    def get_track(self, track_id: str) -> Track:
        if track_id not in self._catalog:
            raise KeyError(f"Track '{track_id}' not found.")
        return self._catalog[track_id]

    def stream_chunk(
        self,
        pseudonym_id: str,
        track_id: str,
        chunk_index: int = 0,
        action: str = "play",
        region: str = "us-east",
        device: str = "mobile",
    ) -> Dict[str, Any]:
        if not self.healthy:
            raise RuntimeError(f"Replica {self.replica_id} is unhealthy.")

        track = self.get_track(track_id)
        if chunk_index < 0 or chunk_index >= track.chunk_count:
            raise ValueError(f"Invalid chunk index {chunk_index} for track {track_id}.")

        key = f"audio/{track_id}/chunk_{chunk_index:03d}.ogg"
        chunk_bytes, served_by_storage_node = self.storage.get(key)

        event_payload = {
            "pseudonym_id": pseudonym_id,
            "track_id": track.track_id,
            "artist": track.artist,
            "genre": track.genre,
            "action": action,
            "chunk_index": chunk_index,
            "region": region,
            "device": device,
            "replica_id": self.replica_id,
            "event_ts": time.time(),
        }
        record = self.broker.publish(
            topic=self.playback_topic,
            key=pseudonym_id,
            payload=event_payload,
        )

        with self._lock:
            self.requests_served += 1

        return {
            "track_id": track.track_id,
            "title": track.title,
            "artist": track.artist,
            "chunk_index": chunk_index,
            "chunk_bytes": len(chunk_bytes),
            "served_by_replica": self.replica_id,
            "served_by_storage_node": served_by_storage_node,
            "event_partition": record.partition,
            "event_offset": record.offset,
        }
