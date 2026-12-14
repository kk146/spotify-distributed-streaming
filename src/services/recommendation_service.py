"""Real-Time Personalized Recommendation Service.

Combines:
1. Real-time user genre & track affinity computed by RealTimeStreamProcessor.
2. Content-based cosine similarity on track audio features (BPM, energy, valence).
3. Sliding-window global trending fallback for cold-start users.
4. Low-latency TTL cache (in-memory LRU in prototype; Redis in Kubernetes/Azure).
"""

from __future__ import annotations

import math
import threading
import time
from typing import Any, Dict, List, Tuple

from src.services.stream_processor import RealTimeStreamProcessor
from src.services.streaming_service import Track


class RecommendationService:
    """Hybrid real-time recommendation engine with TTL caching."""

    def __init__(
        self,
        catalog: List[Track],
        stream_processor: RealTimeStreamProcessor,
        cache_ttl_seconds: float = 15.0,
    ):
        self._catalog: Dict[str, Track] = {t.track_id: t for t in catalog}
        self._processor = stream_processor
        self._cache_ttl = cache_ttl_seconds
        self._lock = threading.RLock()
        self._cache: Dict[str, Tuple[float, List[Dict[str, Any]]]] = {}
        self.cache_hits = 0
        self.cache_misses = 0

    @staticmethod
    def _feature_vector(track: Track) -> Tuple[float, float, float]:
        return (track.bpm / 160.0, track.energy, track.valence)

    @classmethod
    def _cosine_similarity(cls, a: Track, b: Track) -> float:
        va = cls._feature_vector(a)
        vb = cls._feature_vector(b)
        dot = sum(x * y for x, y in zip(va, vb))
        norm_a = math.sqrt(sum(x * x for x in va))
        norm_b = math.sqrt(sum(y * y for y in vb))
        if norm_a == 0 or norm_b == 0:
            return 0.0
        return dot / (norm_a * norm_b)

    def recommend(self, pseudonym_id: str, limit: int = 5, use_cache: bool = True) -> Dict[str, Any]:
        now = time.time()
        cache_key = f"{pseudonym_id}:{limit}"
        if use_cache:
            with self._lock:
                cached = self._cache.get(cache_key)
                if cached and (now - cached[0]) < self._cache_ttl:
                    self.cache_hits += 1
                    return {
                        "pseudonym_id": pseudonym_id,
                        "source": "cache",
                        "recommendations": cached[1],
                    }
                self.cache_misses += 1

        profile = self._processor.get_user_profile(pseudonym_id)
        liked_tracks = profile["tracks"]
        genre_scores = profile["genres"]
        trending = {item["track_id"]: float(item["plays"]) for item in self._processor.get_trending_tracks(top_k=12)}

        # Pick user's top-affinity seed tracks for content similarity
        seed_tracks = [
            self._catalog[tid]
            for tid, score in sorted(liked_tracks.items(), key=lambda kv: kv[1], reverse=True)[:3]
            if tid in self._catalog and score > 0
        ]

        scored: List[Tuple[float, Track, str]] = []
        for track in self._catalog.values():
            genre_boost = genre_scores.get(track.genre, 0.0) * 0.4
            trend_boost = math.log1p(trending.get(track.track_id, 0.0)) * 0.35
            sim_boost = 0.0
            if seed_tracks:
                sim_boost = max(self._cosine_similarity(track, s) for s in seed_tracks) * 1.2
            # Mild novelty bonus for tracks not heavily played yet
            novelty = 0.3 if track.track_id not in liked_tracks else 0.0
            total_score = genre_boost + trend_boost + sim_boost + novelty
            reason = (
                f"Matches your {track.genre} affinity"
                if genre_boost > 0
                else "Trending globally right now"
            )
            scored.append((total_score, track, reason))

        scored.sort(key=lambda item: item[0], reverse=True)
        recs = [
            {
                "track_id": t.track_id,
                "title": t.title,
                "artist": t.artist,
                "genre": t.genre,
                "score": round(score, 3),
                "reason": reason,
            }
            for score, t, reason in scored[:limit]
        ]

        with self._lock:
            self._cache[cache_key] = (now, recs)

        return {
            "pseudonym_id": pseudonym_id,
            "source": "realtime-engine",
            "recommendations": recs,
        }

    def invalidate_user(self, pseudonym_id: str) -> None:
        with self._lock:
            keys = [k for k in self._cache if k.startswith(f"{pseudonym_id}:")]
            for k in keys:
                del self._cache[k]

    def stats(self) -> Dict[str, Any]:
        with self._lock:
            total = self.cache_hits + self.cache_misses
            hit_rate = (self.cache_hits / total * 100.0) if total else 0.0
            return {
                "cache_entries": len(self._cache),
                "cache_hits": self.cache_hits,
                "cache_misses": self.cache_misses,
                "cache_hit_rate_pct": round(hit_rate, 2),
            }
