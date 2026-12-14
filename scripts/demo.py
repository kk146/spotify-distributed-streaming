"""End-to-end interactive demonstration of the Spotify Distributed Platform."""

from __future__ import annotations

import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.common.security import Role
from src.services.api_gateway import SpotifyDistributedPlatform


def main() -> None:
    platform = SpotifyDistributedPlatform()
    print("=== 1. User Registration (Encrypted PII + Pseudonymization) ===")
    reg = platform.auth_service.register_user(
        username="alex_listener",
        password="SecurePassword2026!",
        email="alex.rivera@example.com",
        country="US",
        role=Role.LISTENER,
    )
    print(json.dumps(reg, indent=2))

    print("\n=== 2. Authentication (JWT HS256 Issuance) ===")
    auth = platform.auth_service.authenticate("alex_listener", "SecurePassword2026!", client_ip="203.0.113.42")
    token = auth["access_token"]
    print(f"Issued Bearer JWT (len={len(token)}), pseudonym_id={auth['pseudonym_id']}")

    print("\n=== 3. Distributed Audio Streaming & Real-Time Event Ingestion ===")
    for track_id, action in [("trk_001", "play"), ("trk_003", "like"), ("trk_007", "complete")]:
        res = platform.handle_stream_request(token, track_id, chunk_index=0, action=action, region="us-east")
        print(
            f"Streamed '{res['title']}' ({res['chunk_bytes']}B) via {res['served_by_replica']} "
            f"from {res['served_by_storage_node']} -> Kafka P{res['event_partition']}@offset {res['event_offset']}"
        )

    print("\n=== 4. Real-Time Personalized Recommendations ===")
    recs = platform.handle_recommendations_request(token, limit=4)
    print(json.dumps(recs, indent=2))

    print("\n=== 5. Fault Tolerance (Simulating Pod & Storage Node Failure) ===")
    platform.streaming_replicas[0].healthy = False
    platform.storage.set_node_health("node-1", False)
    res_failover = platform.handle_stream_request(token, "trk_012", chunk_index=1, action="play")
    print(
        f"After stream-pod-1 & node-1 outage -> seamlessly served by "
        f"{res_failover['served_by_replica']} / {res_failover['served_by_storage_node']}"
    )

    print("\n=== 6. GDPR Compliance (Article 15 Export & Article 17 Erasure) ===")
    exported = platform.handle_gdpr_export(token)
    print(f"Exported email={exported['email']}, tracked_genres={exported['realtime_profile']['genres']}")
    erased = platform.handle_gdpr_erasure(token)
    print(f"Erasure status: {erased}")

    print("\n=== 7. Platform Telemetry Snapshot ===")
    print(json.dumps(platform.get_metrics(), indent=2))


if __name__ == "__main__":
    main()
