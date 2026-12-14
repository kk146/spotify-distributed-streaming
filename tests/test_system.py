"""Comprehensive unit and integration tests for the Spotify Distributed System."""

from __future__ import annotations

import base64
import json
import unittest

from src.common.security import DataEncryptor, JWTManager, PrivacyGuard, Role, SecurityError
from src.config import SystemConfig
from src.services.api_gateway import RateLimitError, SpotifyDistributedPlatform


class TestSpotifyDistributedSystem(unittest.TestCase):
    def setUp(self) -> None:
        cfg = SystemConfig(
            streaming_replicas=3,
            storage_nodes=["node-1", "node-2", "node-3", "node-4"],
            replication_factor=2,
            rate_limit_rps=500.0,
            rate_limit_burst=200,
        )
        self.platform = SpotifyDistributedPlatform(cfg)

    def test_encryption_at_rest_and_tamper_detection(self) -> None:
        enc = DataEncryptor("super-secret-master-key")
        ct = enc.encrypt("alice@example.com", aad="u_000001")
        self.assertNotIn("alice@example.com", ct)
        self.assertEqual(enc.decrypt(ct, aad="u_000001"), "alice@example.com")
        # Wrong AAD must fail authentication
        with self.assertRaises(SecurityError):
            enc.decrypt(ct, aad="u_999999")

    def test_jwt_rejects_alg_none_and_tampered_tokens(self) -> None:
        jm = JWTManager("test-secret")
        token = jm.issue_token("u_000001", Role.LISTENER)
        claims = jm.verify_token(token)
        self.assertEqual(claims["sub"], "u_000001")

        # Craft unsigned alg=none token
        hdr = base64.urlsafe_b64encode(json.dumps({"alg": "none", "typ": "JWT"}).encode()).decode().rstrip("=")
        pay = base64.urlsafe_b64encode(json.dumps({"sub": "admin", "role": "admin"}).encode()).decode().rstrip("=")
        forged = f"{hdr}.{pay}."
        with self.assertRaises(SecurityError):
            jm.verify_token(forged)

    def test_rbac_authorization(self) -> None:
        self.platform.auth_service.register_user("listener1", "StrongPass!1", "l1@example.com", role=Role.LISTENER)
        self.platform.auth_service.register_user("admin1", "StrongPass!2", "a1@example.com", role=Role.ADMIN)

        listener_tok = self.platform.auth_service.authenticate("listener1", "StrongPass!1")["access_token"]
        admin_tok = self.platform.auth_service.authenticate("admin1", "StrongPass!2")["access_token"]

        self.platform.auth_service.authorize(listener_tok, "stream:play")
        with self.assertRaises(SecurityError):
            self.platform.auth_service.authorize(listener_tok, "cluster:admin")
        self.platform.auth_service.authorize(admin_tok, "cluster:admin")

    def test_privacy_pseudonymization_and_gdpr_erasure(self) -> None:
        self.platform.auth_service.register_user("gdpr_user", "StrongPass!3", "gdpr@example.com", country="DE")
        login = self.platform.auth_service.authenticate("gdpr_user", "StrongPass!3")
        token = login["access_token"]
        pid = login["pseudonym_id"]

        # Stream a track to build real-time profile
        self.platform.handle_stream_request(token, "trk_001", action="like", region="eu-central")
        export = self.platform.handle_gdpr_export(token)
        self.assertEqual(export["email"], "gdpr@example.com")
        self.assertIn("trk_001", export["realtime_profile"]["tracks"])

        # Erase user (GDPR Article 17)
        res = self.platform.handle_gdpr_erasure(token)
        self.assertEqual(res["status"], "erased")
        self.assertEqual(self.platform.stream_processor.get_user_profile(pid)["tracks"], {})
        # Token must be revoked immediately
        with self.assertRaises(SecurityError):
            self.platform.handle_stream_request(token, "trk_001")

    def test_distributed_storage_failover(self) -> None:
        self.platform.auth_service.register_user("stream_user", "StrongPass!4", "s@example.com")
        token = self.platform.auth_service.authenticate("stream_user", "StrongPass!4")["access_token"]

        # Mark one storage node down and verify reads fail over to healthy replica
        self.platform.storage.set_node_health("node-1", False)
        res = self.platform.handle_stream_request(token, "trk_001", chunk_index=0)
        self.assertEqual(res["chunk_bytes"], 4096)
        self.assertNotEqual(res["served_by_storage_node"], "node-1")

    def test_replica_failover_and_realtime_recommendations(self) -> None:
        self.platform.auth_service.register_user("rec_user", "StrongPass!5", "r@example.com")
        token = self.platform.auth_service.authenticate("rec_user", "StrongPass!5")["access_token"]

        # Take down replica 1; gateway must seamlessly route to replicas 2 & 3
        self.platform.streaming_replicas[0].healthy = False
        for tid in ["trk_001", "trk_003", "trk_007"]:
            res = self.platform.handle_stream_request(token, tid, action="like")
            self.assertNotEqual(res["served_by_replica"], "stream-pod-1")

        recs = self.platform.handle_recommendations_request(token, limit=4)
        self.assertEqual(len(recs["recommendations"]), 4)
        # Top recommendations should reflect user's electronic genre affinity
        genres = [r["genre"] for r in recs["recommendations"]]
        self.assertIn("electronic", genres)

        # Second call hits cache
        recs_cached = self.platform.handle_recommendations_request(token, limit=4)
        self.assertEqual(recs_cached["source"], "cache")

    def test_rate_limiting(self) -> None:
        cfg = SystemConfig(rate_limit_rps=1.0, rate_limit_burst=2)
        p = SpotifyDistributedPlatform(cfg)
        p.auth_service.register_user("rl_user", "StrongPass!6", "rl@example.com")
        tok = p.auth_service.authenticate("rl_user", "StrongPass!6")["access_token"]

        p.handle_stream_request(tok, "trk_001", client_ip="10.0.0.5")
        p.handle_stream_request(tok, "trk_001", client_ip="10.0.0.5")
        with self.assertRaises(RateLimitError):
            p.handle_stream_request(tok, "trk_001", client_ip="10.0.0.5")

    def test_privacy_helpers(self) -> None:
        self.assertEqual(PrivacyGuard.mask_email("john.doe@spotify.com"), "jo***@spotify.com")
        self.assertEqual(PrivacyGuard.mask_ip("192.168.14.88"), "192.168.14.0/24")


if __name__ == "__main__":
    unittest.main(verbosity=2)
