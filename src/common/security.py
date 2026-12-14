"""Security, Cryptography, RBAC, and Privacy (GDPR/CCPA) primitives."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import math
import os
import secrets
import time
from enum import Enum
from typing import Any, Dict, Optional, Set

try:
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM  # type: ignore

    _HAS_CRYPTOGRAPHY = True
except ImportError:
    _HAS_CRYPTOGRAPHY = False


class Role(str, Enum):
    LISTENER = "listener"
    ARTIST = "artist"
    ADMIN = "admin"
    SERVICE = "service"


ROLE_PERMISSIONS: Dict[Role, Set[str]] = {
    Role.LISTENER: {
        "stream:play",
        "recommendation:read",
        "profile:read_self",
        "privacy:export_self",
        "privacy:delete_self",
    },
    Role.ARTIST: {
        "stream:play",
        "recommendation:read",
        "profile:read_self",
        "privacy:export_self",
        "privacy:delete_self",
        "catalog:upload",
        "analytics:read_own",
    },
    Role.ADMIN: {
        "stream:play",
        "recommendation:read",
        "profile:read_self",
        "privacy:export_self",
        "privacy:delete_self",
        "catalog:upload",
        "analytics:read_all",
        "cluster:admin",
        "metrics:read",
    },
    Role.SERVICE: {
        "stream:internal",
        "analytics:write",
        "metrics:read",
    },
}


class SecurityError(Exception):
    """Raised when authentication, authorization, or integrity checks fail."""


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(data: str) -> bytes:
    padding = "=" * (-len(data) % 4)
    return base64.urlsafe_b64decode(data + padding)


def hash_password(password: str, salt: Optional[bytes] = None) -> str:
    if not password or len(password) < 8:
        raise ValueError("Password must be at least 8 characters long.")
    salt_bytes = salt or secrets.token_bytes(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt_bytes, 100_000)
    return f"pbkdf2_sha256$100000${_b64url_encode(salt_bytes)}${_b64url_encode(dk)}"


def verify_password(password: str, stored_hash: str) -> bool:
    try:
        algo, iters_str, salt_b64, dk_b64 = stored_hash.split("$")
        if algo != "pbkdf2_sha256":
            return False
        salt_bytes = _b64url_decode(salt_b64)
        expected_dk = _b64url_decode(dk_b64)
        actual_dk = hashlib.pbkdf2_hmac(
            "sha256", password.encode("utf-8"), salt_bytes, int(iters_str)
        )
        return hmac.compare_digest(actual_dk, expected_dk)
    except Exception:
        return False


class JWTManager:
    """Strict HS256 JWT issuer and validator with revocation list support."""

    def __init__(self, secret: str, issuer: str = "spotify-distributed-auth", ttl_seconds: int = 3600):
        self._secret = secret.encode("utf-8")
        self._issuer = issuer
        self._ttl_seconds = ttl_seconds
        self._revoked_jtis: Set[str] = set()

    def issue_token(self, user_id: str, role: Role, extra_claims: Optional[Dict[str, Any]] = None) -> str:
        now = int(time.time())
        header = {"alg": "HS256", "typ": "JWT"}
        payload: Dict[str, Any] = {
            "sub": user_id,
            "role": role.value,
            "iss": self._issuer,
            "iat": now,
            "exp": now + self._ttl_seconds,
            "jti": secrets.token_hex(16),
        }
        if extra_claims:
            payload.update(extra_claims)

        header_b64 = _b64url_encode(json.dumps(header, separators=(",", ":")).encode("utf-8"))
        payload_b64 = _b64url_encode(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
        signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
        sig = hmac.new(self._secret, signing_input, hashlib.sha256).digest()
        return f"{header_b64}.{payload_b64}.{_b64url_encode(sig)}"

    def verify_token(self, token: str) -> Dict[str, Any]:
        parts = token.split(".")
        if len(parts) != 3:
            raise SecurityError("Malformed JWT token.")

        header_b64, payload_b64, sig_b64 = parts
        try:
            header = json.loads(_b64url_decode(header_b64))
            payload = json.loads(_b64url_decode(payload_b64))
            provided_sig = _b64url_decode(sig_b64)
        except Exception as exc:
            raise SecurityError("Invalid JWT encoding.") from exc

        if header.get("alg") != "HS256" or header.get("typ") != "JWT":
            raise SecurityError("Unsupported or insecure JWT algorithm.")

        signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
        expected_sig = hmac.new(self._secret, signing_input, hashlib.sha256).digest()
        if not hmac.compare_digest(provided_sig, expected_sig):
            raise SecurityError("Invalid JWT signature.")

        now = int(time.time())
        if payload.get("iss") != self._issuer:
            raise SecurityError("Invalid JWT issuer.")
        if int(payload.get("exp", 0)) < now:
            raise SecurityError("JWT token has expired.")
        if payload.get("jti") in self._revoked_jtis:
            raise SecurityError("JWT token has been revoked.")

        return payload

    def revoke_token(self, jti: str) -> None:
        self._revoked_jtis.add(jti)


def check_permission(role_value: str, required_permission: str) -> bool:
    try:
        role = Role(role_value)
    except ValueError:
        return False
    return required_permission in ROLE_PERMISSIONS.get(role, set())


class DataEncryptor:
    """Authenticated encryption at rest (AES-256-GCM or CTR-HMAC-SHA256 fallback)."""

    def __init__(self, master_key: str):
        self._key = hashlib.sha256(master_key.encode("utf-8")).digest()
        self._mac_key = hashlib.sha256(b"mac:" + self._key).digest()
        self.algorithm = "AES-256-GCM" if _HAS_CRYPTOGRAPHY else "CTR-HMAC-SHA256"

    def encrypt(self, plaintext: str, aad: str = "") -> str:
        raw = plaintext.encode("utf-8")
        aad_bytes = aad.encode("utf-8")
        if _HAS_CRYPTOGRAPHY:
            nonce = os.urandom(12)
            ct = AESGCM(self._key).encrypt(nonce, raw, aad_bytes)
            return f"aes256gcm:{_b64url_encode(nonce)}:{_b64url_encode(ct)}"

        nonce = os.urandom(16)
        keystream = self._generate_keystream(nonce, len(raw))
        ct = bytes(a ^ b for a, b in zip(raw, keystream))
        tag = hmac.new(self._mac_key, nonce + aad_bytes + ct, hashlib.sha256).digest()
        return f"ctrhmac:{_b64url_encode(nonce)}:{_b64url_encode(ct)}:{_b64url_encode(tag)}"

    def decrypt(self, ciphertext: str, aad: str = "") -> str:
        aad_bytes = aad.encode("utf-8")
        parts = ciphertext.split(":")
        mode = parts[0]

        if mode == "aes256gcm":
            if not _HAS_CRYPTOGRAPHY:
                raise SecurityError("cryptography package required to decrypt AES-256-GCM payload.")
            nonce = _b64url_decode(parts[1])
            ct = _b64url_decode(parts[2])
            try:
                pt = AESGCM(self._key).decrypt(nonce, ct, aad_bytes)
            except Exception as exc:
                raise SecurityError("Ciphertext authentication failed.") from exc
            return pt.decode("utf-8")

        if mode == "ctrhmac" and len(parts) == 4:
            nonce = _b64url_decode(parts[1])
            ct = _b64url_decode(parts[2])
            tag = _b64url_decode(parts[3])
            expected_tag = hmac.new(self._mac_key, nonce + aad_bytes + ct, hashlib.sha256).digest()
            if not hmac.compare_digest(tag, expected_tag):
                raise SecurityError("Ciphertext authentication tag mismatch.")
            keystream = self._generate_keystream(nonce, len(ct))
            pt = bytes(a ^ b for a, b in zip(ct, keystream))
            return pt.decode("utf-8")

        raise SecurityError("Unsupported ciphertext format.")

    def _generate_keystream(self, nonce: bytes, length: int) -> bytes:
        blocks = []
        counter = 0
        while sum(len(b) for b in blocks) < length:
            block = hashlib.sha256(self._key + nonce + counter.to_bytes(4, "big")).digest()
            blocks.append(block)
            counter += 1
        return b"".join(blocks)[:length]


class PrivacyGuard:
    """GDPR & CCPA privacy utilities: pseudonymization, masking, and differential privacy."""

    def __init__(self, salt: str):
        self._salt = salt.encode("utf-8")

    def pseudonymize_user_id(self, user_id: str) -> str:
        digest = hmac.new(self._salt, user_id.encode("utf-8"), hashlib.sha256).hexdigest()
        return f"usr_{digest[:16]}"

    @staticmethod
    def mask_email(email: str) -> str:
        if "@" not in email:
            return "***"
        local, domain = email.split("@", 1)
        visible = local[:2] if len(local) > 2 else local[:1]
        return f"{visible}***@{domain}"

    @staticmethod
    def mask_ip(ip_address: str) -> str:
        parts = ip_address.split(".")
        if len(parts) == 4:
            return f"{parts[0]}.{parts[1]}.{parts[2]}.0/24"
        return "::/64"

    @staticmethod
    def add_laplace_noise(value: float, sensitivity: float = 1.0, epsilon: float = 1.0) -> float:
        if epsilon <= 0:
            raise ValueError("epsilon must be positive")
        u = secrets.randbelow(1_000_000) / 1_000_000.0 - 0.5
        scale = sensitivity / epsilon
        noise = -scale * math.copysign(1.0, u) * math.log(1.0 - 2.0 * abs(u) + 1e-12)
        return max(0.0, value + noise)
