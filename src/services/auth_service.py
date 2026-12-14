"""Authentication, Authorization (RBAC), and GDPR/CCPA Privacy Service."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List

from src.common.security import (
    DataEncryptor,
    JWTManager,
    PrivacyGuard,
    Role,
    SecurityError,
    check_permission,
    hash_password,
    verify_password,
)


@dataclass
class UserRecord:
    user_id: str
    username: str
    password_hash: str
    role: Role
    encrypted_email: str
    encrypted_country: str
    pseudonym_id: str
    consent_personalization: bool = True
    created_at: float = field(default_factory=time.time)
    deleted: bool = False


class AuthService:
    """Manages user identities, JWT lifecycle, RBAC, and GDPR/CCPA requests."""

    def __init__(self, jwt_manager: JWTManager, encryptor: DataEncryptor, privacy: PrivacyGuard):
        self.jwt_manager = jwt_manager
        self.encryptor = encryptor
        self.privacy = privacy
        self._lock = threading.RLock()
        self._users_by_id: Dict[str, UserRecord] = {}
        self._id_by_username: Dict[str, str] = {}
        self._audit_log: List[Dict[str, Any]] = []

    def register_user(
        self,
        username: str,
        password: str,
        email: str,
        country: str = "US",
        role: Role = Role.LISTENER,
        consent_personalization: bool = True,
    ) -> Dict[str, Any]:
        with self._lock:
            if username in self._id_by_username:
                raise ValueError(f"Username '{username}' already exists.")

            user_id = f"u_{len(self._users_by_id) + 1:06d}"
            pseudonym = self.privacy.pseudonymize_user_id(user_id)
            record = UserRecord(
                user_id=user_id,
                username=username,
                password_hash=hash_password(password),
                role=role,
                encrypted_email=self.encryptor.encrypt(email, aad=user_id),
                encrypted_country=self.encryptor.encrypt(country, aad=user_id),
                pseudonym_id=pseudonym,
                consent_personalization=consent_personalization,
            )
            self._users_by_id[user_id] = record
            self._id_by_username[username] = user_id
            self._log_event(
                "user.registered",
                pseudonym,
                {"masked_email": self.privacy.mask_email(email), "role": role.value},
            )
            return {
                "user_id": user_id,
                "username": username,
                "pseudonym_id": pseudonym,
                "role": role.value,
                "encryption_algorithm": self.encryptor.algorithm,
            }

    def authenticate(self, username: str, password: str, client_ip: str = "127.0.0.1") -> Dict[str, Any]:
        with self._lock:
            user_id = self._id_by_username.get(username)
            if not user_id:
                raise SecurityError("Invalid credentials.")
            record = self._users_by_id[user_id]
            if record.deleted or not verify_password(password, record.password_hash):
                self._log_event(
                    "auth.failed",
                    record.pseudonym_id,
                    {"masked_ip": self.privacy.mask_ip(client_ip)},
                )
                raise SecurityError("Invalid credentials.")

            token = self.jwt_manager.issue_token(
                user_id=record.user_id,
                role=record.role,
                extra_claims={"pid": record.pseudonym_id},
            )
            self._log_event(
                "auth.succeeded",
                record.pseudonym_id,
                {"masked_ip": self.privacy.mask_ip(client_ip)},
            )
            return {
                "access_token": token,
                "token_type": "Bearer",
                "role": record.role.value,
                "pseudonym_id": record.pseudonym_id,
            }

    def authorize(self, token: str, required_permission: str) -> Dict[str, Any]:
        claims = self.jwt_manager.verify_token(token)
        if not check_permission(claims.get("role", ""), required_permission):
            raise SecurityError(
                f"Role '{claims.get('role')}' lacks permission '{required_permission}'."
            )
        return claims

    def export_personal_data(self, user_id: str) -> Dict[str, Any]:
        with self._lock:
            record = self._users_by_id.get(user_id)
            if not record or record.deleted:
                raise KeyError("User not found or already erased.")
            return {
                "user_id": record.user_id,
                "username": record.username,
                "email": self.encryptor.decrypt(record.encrypted_email, aad=user_id),
                "country": self.encryptor.decrypt(record.encrypted_country, aad=user_id),
                "role": record.role.value,
                "pseudonym_id": record.pseudonym_id,
                "consent_personalization": record.consent_personalization,
                "created_at": record.created_at,
            }

    def erase_user_data(self, user_id: str) -> Dict[str, Any]:
        with self._lock:
            record = self._users_by_id.get(user_id)
            if not record:
                raise KeyError("User not found.")
            record.deleted = True
            record.encrypted_email = "[ERASED]"
            record.encrypted_country = "[ERASED]"
            record.password_hash = "[ERASED]"
            self._id_by_username.pop(record.username, None)
            self._log_event("privacy.erased", record.pseudonym_id, {"compliance": "GDPR-Art17/CCPA"})
            return {"status": "erased", "pseudonym_id": record.pseudonym_id}

    def _log_event(self, event_type: str, pseudonym_id: str, details: Dict[str, Any]) -> None:
        self._audit_log.append(
            {
                "ts": time.time(),
                "event": event_type,
                "pseudonym_id": pseudonym_id,
                "details": details,
            }
        )

    def get_audit_log(self, limit: int = 50) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self._audit_log[-limit:])
