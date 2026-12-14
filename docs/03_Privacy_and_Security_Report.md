# Privacy and Security Report
## Spotify Distributed Real-Time Data Processing System

---

## 1. Security Architecture Overview (Defense-in-Depth)

The platform implements a **Zero-Trust, Defense-in-Depth** security model across five concentric layers so that no single compromised component can expose user PII, audio assets, or analytics pipelines.

```mermaid
flowchart LR
    Client["Client Device"] -->|1. TLS 1.3 + HSTS| Edge["NGINX Ingress / WAF"]
    Edge -->|2. Rate Limit + NetworkPolicy| GW["API Gateway"]
    GW -->|3. JWT Verify + RBAC| SVC["Microservices (Non-Root Containers)"]
    SVC -->|4. HMAC Pseudonymization| KAFKA["Kafka / Event Hubs (TLS + SASL)"]
    SVC -->|5. AES-256-GCM + AAD| STORE["Encrypted PII Store & Key Vault"]
```

---

## 2. Cryptographic & Communication Controls

### 2.1 Security in Transit
- **External Traffic (TLS 1.3)**: Enforced at both the Kubernetes NGINX Ingress ([k8s/ingress-tls.yaml](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/k8s/ingress-tls.yaml)) and the application server ([src/app.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/app.py)) with `ssl.TLSVersion.TLSv1_3`, eliminating legacy cipher downgrade attacks (POODLE, BEAST).
- **Security Headers**: Every HTTP response sets `Strict-Transport-Security: max-age=31536000; includeSubDomains`, `X-Content-Type-Options: nosniff`, and `X-Frame-Options: DENY`.
- **Internal Service-to-Service Traffic**: Restricted via Kubernetes default-deny `NetworkPolicy` ([k8s/network-policy.yaml](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/k8s/network-policy.yaml)) and TLS/SASL for Azure Event Hubs (`port 9093`). In production AKS, a service mesh (Linkerd / Istio) provides automatic mTLS certificate rotation between pods.

### 2.2 Encryption at Rest
- **Authenticated Encryption (`DataEncryptor`)**: Implemented in [src/common/security.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/common/security.py). Uses **AES-256-GCM** (via `cryptography.hazmat`) with a unique random 96-bit nonce per encryption and **Associated Authenticated Data (AAD)** bound to the `user_id` — preventing ciphertext swapping between user records.
- **Password Storage**: Passwords are never stored in plaintext or fast hashes; they use **PBKDF2-HMAC-SHA256** with `100,000` iterations, a `16-byte` cryptographically random per-user salt, and constant-time verification (`hmac.compare_digest`).
- **Key Management**: Production keys (`JWT_SECRET`, `ENCRYPTION_MASTER_KEY`, `PII_HASH_SALT`) are managed in **Azure Key Vault** with automated 90-day rotation and injected into AKS via the Secrets Store CSI Driver.

---

## 3. Authentication, Authorization & Access Control

### 3.1 Authentication (OAuth 2.0 / JWT)
- Implemented in `JWTManager` ([src/common/security.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/common/security.py)):
  - Short-lived Bearer tokens (`exp = iat + 3600s`) with unique `jti` (JWT ID) claims.
  - Strict algorithm pinning (`alg == "HS256"`, `typ == "JWT"`), explicitly rejecting `alg=none` and algorithm-confusion attacks.
  - Token revocation list (`revoke_token(jti)`) immediately invalidates sessions on logout or GDPR account erasure.

### 3.2 Role-Based Access Control (RBAC) Matrix
| Permission | `listener` | `artist` | `admin` | `service` |
|---|:---:|:---:|:---:|:---:|
| `stream:play` | Yes | Yes | Yes | No |
| `recommendation:read` | Yes | Yes | Yes | No |
| `profile:read_self` | Yes | Yes | Yes | No |
| `privacy:export_self` | Yes | Yes | Yes | No |
| `privacy:delete_self` | Yes | Yes | Yes | No |
| `catalog:upload` | No | Yes | Yes | No |
| `analytics:read_own` | No | Yes | No | No |
| `analytics:read_all` | No | No | Yes | No |
| `cluster:admin` / `metrics:read` | No | No | Yes | `metrics:read` |

---

## 4. User Privacy Engineering & Regulatory Compliance (GDPR / CCPA)

### 4.1 Privacy-Preserving Techniques Implemented
1. **Salted Pseudonymization (`PrivacyGuard.pseudonymize_user_id`)**: Before any playback event enters Kafka/Event Hubs or Spark, the raw `user_id` is mapped via one-way `HMAC-SHA256(salt, user_id)` to an opaque pseudonym (e.g., `usr_9a4f1c...`). Downstream analytics engineers and ML pipelines never see emails, names, or raw user IDs.
2. **Dynamic PII Masking in Audit Logs**: Emails (`alex.rivera@example.com` → `al***@example.com`) and IPv4 addresses (`203.0.113.42` → `203.0.113.0/24`) are masked before writing to audit trails.
3. **Differential Privacy (`add_laplace_noise`)**: Public trending endpoints support optional `ε`-differential privacy (`GET /trending?dp=true`), adding calibrated Laplace noise to aggregate play counts to prevent membership inference attacks on niche tracks.

### 4.2 Regulatory Compliance Mapping
| Regulation & Clause | Requirement | System Implementation |
|---|---|---|
| **GDPR Art. 5(1)(c)** | Data Minimization | Playback events carry only `{pseudonym_id, track_id, genre, action, region}` — zero PII. |
| **GDPR Art. 15 / CCPA Right to Know** | Right of Access & Portability | `GET /privacy/export` decrypts the user's own PII and bundles their real-time listening profile into a portable JSON export. |
| **GDPR Art. 17 / CCPA Right to Delete** | Right to Erasure | `DELETE /privacy/erase` wipes encrypted PII, removes real-time affinity state, invalidates recommendation caches, and immediately revokes the user's JWT. |
| **GDPR Art. 25** | Data Protection by Design & Default | Pseudonymization, non-root containers, and encrypted storage are enabled by default. |
| **GDPR Art. 32** | Security of Processing | TLS 1.3, AES-256-GCM, PBKDF2-SHA256, RBAC, and audit logging. |

---

## 5. Threat Model (STRIDE) & Mitigated Vulnerabilities

| STRIDE Category | Vulnerability Identified During Development | Mitigation Implemented & Verified |
|---|---|---|
| **Spoofing** | Forged unsigned JWTs (`{"alg": "none"}`) or weak password hashes | Strict `alg == "HS256"` check + constant-time HMAC verification + PBKDF2-SHA256 (verified in `test_jwt_rejects_alg_none_and_tampered_tokens`). |
| **Tampering** | Cross-user ciphertext swapping in encrypted PII storage | Bound `user_id` as AAD in AES-256-GCM / CTR-HMAC so tampered or swapped ciphertexts raise `SecurityError` (`test_encryption_at_rest_and_tamper_detection`). |
| **Repudiation** | Unattributed authentication failures or GDPR erasure actions | Structured security audit log recording timestamp, pseudonymized actor, and masked IP (`AuthService._audit_log`). |
| **Information Disclosure** | Raw PII leaking into Kafka topics, Spark Data Lake, or HTTP server logs | Mandatory HMAC pseudonymization on all stream events; masked audit logs; suppressed raw stderr request logs. |
| **Denial of Service** | Flood of streaming/recommendation requests exhausting CPU or storage | Per-client Token Bucket Rate Limiter at API Gateway (`429 Too Many Requests`, verified in `test_rate_limiting`) + NGINX Ingress `limit-rps`. |
| **Elevation of Privilege** | Listener invoking admin/artist endpoints; container root breakout | Strict RBAC permission checks (`test_rbac_authorization`); hardened containers (`runAsNonRoot: true`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`) and default-deny `NetworkPolicy`. |
