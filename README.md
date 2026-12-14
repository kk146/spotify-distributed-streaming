# Spotify: Scalable & Secure Distributed Computing System for Real-Time Data Processing

A complete design, functional distributed prototype, containerized deployment stack (Docker & Kubernetes/AKS), and technical documentation suite for a real-time music streaming platform modeled on **Spotify**.

---

## Project Deliverables

| # | Deliverable | Document / Code Location |
|---|---|---|
| **1** | **System Proposal Document** | [docs/01_System_Proposal.md](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docs/01_System_Proposal.md) |
| **2** | **System Design & Functional Prototype** | [src/](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/app.py), [docker-compose.yml](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docker-compose.yml), [k8s/](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/k8s/gateway-deployment.yaml) |
| **3** | **Performance Testing Report** | [docs/02_Performance_Testing_Report.md](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docs/02_Performance_Testing_Report.md) |
| **4** | **Privacy and Security Report** | [docs/03_Privacy_and_Security_Report.md](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docs/03_Privacy_and_Security_Report.md) |
| **5** | **Deployment Documentation** | [docs/04_Deployment_Documentation.md](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docs/04_Deployment_Documentation.md) |
| **6** | **Cost Analysis Report** | [docs/05_Cost_Analysis_Report.md](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docs/05_Cost_Analysis_Report.md) |
| **7** | **Video Explanation Guidelines (15-Min Script + Q&A)** | [docs/06_Video_Explanation_Guidelines.md](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docs/06_Video_Explanation_Guidelines.md) |

---

## Architecture Highlights

- **API Gateway & Load Balancer** ([src/services/api_gateway.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/services/api_gateway.py)): Round-robin routing across stateless streaming pods with automatic unhealthy-replica circuit-breaking, per-client token-bucket rate limiting (`429`), JWT/RBAC verification, and `/metrics` telemetry.
- **Distributed Replicated Storage** ([src/common/storage.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/common/storage.py)): Consistent-hashing ring with configurable replication (`RF=2/3`), automatic read failover on node outage, and Azure Blob Storage / ADLS Gen2 adapter.
- **Real-Time Event Ingestion & Stream Processing** ([src/common/broker.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/common/broker.py), [src/services/stream_processor.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/services/stream_processor.py), [src/services/spark_streaming_job.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/services/spark_streaming_job.py)): Partitioned Kafka / Azure Event Hubs pipeline feeding sliding-window trending analytics, user affinity profiles, and partitioned Parquet/JSONL data lake sinks.
- **Hybrid Real-Time Recommendation Engine** ([src/services/recommendation_service.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/services/recommendation_service.py)): Combines real-time genre/track affinity, audio-feature cosine similarity (BPM, energy, valence), global trending fallback, and TTL caching.
- **Security & GDPR/CCPA Privacy** ([src/common/security.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/common/security.py), [src/services/auth_service.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/services/auth_service.py)): TLS 1.3, AES-256-GCM authenticated encryption with per-user AAD, PBKDF2-HMAC-SHA256 passwords, strict HS256 JWT (rejecting `alg=none`), RBAC, HMAC-SHA256 pseudonymization, dynamic PII log masking, differential privacy noise, and GDPR Art. 15/17 Export & Erasure APIs.

---

## Quickstart

### 1. Run Locally (Python 3.10+, zero external dependencies required)
```bash
# Run unit, security, failover, and GDPR compliance tests
python -m unittest discover -s tests -v

# Run end-to-end platform demonstration
python scripts/demo.py

# Run load, stress/chaos, and horizontal scaling benchmarks + generate SVG charts
python scripts/benchmark.py

# Launch the HTTP/HTTPS API Gateway on http://127.0.0.1:8080
python -m src.app
```

### 2. Run Full Distributed Stack with Docker Compose
```bash
docker compose up --build -d
curl http://localhost:8080/health
```

### 3. Deploy to Kubernetes / Azure AKS
See [docs/04_Deployment_Documentation.md](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docs/04_Deployment_Documentation.md) for complete Azure CLI (`az`), Helm, and `kubectl` steps.
