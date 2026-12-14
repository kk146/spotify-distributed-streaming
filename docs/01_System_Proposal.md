# System Proposal Document
## Design and Implementation of a Scalable and Secure Distributed Computing System for Real-Time Data Processing — Spotify: Music Streaming

---

## 1. Executive Summary & Problem Statement

Global music streaming platforms like Spotify serve hundreds of millions of listeners concurrently, streaming petabytes of audio daily while generating billions of real-time interaction events (`play`, `pause`, `skip`, `like`, `complete`, playlist edits). Delivering a seamless experience requires solving four tightly coupled distributed systems challenges simultaneously:

1. **Ultra-Low-Latency Audio Delivery at Global Scale**: Audio playback must start in `< 200 ms` (p95) even during sudden traffic spikes (e.g., global album drops or viral trends).
2. **Real-Time Event Ingestion & Personalization**: Playback events must be ingested, windowed, and reflected in personalized recommendations and trending charts within seconds, not hours.
3. **High Availability & Fault Tolerance**: Hardware failures, pod crashes, or storage node outages must never interrupt active streaming sessions (`99.99%` availability target).
4. **Security & Regulatory Privacy Compliance**: User personally identifiable information (PII) and listening histories are sensitive data governed by **GDPR** and **CCPA**, requiring end-to-end encryption, strict access control, pseudonymization, and verifiable Right-to-Erasure workflows.

This proposal defines the architecture, design principles, technology selections, and industry benchmark comparison for a scalable, fault-tolerant, and secure distributed computing system tailored to real-time music streaming.

---

## 2. Project Objectives & Scope

### Key Objectives
- **Distributed Architecture**: Design a modular, containerized microservices architecture separating control-plane identity, stateless audio streaming, event ingestion, real-time stream processing, and recommendation serving.
- **Distributed Storage & Processing**: Implement consistent-hashed replicated object storage for audio chunks and a partitioned event-streaming + Apache Spark Structured Streaming pipeline for real-time analytics and data lake storage.
- **Security & Privacy by Design**: Enforce TLS 1.3 in transit, AES-256-GCM authenticated encryption at rest, PBKDF2 password hashing, strict JWT + RBAC authorization, token-bucket rate limiting, and GDPR/CCPA pseudonymization + erasure.
- **Elastic Scalability & Verification**: Orchestrate services on Kubernetes (AKS) with Horizontal Pod Autoscaling (HPA) and validate behavior via load, stress/chaos, and horizontal scalability benchmarks.
- **Operational Readiness**: Provide cloud deployment documentation (Azure AKS, Blob Storage, Event Hubs) and a multi-tier cloud cost analysis with optimization strategies.

### Scope Boundaries
- **In Scope**: Functional distributed prototype ([src/](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/app.py)), Docker Compose stack, Kubernetes manifests, PySpark Structured Streaming job, automated security/integration test suite, performance benchmarks, and full architecture/security/deployment/cost documentation.
- **Out of Scope**: Audio licensing/DRM negotiations, native mobile client UI, and payment gateway processing.

---

## 3. System Requirements

### 3.1 Functional Requirements
| ID | Requirement | Implementing Component |
|---|---|---|
| **FR-1** | Secure user registration, login, and role-scoped access (`listener`, `artist`, `admin`) | [auth_service.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/services/auth_service.py) |
| **FR-2** | Distributed chunked audio retrieval with automatic replica failover | [streaming_service.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/services/streaming_service.py), [storage.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/common/storage.py) |
| **FR-3** | Real-time emission and partitioned ingestion of pseudonymized playback events | [broker.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/common/broker.py) |
| **FR-4** | Sliding-window real-time trending calculation & partitioned data lake persistence | [stream_processor.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/services/stream_processor.py), [spark_streaming_job.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/services/spark_streaming_job.py) |
| **FR-5** | Hybrid real-time personalized music recommendations with low-latency caching | [recommendation_service.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/services/recommendation_service.py) |
| **FR-6** | GDPR Article 15 (Data Export) and Article 17 (Right to Erasure) self-service APIs | [api_gateway.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/services/api_gateway.py) |

### 3.2 Non-Functional Requirements (SLOs)
- **Latency**: Audio chunk fetch p95 `< 50 ms` (origin) / `< 150 ms` (end-to-end); recommendation API p95 `< 80 ms` (cached `< 10 ms`).
- **Availability**: `99.99%` uptime (≤ 52.6 minutes/year downtime) achieved via multi-AZ Kubernetes replicas and replicated storage (`RF >= 2`).
- **Scalability**: Linear horizontal scaling of stateless streaming pods via Kubernetes HPA (`3 -> 25+` replicas) and partitioned Kafka/Event Hubs topics (`8 -> 64` partitions).
- **Throughput**: Scale from prototype (`~5,000+ req/s` single node) to `1,000,000+` concurrent listeners in cloud production.
- **Security & Privacy**: Zero plaintext PII in logs or event streams; TLS 1.3 mandatory; AES-256-GCM at rest; strict RBAC and rate limiting.

---

## 4. Design Principles

1. **CAP / PACELC Alignment**:
   - *Streaming & Recommendations* favor **AP / PA-EL** (Availability and low Latency under partitions): serving slightly stale cached recommendations or failover replicas is far better than failing playback.
   - *Authentication & GDPR Erasure* favor **CP / PC-EC** (Consistency): revoked tokens and erased user identities must be rejected immediately.
2. **Decoupled Event-Driven Architecture**: Playback requests emit lightweight events asynchronously to a partitioned broker (Kafka / Azure Event Hubs), decoupling user-facing audio latency from downstream Spark analytics.
3. **Stateless Compute, Replicated State**: All API Gateway and Streaming pods are stateless, enabling instant HPA scale-out and zero-downtime rolling updates. State lives in replicated object storage, partitioned logs, and distributed caches.
4. **Zero-Trust & Privacy by Design**: Every request is authenticated at the gateway; internal Kubernetes traffic is restricted by default-deny `NetworkPolicy`; raw user IDs are HMAC-pseudonymized before leaving the Auth boundary.

---

## 5. High-Level System Architecture

```mermaid
flowchart TB
    subgraph Clients["Global Clients (Mobile / Web / Desktop)"]
        C1["Listener App"]
        C2["Artist Portal"]
    end

    subgraph Edge["Edge & Ingress Layer (Azure Front Door / NGINX Ingress)"]
        CDN["Azure CDN / Edge Cache (Static Audio Chunks)"]
        ING["TLS 1.3 Ingress + WAF + Rate Limiter"]
    end

    subgraph AKS["Kubernetes Cluster (Azure AKS — spotify-streaming namespace)"]
        GW["API Gateway Pods (JWT Verify, RBAC, Load Balancer, Metrics)"]
        AUTH["Auth & Privacy Service (PBKDF2, AES-256-GCM, GDPR API)"]
        STR["Streaming Service Replicas (HPA: 3–25 Pods)"]
        REC["Recommendation Service (Hybrid Engine)"]
        REDIS["Redis Cluster (Low-Latency Cache)"]
    end

    subgraph Streaming["Real-Time Event & Processing Layer"]
        EH["Apache Kafka / Azure Event Hubs (Partitioned by pseudonym_id)"]
        SPARK["Apache Spark Structured Streaming (5-min Sliding Windows + Watermarks)"]
    end

    subgraph Storage["Distributed Storage & Security Layer"]
        BLOB["Azure Blob Storage / ADLS Gen2 / MinIO (Audio Chunks + Parquet Data Lake)"]
        KV["Azure Key Vault (AES-256 Master Keys & JWT Secrets)"]
        MON["Prometheus + Grafana + Azure Monitor"]
    end

    C1 & C2 -->|HTTPS TLS 1.3| ING
    C1 -->|Cached Audio| CDN
    CDN -.->|Cache Miss| BLOB
    ING --> GW
    GW --> AUTH
    GW --> STR
    GW --> REC
    AUTH <--> KV
    STR -->|Read Audio Chunk RF>=2| BLOB
    STR -->|Publish Pseudonymized Event| EH
    EH --> SPARK
    SPARK -->|Write Partitioned Parquet| BLOB
    SPARK -->|Update Trending & Profiles| REDIS
    REC <--> REDIS
    GW & STR & SPARK -.->|Telemetry| MON
```

### Real-Time Playback & Recommendation Sequence

```mermaid
sequenceDiagram
    participant U as Listener Client
    participant GW as API Gateway
    participant STR as Streaming Pod
    participant ST as Replicated Storage
    participant K as Kafka / Event Hubs
    participant SP as Spark Stream Processor
    participant REC as Recommendation Service

    U->>GW: POST /stream (Bearer JWT, track_id)
    GW->>GW: Rate Limit Check + JWT/RBAC Verify
    GW->>STR: Round-Robin Route to Healthy Replica
    STR->>ST: GET audio/trk_001/chunk_000.ogg
    ST-->>STR: 4KB Audio Chunk (Auto-Failover if Node Down)
    STR->>K: Publish {pseudonym_id, track_id, action, region}
    STR-->>U: 200 OK (Audio Chunk + Metadata)
    K->>SP: Consume Partitioned Event
    SP->>SP: Update Sliding-Window Trending & User Affinity
    SP->>ST: Flush Partitioned Parquet/JSONL to Data Lake
    U->>GW: GET /recommendations (Bearer JWT)
    GW->>REC: Fetch Personalized Tracks (Cache / Real-Time Engine)
    REC-->>U: 200 OK (Top-K Ranked Recommendations)
```

---

## 6. Technology & Framework Justification

| Layer | Chosen Technology | Alternatives Considered | Justification |
|---|---|---|---|
| **Container Orchestration** | **Kubernetes (Azure AKS)** | Docker Swarm, AWS ECS | Industry standard for declarative HPA autoscaling, self-healing pods, rolling updates, and zero-trust `NetworkPolicy`. |
| **Event Ingestion** | **Apache Kafka / Azure Event Hubs** | RabbitMQ, Redis Streams | High-throughput partitioned log guarantees per-user event ordering, replayability, and native Spark integration. Azure Event Hubs provides a managed Kafka-compatible endpoint. |
| **Real-Time Processing** | **Apache Spark Structured Streaming** | Apache Flink, Storm | Unified batch + streaming API, built-in event-time watermarking for late mobile events, exactly-once Parquet sink to ADLS/HDFS, and broad ecosystem support. |
| **Distributed Storage** | **Azure Blob Storage / ADLS Gen2 (+ MinIO/Consistent-Hash Local)** | Raw HDFS cluster, Amazon S3 | Elastic petabyte scale, native Hot/Cool/Archive tiering, built-in geo-replication (GRS/ZRS), and HDFS-compatible `abfss://` interface for Spark/Hadoop. |
| **Low-Latency Cache** | **Redis Cluster** | Memcached | Supports sorted sets (ideal for trending leaderboards), TTL expiration, and sub-millisecond recommendation lookups. |
| **API & Microservices** | **Python 3.11 (FastAPI / ThreadingHTTPServer)** | Go, Java Spring Boot | Rapid prototyping with strong cryptography (`cryptography`), PySpark alignment, and clean async/HTTP performance behind horizontal Kubernetes replicas. |
| **Security & Secrets** | **TLS 1.3, JWT (HS256/RS256), AES-256-GCM, Azure Key Vault** | Static env secrets, Basic Auth | Eliminates hardcoded secrets, provides authenticated encryption against tampering, and aligns with OWASP & CIS benchmarks. |

---

## 7. Comparison with Real-World Industry Standards

| Architectural Dimension | Production Spotify (GCP) | Netflix Streaming (AWS) | Our Proposed System (Azure / Open-Source) |
|---|---|---|---|
| **Cloud Platform** | Google Cloud Platform (GCP) | Amazon Web Services (AWS) | Microsoft Azure (portable via Docker/K8s) |
| **Event Ingestion** | Google Cloud Pub/Sub | Apache Kafka (Keystone) | Apache Kafka / Azure Event Hubs |
| **Stream Processing** | Apache Beam / Cloud Dataflow (Scio) | Apache Flink & Mantis | Apache Spark Structured Streaming |
| **Object & Data Lake Storage** | Google Cloud Storage (GCS) + BigQuery | Amazon S3 + Apache Iceberg | Azure Blob / ADLS Gen2 (Parquet) + MinIO |
| **Orchestration** | Google Kubernetes Engine (GKE) | Titus (Container Platform) | Azure Kubernetes Service (AKS) |
| **Audio Delivery** | Multi-CDN (Fastly, Cloudflare, Google CDN) | Open Connect Appliances (Custom CDN) | Azure Front Door / CDN + Replicated Origin |
| **Privacy Architecture** | Pseudonymized telemetry + GDPR automation | Encrypted PII vaults + tokenized IDs | HMAC-SHA256 pseudonymization + AES-256-GCM + GDPR Export/Erasure APIs |

**Key Takeaway**: Our architecture mirrors Spotify's real-world separation of the **streaming data plane** (CDN + replicated object storage) from the **real-time analytics plane** (partitioned event broker + windowed stream processor + data lake), while remaining cloud-portable through open-source standards (Kubernetes, Kafka protocol, Spark, Parquet).
