# Video Explanation Guidelines (15-Minute Presentation Script & Screen Guide)
## Spotify: Scalable & Secure Distributed Computing System for Real-Time Data Processing

**Total Target Runtime**: **15 minutes** (8 structured sections) + **Follow-Up Interview Q&A Prep**  
**Goal**: Clearly demonstrate distributed systems mastery, real-world architectural reasoning, live code/prototype familiarity, and cloud production readiness.

---

## Quick Pacing Overview

| Section | Topic | Duration | Timestamp | Primary Visual on Screen |
|---|---|---:|---|---|
| **1** | Introduction | 1.5 min | `00:00 – 01:30` | [README.md](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/README.md) |
| **2** | Problem Understanding & Requirements | 2.0 min | `01:30 – 03:30` | [01_System_Proposal.md](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docs/01_System_Proposal.md) (Sec 1–3) |
| **3** | High-Level Distributed Architecture *(Core)* | 2.5 min | `03:30 – 06:00` | Architecture & Sequence Diagrams ([01_System_Proposal.md](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docs/01_System_Proposal.md) Sec 5) |
| **4** | Real-Time Data Processing | 2.0 min | `06:00 – 08:00` | [broker.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/common/broker.py), [stream_processor.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/services/stream_processor.py), [spark_streaming_job.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/services/spark_streaming_job.py) |
| **5** | Scalability & Load Handling | 2.0 min | `08:00 – 10:00` | [api_gateway.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/services/api_gateway.py), [hpa.yaml](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/k8s/hpa.yaml), [02_Performance_Testing_Report.md](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docs/02_Performance_Testing_Report.md) |
| **6** | Security, Privacy & Access Control | 1.5 min | `10:00 – 11:30` | [security.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/common/security.py), [03_Privacy_and_Security_Report.md](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docs/03_Privacy_and_Security_Report.md) |
| **7** | Deployment, Monitoring & Cost Management | 1.5 min | `11:30 – 13:00` | [docker-compose.yml](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docker-compose.yml), [04_Deployment_Documentation.md](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docs/04_Deployment_Documentation.md), [05_Cost_Analysis_Report.md](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docs/05_Cost_Analysis_Report.md) |
| **8** | Challenges, Trade-offs & Improvements | 2.0 min | `13:00 – 15:00` | Live demo output (`scripts/demo.py`) + Summary Slide |

---

## Section 1: Introduction (1.5 min | `00:00 – 01:30`)

### What to Show on Screen
- Open [README.md](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/README.md) with the project folder tree visible on the left.

### Key Talking Points (Script Guide)
- **System Type**: *"Hi, today I'm presenting the design and implementation of a scalable, secure distributed cloud computing system for real-time data processing, modeled on **Spotify Music Streaming**."*
- **Large-Scale Problem Solved**: *"Global music streaming has to do two demanding things simultaneously: deliver audio chunks with sub-200ms startup latency, and ingest millions of real-time user interactions—plays, skips, likes—to power live trending charts and personalized recommendations without leaking user privacy."*
- **Expected Scale**: *"The architecture is designed to scale from a local multi-replica prototype to **100,000 to 1,000,000+ concurrent listeners**, handling tens of thousands of requests per second and petabyte-scale monthly audio delivery."*
- **Key Technologies**: *"We combine **Docker and Kubernetes (Azure AKS)** for stateless microservices, **Apache Kafka / Azure Event Hubs** for partitioned event streaming, **Apache Spark Structured Streaming** for windowed real-time analytics, **Azure Blob / ADLS Gen2** with consistent-hash replication for storage, **Redis** for low-latency caching, and **TLS 1.3 + AES-256-GCM + JWT/RBAC** for security."*

### What the Interviewer Checks
- Clear, crisp scoping of the problem and concrete scale numbers (not vague buzzwords).

---

## Section 2: Problem Understanding & Requirements (2.0 min | `01:30 – 03:30`)

### What to Show on Screen
- Scroll through Sections 1–3 of [01_System_Proposal.md](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docs/01_System_Proposal.md) showing the Functional Requirements table and Non-Functional SLOs.

### Key Talking Points (Script Guide)
- **Functional Requirements**:
  1. Secure user identity, login, and role-based access (`listener`, `artist`, `admin`).
  2. Low-latency chunked audio streaming backed by distributed replicated storage.
  3. Real-time ingestion of playback telemetry (`play`, `pause`, `skip`, `like`, `complete`).
  4. Real-time sliding-window trending analytics and hybrid personalized recommendations.
  5. Self-service GDPR/CCPA data export and erasure APIs.
- **Non-Functional Requirements (Concrete SLOs)**:
  - **Low Latency**: `< 50 ms` p95 origin audio fetch (`< 200 ms` end-to-end); `< 10 ms` cached recommendations.
  - **High Availability**: `99.99%` uptime across multiple Availability Zones.
  - **Scalability**: Elastic horizontal scale-out during viral album drops or commute peaks.
  - **Fault Tolerance**: Zero playback interruption when a streaming pod or storage node crashes.
  - **Security & Privacy**: End-to-end encryption and zero plaintext PII in analytics pipelines.
- **Why Distributed Cloud Architecture Is Required**:
  - *"A monolithic single-server setup hits hard CPU, network I/O, and storage limits immediately, and creates a single point of failure. A distributed cloud architecture lets us decouple the **streaming data plane** from the **analytics plane**, replicate data across zones, and scale stateless compute independently of storage."*

### Focus
- Emphasize **real-world constraints**: diurnal traffic spikes, mobile late-arriving events, and legal compliance (GDPR/CCPA).

---

## Section 3: High-Level Distributed Architecture (2.5 min | `03:30 – 06:00`) ⭐ *Most Important*

### What to Show on Screen
- Render the **High-Level System Architecture** Mermaid flowchart and **Sequence Diagram** in [01_System_Proposal.md](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docs/01_System_Proposal.md) (Section 5). Use your cursor to trace the flow step-by-step.

### Key Talking Points (Script Guide)
Walk cleanly through every layer and the end-to-end data flow:
1. **Client / Edge Layer**: *"Mobile and web clients connect over **TLS 1.3** to **Azure Front Door / NGINX Ingress**. Popular audio chunks are served directly from the edge CDN, offloading 75–80% of origin bandwidth."*
2. **API Gateway & Services Layer**: *"Dynamic requests hit our stateless **API Gateway** (`api_gateway.py`), which enforces token-bucket rate limiting, verifies JWTs and RBAC permissions, and round-robin load-balances across healthy **Streaming Service** replicas."*
3. **Storage Layer**: *"Audio chunks are stored across a **consistent-hashing replicated object store** (`storage.py`, backed by Azure Blob / ADLS Gen2 in production) with `RF >= 2` so any single node outage fails over transparently."*
4. **Ingestion Layer (Queue/Streaming)**: *"On every playback action, the streaming replica publishes a **pseudonymized event** to **Apache Kafka / Azure Event Hubs**, partitioned by `pseudonym_id` to guarantee per-user event ordering."*
5. **Processing Layer**: *"**Apache Spark Structured Streaming** consumes those partitions in parallel, computes 5-minute sliding-window trending metrics with 1-minute watermarks, updates user affinity in **Redis**, and writes partitioned **Parquet** files to the Data Lake."*
6. **Response Loop**: *"When the listener requests `/recommendations`, the **Recommendation Service** merges their live genre affinity, cosine similarity on audio features (BPM, energy, valence), and trending tracks—returning ranked results from Redis in milliseconds."*

### Delivery Tip
- Spend a full 2.5 minutes here. Explicitly trace: **`User → Edge/Gateway → Streaming Service → Replicated Storage + Kafka → Spark → Data Lake/Redis → Recommendation Response`**.

---

## Section 4: Real-Time Data Processing (2.0 min | `06:00 – 08:00`)

### What to Show on Screen
- Briefly show [broker.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/common/broker.py) (partitioning), [stream_processor.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/services/stream_processor.py) (sliding window), and [spark_streaming_job.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/services/spark_streaming_job.py) (PySpark watermarking & Parquet sink).

### Key Talking Points (Script Guide)
- **Streaming vs. Batch**: *"We use a **hybrid approach**: real-time streaming (Kafka + Spark Structured Streaming) handles sub-second to 30-second trending charts and live user session affinity, while historical Parquet partitions in ADLS Gen2 support nightly batch ML retraining (collaborative filtering)."*
- **Parallel Processing**: *"Events are sharded across 8 to 32 Kafka/Event Hubs partitions keyed by `pseudonym_id`. Multiple Spark executors process partitions in parallel without lock contention, avoiding hot-partition skew that would happen if we partitioned by viral `track_id`."*
- **Handling Late Data & Fault Tolerance**: *"Mobile users frequently lose signal in tunnels, so events arrive late. In `spark_streaming_job.py`, we apply a **1-minute event-time watermark** over **5-minute sliding windows**. For fault tolerance, Spark persists offsets and state **checkpoints to ADLS Gen2** for exactly-once recovery, and our broker routes malformed records to a **Dead-Letter Queue (DLQ)**."*

### What the Interviewer Checks
- Understanding of **partition keys**, **event-time vs. processing-time watermarks**, **checkpointing**, and why streaming + batch complement each other.

---

## Section 5: Scalability & Load Handling (2.0 min | `08:00 – 10:00`)

### What to Show on Screen
- Open [hpa.yaml](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/k8s/hpa.yaml) and the benchmark charts/tables in [02_Performance_Testing_Report.md](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docs/02_Performance_Testing_Report.md).

### Key Talking Points (Script Guide)
- **Horizontal Scaling**: *"Because our API Gateway and Streaming replicas are completely stateless, we scale horizontally rather than vertically. In our benchmarks, scaling from `1 -> 16` pods achieves over `90%` scaling efficiency (`12.5k -> 181k req/s`), whereas vertical scaling hits diminishing returns past 4 vCPUs."*
- **Load Balancing & Health Checks**: *"Our gateway uses round-robin distribution with live health checks and circuit breaking (`_select_healthy_replica`). In Kubernetes, readiness probes on `/health` ensure traffic never hits unready pods."*
- **Cloud Auto-Scaling**: *"In `k8s/hpa.yaml`, our **HorizontalPodAutoscaler** scales from `3` to `25` pods when CPU exceeds `65%` or memory exceeds `75%`, paired with AKS Cluster Autoscaler (`3–15` VMs) and Event Hubs Auto-Inflate."*
- **Handling Peak Traffic**: *"During sudden spikes (100K–150K concurrent users), three layers protect the system: Edge CDN absorbs static audio reads, Redis caches recommendations (`> 90%` hit rate), and per-client **Token Bucket Rate Limiting** (`429 Too Many Requests`) prevents cascading overload."*

---

## Section 6: Security, Privacy & Access Control (1.5 min | `10:00 – 11:30`)

### What to Show on Screen
- Open [security.py](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/src/common/security.py) and the RBAC / GDPR tables in [03_Privacy_and_Security_Report.md](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docs/03_Privacy_and_Security_Report.md).

### Key Talking Points (Script Guide)
- **Encryption in Transit & At Rest**: *"All external traffic mandates **TLS 1.3** with HSTS headers, and Kubernetes pods are isolated with a default-deny `NetworkPolicy`. At rest, user PII is encrypted with **AES-256-GCM** using per-user **AAD** (preventing ciphertext swapping), passwords use **PBKDF2-HMAC-SHA256** (100,000 iterations), and master keys live in **Azure Key Vault**."*
- **Authentication & Authorization**: *"We issue short-lived **JWTs** with strict algorithm pinning (explicitly rejecting `alg=none` forgery) and a `jti` revocation list, enforced against a 4-role **RBAC matrix** (`listener`, `artist`, `admin`, `service`)."*
- **Privacy & Compliance (GDPR / CCPA)**: *"Before any event reaches Kafka or Spark, raw user IDs are converted via salted **HMAC-SHA256 pseudonymization**. Audit logs dynamically mask emails and IP octets, public trending charts support **Laplace differential privacy**, and users can invoke `GET /privacy/export` (GDPR Art. 15) and `DELETE /privacy/erase` (GDPR Art. 17) to wipe PII, clear real-time profiles, and immediately revoke tokens."*

---

## Section 7: Deployment, Monitoring & Cost Management (1.5 min | `11:30 – 13:00`)

### What to Show on Screen
- Briefly show [docker-compose.yml](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docker-compose.yml), [gateway-deployment.yaml](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/k8s/gateway-deployment.yaml), and the Cost Breakdown chart in [05_Cost_Analysis_Report.md](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/docs/05_Cost_Analysis_Report.md).

### Key Talking Points (Script Guide)
- **Containerization & Orchestration**: *"Every service runs in hardened, non-root, read-only containers. Locally, `docker compose up` spins up Kafka, MinIO, Redis, Spark, and the Gateway; in production, we deploy to **Azure AKS** with zero-downtime rolling updates (`maxUnavailable: 0`), **Azure Blob / ADLS Gen2**, and **Azure Event Hubs**."*
- **Monitoring**: *"Every pod exposes Prometheus-compatible `/metrics` tracking **p50/p95/p99 latency**, **throughput**, **error & rate-limit counts**, **Kafka consumer lag**, and **storage failover reads**, visualized in Grafana / Azure Monitor."*
- **Cost Estimation & Optimization**: *"Our Azure cost model spans 3 tiers: **\$879/mo** for Dev, **\$12,484/mo** for 100K regional users, and **\$87.8K/mo** for 1M global users. Because **CDN/egress accounts for ~55–60% of total spend**, we reduce costs by **~40%** using **3-year Reserved Instances**, **Spot VMs** for Spark batch jobs, **Opus adaptive bitrate + CDN caching**, **HPA diurnal scale-down**, and **Blob Hot → Cool → Archive lifecycle tiering**."*

---

## Section 8: Challenges, Trade-offs & Future Improvements (2.0 min | `13:00 – 15:00`)

### What to Show on Screen
- Optionally show terminal output of `python scripts/demo.py` (showing failover + GDPR erasure) and close on the Architecture Diagram.

### Key Talking Points (Script Guide)
- **Key Distributed Challenges**: *"Balancing sub-50ms playback latency with real-time personalization, handling late mobile events without corrupting windows, and ensuring GDPR erasure propagates across both transactional databases and real-time streaming state."*
- **Core Trade-offs Made**:
  - **Consistency vs. Availability (CAP/PACELC)**: *"We deliberately split consistency guarantees—**AP (Availability + Low Latency)** for audio streaming and recommendations (slightly stale cache is better than silence), and **CP (Strong Consistency)** for authentication, token revocation, and GDPR erasure."*
  - **Cost vs. Performance**: *"Keeping everything in Hot Blob Storage and over-provisioned VMs gives minimum latency but explodes cost; combining Redis + CDN + HPA + tiered storage delivers 99% of the performance at 60% of the cost."*
- **Bottlenecks Identified**: *"Cold-path recommendation scoring (solved with 15s Redis TTL caching), synchronous analytics writes (solved with async Kafka decoupling), and viral-track partition skew (solved by partitioning on `pseudonym_id`)."*
- **Future Improvements**:
  1. **Multi-Region Active-Active Replication** with geo-DNS routing for sub-50ms global latency.
  2. **Multi-Tier Caching** (L1 in-process cache + L2 regional Redis + L3 Edge CDN).
  3. **Deep Learning Recommendations** (two-tower neural retrieval + online bandit re-ranking) trained on our Parquet Data Lake.

---

## Follow-Up Interview Questions & Model Answers

### Q1: How would you design this system for millions of concurrent users?
- **Answer Structure**:
  1. **Edge-First Audio Delivery**: Move 80%+ of audio traffic off origin servers using multi-CDN edge PoPs (Azure Front Door / Fastly / Cloudflare) caching popular Ogg/Opus chunks close to listeners.
  2. **Multi-Region Cellular Architecture**: Deploy independent AKS regional cells (`us-east`, `eu-west`, `ap-south`) behind Anycast/Geo-DNS so a regional outage affects only a slice of users and round-trip latency stays low.
  3. **Partitioned Ingestion & Compute**: Scale Event Hubs/Kafka to `64–256` partitions keyed by `pseudonym_id`, paired with auto-scaling Spark clusters and sharded Redis Clusters for recommendation serving.
  4. **Stateless Everything**: Keep all API Gateway and Streaming pods stateless so Kubernetes HPA can scale horizontally to hundreds of replicas seamlessly.

### Q2: What trade-offs did you make between consistency and availability?
- **Answer Structure**:
  - *"Rather than picking one global CAP setting, we applied **bounded-context trade-offs**:"*
  - **Availability-first (AP / Eventual Consistency)** for **streaming, trending charts, and recommendations**: if a network partition occurs, serving a 15-second-old cached recommendation or reading an audio chunk from a secondary replica keeps music playing with `99.99%` availability.
  - **Consistency-first (CP / Strong Consistency)** for **authentication, RBAC, and GDPR erasure**: revoked JWTs and erased accounts must be rejected immediately so security and legal compliance are never compromised.

### Q3: How do you ensure fault tolerance in your system?
- **Answer Structure** *(cite all 4 layers)*:
  1. **Compute Layer**: Multiple stateless AKS replicas across 3 Availability Zones; API Gateway automatically circuit-breaks unhealthy pods (`< 20 ms` reroute) while Kubernetes self-heals crashed pods via liveness probes.
  2. **Storage Layer**: Consistent-hashing ring with Replication Factor `>= 2` (and Azure ZRS/GRS in production); if `node-1` fails, reads automatically fail over to healthy replicas with zero data loss.
  3. **Messaging & Processing Layer**: Kafka/Event Hubs replicates partitions (`acks=all`), routes poison pills to a Dead-Letter Queue (DLQ), and Spark Structured Streaming checkpoints offsets to durable ADLS Gen2 for exactly-once recovery.
  4. **Overload Protection**: Token-bucket rate limiting (`429`) protects downstream services from cascading failure during traffic storms.

### Q4: How would you reduce latency in a distributed cloud system?
- **Answer Structure**:
  1. **Bring Data Closer to Users**: Edge CDN caching for audio chunks + multi-region AKS deployments.
  2. **Multi-Layer Caching**: Cache hot recommendations and track metadata in Redis (`> 90%` hit rate drops p50 from `~20 ms` to `< 4 ms`).
  3. **Asynchronous Decoupling**: Never block audio streaming responses on analytics; emit lightweight events asynchronously to Kafka/Event Hubs.
  4. **Protocol & Payload Optimization**: Use HTTP/2 + TLS 1.3 (1-RTT handshake), chunked audio pre-fetching (fetch chunk `N+1` while playing chunk `N`), and compact Opus/Ogg encoding.

### Q5: How do you handle data synchronization across multiple services?
- **Answer Structure**:
  - *"We avoid fragile distributed two-phase commits (2PC) across microservices and instead use **Event-Driven Synchronization**:"*
  - **Playback → Recommendations & Data Lake**: Streaming services publish immutable facts to Kafka/Event Hubs (`playback-events`). Spark and the Recommendation Engine consume these events asynchronously, achieving eventual consistency with per-user ordering via `pseudonym_id` partitioning.
  - **GDPR Erasure Across Services**: Erasure follows a **Saga / orchestrated fan-out pattern** (`handle_gdpr_erasure`): the Auth Service wipes encrypted PII, revokes the JWT, and triggers state eviction in the Stream Processor and cache invalidation in the Recommendation Service—with idempotent handlers so retries are always safe.

---

## Pre-Recording Checklist
- [ ] Increase IDE/Markdown preview font size (`16–18px`) so diagrams and code are crisp at 1080p.
- [ ] Pre-open tabs in order: `README.md` → `01_System_Proposal.md` → `spark_streaming_job.py` → `hpa.yaml` → `02_Performance_Testing_Report.md` → `security.py` → `05_Cost_Analysis_Report.md`.
- [ ] Keep a stopwatch visible to stay tightly within the 15-minute pacing table.
- [ ] Speak in **cause-and-effect** pairs (*"Because mobile events arrive late, we added a 1-minute watermark in Spark"*).
