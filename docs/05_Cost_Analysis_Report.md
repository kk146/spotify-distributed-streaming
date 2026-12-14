# Cloud Cost Analysis Report
## Microsoft Azure Deployment Cost Breakdown & Optimization Strategy

---

## 1. Cost Modeling Assumptions

To provide realistic financial projections, costs are modeled on **Microsoft Azure (East US, Pay-As-You-Go list pricing baseline)** across three operational tiers:

1. **Tier 1 — Academic Prototype / Dev** (`~1,000` concurrent users, `~50 GB` audio catalog, `~100 GB/mo` egress)
2. **Tier 2 — Regional Production** (`~100,000` concurrent users, `~10 TB` audio catalog + data lake, `~150 TB/mo` audio delivery with 75% CDN offload)
3. **Tier 3 — Global Scale** (`~1,000,000` concurrent users, `~100 TB` catalog + Parquet data lake, `~1.5 PB/mo` audio delivery with 80% CDN offload)

---

## 2. Detailed Monthly Cost Breakdown (Pay-As-You-Go Baseline)

### 2.1 Compute Costs (AKS Microservices & Apache Spark Processing)
| Resource | Tier 1 (Dev / 1K Users) | Tier 2 (Regional / 100K Users) | Tier 3 (Global / 1M Users) |
|---|---:|---:|---:|
| **AKS Control Plane** (Standard SLA) | \$73 | \$73 | \$73 |
| **AKS Gateway & API Nodes** (`Standard_D4s_v5`, 4 vCPU, 16 GB RAM @ \$140/mo) | 2 nodes: \$280 | 12 nodes: \$1,680 | 60 nodes: \$8,400 |
| **Spark / Databricks Stream Workers** (`Standard_E8s_v5`, 8 vCPU, 64 GB RAM @ \$368/mo) | 1 node: \$368 | 6 nodes: \$2,208 | 32 nodes: \$11,776 |
| **Compute Subtotal** | **\$721 / mo** | **\$3,961 / mo** | **\$20,249 / mo** |

### 2.2 Storage & Caching Costs (Azure Blob / ADLS Gen2 & Redis)
| Resource | Tier 1 (Dev / 1K Users) | Tier 2 (Regional / 100K Users) | Tier 3 (Global / 1M Users) |
|---|---:|---:|---:|
| **Azure Blob / ADLS Gen2 (Hot ZRS)** (\$0.023/GB-mo) | 50 GB: \$2 | 5 TB: \$118 | 40 TB: \$942 |
| **Azure Blob / ADLS Gen2 (Cool / Archive Lake)** (\$0.010/GB-mo avg) | 50 GB: \$1 | 5 TB: \$51 | 60 TB: \$614 |
| **Managed OS Disks (Premium SSD)** | \$25 | \$180 | \$900 |
| **Azure Cache for Redis** (Basic C1 / Standard C3 / Premium P3 Cluster) | \$40 | \$390 | \$2,100 |
| **Storage & Cache Subtotal** | **\$68 / mo** | **\$739 / mo** | **\$4,556 / mo** |

### 2.3 Event Streaming, Networking, Egress & Security
| Resource | Tier 1 (Dev / 1K Users) | Tier 2 (Regional / 100K Users) | Tier 3 (Global / 1M Users) |
|---|---:|---:|---:|
| **Azure Event Hubs (Kafka Endpoint)** (Standard TUs / Dedicated CU) | 2 TUs: \$44 | 12 TUs: \$264 | 2 Dedicated CUs: \$9,996 |
| **Azure Front Door / CDN Egress** (Edge-cached audio @ ~\$0.035–\$0.06/GB blended) | 100 GB: \$6 | 150 TB: \$6,750 | 1.5 PB: \$48,000 |
| **Origin-to-CDN / Cross-AZ Data Transfer** | \$5 | \$450 | \$3,200 |
| **Azure Key Vault + ACR + Azure Monitor / Log Analytics** | \$35 | \$320 | \$1,850 |
| **Ingestion, Network & Security Subtotal** | **\$90 / mo** | **\$7,784 / mo** | **\$63,046 / mo** |

### 2.4 Total Cost Summary (Before vs. After Optimization)
| Deployment Tier | Monthly PAYG Total | Annual PAYG Total | Optimized Monthly Total | Estimated Savings |
|---|---:|---:|---:|---:|
| **Tier 1 (Dev / 1K Users)** | \$879 | \$10,548 | **\$495** | **43.7%** |
| **Tier 2 (Regional / 100K Users)** | \$12,484 | \$149,808 | **\$7,620** | **39.0%** |
| **Tier 3 (Global / 1M Users)** | \$87,851 | \$1,054,212 | **\$52,710** | **40.0%** |

---

## 3. Cost Distribution Visualization (Tier 2: Regional Production — \$12,484/mo)

```mermaid
xychart-beta
    title "Tier 2 Monthly Cost Breakdown (USD, PAYG)"
    x-axis ["CDN & Egress", "AKS Compute", "Spark Compute", "Storage & Redis", "Event Hubs", "Sec & Ops"]
    y-axis "Monthly Cost (USD)" 0 --> 8000
    bar [7200, 1753, 2208, 739, 264, 320]
```

> **Key Insight**: At streaming scale (Tier 2 & Tier 3), **network egress / audio delivery dominates total spend (55–60%)**, followed by **compute (23–32%)**. Storage is comparatively inexpensive (`< 6%`), which makes CDN caching and adaptive audio compression the single highest-leverage cost levers.

---

## 4. Recommended Cost-Saving Strategies

1. **Azure Reserved Instances (1-Year / 3-Year Commitments) — Save 38% to 62% on Compute**:
   - Baseline AKS gateway nodes and Redis instances run 24/7. Purchasing 3-year Reserved Instances for baseline capacity reduces Tier 2 compute from `\$3,961/mo` to `~\$1,950/mo`.
2. **Azure Spot VMs for Spark Batch & Burst Workers — Save up to 80%**:
   - Run stateless Spark batch backfills and off-peak recommendation model training on Spot node pools with automatic checkpointing in ADLS Gen2.
3. **Aggressive Edge CDN Caching & Opus/Ogg Adaptive Bitrate — Cut Origin Egress by 75%+**:
   - Popular tracks (top 5% of catalog account for ~80% of plays) should be cached at Azure Front Door / CDN PoPs with long `Cache-Control` TTLs. Encoding mobile streams in **Opus 96–128 kbps** instead of 320 kbps MP3 cuts bandwidth costs by over 50% with transparent perceptual quality.
4. **Kubernetes HPA + Time-of-Day Scale-Down — Save 25–35% on Peak Compute**:
   - Music streaming exhibits strong diurnal traffic curves (peak during commutes & evenings, low at 02:00–06:00 local time). Our `HorizontalPodAutoscaler` ([k8s/hpa.yaml](file:///c:/Users/kokil/Downloads/Design%20and%20Implementation%20of%20a%20Scalable%20and%20Secure%20Distributed%20Computing%20System%20for%20Real-Time%20Data%20Processing-%20Spotify%20Music%20Streaming/k8s/hpa.yaml)) automatically scales pods down during troughs while AKS Cluster Autoscaler deallocates idle VMs.
5. **Blob Storage Lifecycle Management**:
   - Automatically transition historical Spark Parquet analytics partitions from **Hot** (`\$0.023/GB`) → **Cool** (`\$0.010/GB`) after 30 days → **Archive** (`\$0.002/GB`) after 180 days, reducing long-term data lake storage costs by `> 85%`.
6. **Event Hubs Auto-Inflate & Compression**:
   - Enable `gzip`/`snappy` batch compression on Kafka producers and configure Event Hubs Auto-Inflate so throughput units scale only during viral spikes instead of staying over-provisioned 24/7.
