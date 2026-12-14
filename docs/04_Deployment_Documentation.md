# Deployment Documentation
## Cloud & Local Setup Guide (Microsoft Azure AKS, Blob Storage, Event Hubs & Docker)

---

## 1. Prerequisites

| Tool | Minimum Version | Purpose |
|---|---|---|
| **Python** | 3.10+ | Local prototype execution, unit tests, and benchmark suite |
| **Docker & Docker Compose** | 24.0+ / v2 | Local multi-container stack (Kafka, MinIO, Redis, Spark, Gateway) |
| **Azure CLI (`az`)** | 2.60+ | Provisioning AKS, ACR, Event Hubs, Blob Storage, Key Vault |
| **kubectl** | 1.29+ | Deploying and inspecting Kubernetes resources |
| **Helm** | 3.14+ | Installing NGINX Ingress Controller, cert-manager, and Prometheus |

---

## 2. Local Development & Verification

### 2.1 Zero-Dependency Python Prototype
```bash
# 1. Run automated unit & security test suite
python -m unittest discover -s tests -v

# 2. Run end-to-end interactive demo (Auth, Streaming, Spark-style Aggregator, Failover, GDPR)
python scripts/demo.py

# 3. Run load, stress/chaos, and horizontal scalability benchmarks + regenerate SVG charts
python scripts/benchmark.py

# 4. Start the API Gateway HTTP server locally (port 8080)
python -m src.app
```

### 2.2 Full Distributed Stack via Docker Compose
Starts **Apache Kafka (KRaft)**, **MinIO (distributed object storage)**, **Redis**, **Apache Spark Structured Streaming**, and the **API Gateway**:
```bash
docker compose up --build -d
docker compose ps
curl http://localhost:8080/health
```

---

## 3. Step-by-Step Deployment on Microsoft Azure

### Step 1: Authenticate & Create Resource Group
```bash
az login
export LOCATION="eastus"
export RG="rg-spotify-distributed-prod"
export ACR_NAME="spotifyacr2026"
export AKS_NAME="aks-spotify-streaming"
export STORAGE_ACCT="spotifystreamdata2026"
export EH_NAMESPACE="spotify-eventhubs-2026"
export KV_NAME="kv-spotify-secrets-2026"

az group create --name $RG --location $LOCATION
```

### Step 2: Provision Azure Blob Storage / ADLS Gen2 (Distributed Audio & Data Lake)
Enable **Hierarchical Namespace** (`--hns true`) so Apache Spark can read/write Parquet via the HDFS-compatible `abfss://` protocol, with Zone-Redundant Storage (`Standard_ZRS`):
```bash
az storage account create \
  --name $STORAGE_ACCT \
  --resource-group $RG \
  --location $LOCATION \
  --sku Standard_ZRS \
  --kind StorageV2 \
  --hns true \
  --min-tls-version TLS1_2 \
  --allow-blob-public-access false

# Create containers for audio chunks and Spark Parquet data lake
az storage container create --name audio-chunks --account-name $STORAGE_ACCT --auth-mode login
az storage container create --name datalake --account-name $STORAGE_ACCT --auth-mode login
```

### Step 3: Provision Azure Event Hubs (Kafka-Compatible Event Ingestion)
```bash
az eventhubs namespace create \
  --name $EH_NAMESPACE \
  --resource-group $RG \
  --location $LOCATION \
  --sku Standard \
  --enable-kafka true \
  --enable-auto-inflate true \
  --maximum-throughput-units 20

az eventhubs eventhub create \
  --name playback-events \
  --namespace-name $EH_NAMESPACE \
  --resource-group $RG \
  --partition-count 16 \
  --message-retention 3
```

### Step 4: Provision Azure Key Vault & Store Secrets
```bash
az keyvault create --name $KV_NAME --resource-group $RG --location $LOCATION --enable-rbac-authorization true

# Store rotated production keys
az keyvault secret set --vault-name $KV_NAME --name "JWT-SECRET" --value "$(openssl rand -hex 32)"
az keyvault secret set --vault-name $KV_NAME --name "ENCRYPTION-MASTER-KEY" --value "$(openssl rand -hex 32)"
az keyvault secret set --vault-name $KV_NAME --name "PII-HASH-SALT" --value "$(openssl rand -hex 32)"
```

### Step 5: Build & Push Container Images to Azure Container Registry (ACR)
```bash
az acr create --resource-group $RG --name $ACR_NAME --sku Standard
az acr login --name $ACR_NAME

docker build -f docker/Dockerfile.gateway -t $ACR_NAME.azurecr.io/spotify-gateway:1.0.0 .
docker build -f docker/Dockerfile.spark   -t $ACR_NAME.azurecr.io/spotify-spark-processor:1.0.0 .

docker push $ACR_NAME.azurecr.io/spotify-gateway:1.0.0
docker push $ACR_NAME.azurecr.io/spotify-spark-processor:1.0.0
```

### Step 6: Provision Azure Kubernetes Service (AKS) with Cluster Autoscaler
```bash
az aks create \
  --resource-group $RG \
  --name $AKS_NAME \
  --node-count 3 \
  --enable-cluster-autoscaler \
  --min-count 3 \
  --max-count 15 \
  --node-vm-size Standard_D4s_v5 \
  --zones 1 2 3 \
  --network-plugin azure \
  --network-policy calico \
  --enable-addons monitoring,azure-keyvault-secrets-provider \
  --attach-acr $ACR_NAME \
  --generate-ssh-keys

az aks get-credentials --resource-group $RG --name $AKS_NAME
```

### Step 7: Install NGINX Ingress Controller & cert-manager (TLS 1.3)
```bash
helm repo add ingress-nginx https://kubernetes.github.io/ingress-nginx
helm repo add jetstack https://charts.jetstack.io
helm repo update

helm install ingress-nginx ingress-nginx/ingress-nginx \
  --namespace ingress-nginx --create-namespace

helm install cert-manager jetstack/cert-manager \
  --namespace cert-manager --create-namespace \
  --set installCRDs=true
```

### Step 8: Deploy Kubernetes Manifests
```bash
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/configmap-secrets.yaml
kubectl apply -f k8s/gateway-deployment.yaml
kubectl apply -f k8s/spark-streaming-deployment.yaml
kubectl apply -f k8s/hpa.yaml
kubectl apply -f k8s/ingress-tls.yaml
kubectl apply -f k8s/network-policy.yaml

# Verify pods, HPA, and Ingress
kubectl -n spotify-streaming get pods,svc,hpa,ingress
```

---

## 4. Maintenance & Observability Guidelines

- **Metrics & Dashboards**: Gateway pods expose `/metrics` with `prometheus.io/scrape: "true"` annotations. Deploy `kube-prometheus-stack` via Helm to visualize p50/p95/p99 latency, rate-limit rejections, Kafka consumer lag, and storage failover reads.
- **Zero-Downtime Upgrades**: `gateway-deployment.yaml` enforces `maxUnavailable: 0, maxSurge: 1` with readiness probes on `/health`. Roll out new versions via:
  ```bash
  kubectl -n spotify-streaming set image deployment/spotify-gateway gateway=$ACR_NAME.azurecr.io/spotify-gateway:1.1.0
  kubectl -n spotify-streaming rollout status deployment/spotify-gateway
  ```
- **Secret Rotation**: Rotate `JWT_SECRET` and `PII_HASH_SALT` quarterly in Azure Key Vault; use dual-key verification windows during rotation so active listener tokens remain valid until expiry.
- **Disaster Recovery**: Enable Blob Storage Soft Delete (14 days), Point-in-Time Restore, and Geo-Redundant Storage (`GRS`) for the `datalake` container. Maintain Spark checkpoints in durable ADLS Gen2 storage so stream jobs resume with exactly-once semantics after restarts.

---

## 5. Troubleshooting Guide

| Symptom | Likely Root Cause | Diagnostic Command & Resolution |
|---|---|---|
| Pods stuck in `CrashLoopBackOff` | Missing Key Vault secret or malformed env var | `kubectl -n spotify-streaming logs deploy/spotify-gateway --previous`; verify `spotify-secrets` keys match `src/config.py`. |
| `503 Service Unavailable` at Ingress | All pods failed readiness probe or blocked by `NetworkPolicy` | `kubectl -n spotify-streaming describe pods`; verify `ingress-nginx` namespace has label `kubernetes.io/metadata.name=ingress-nginx`. |
| `429 Too Many Requests` under normal load | Client NAT sharing a single IP hitting token-bucket burst | Increase `RATE_LIMIT_RPS` / `RATE_LIMIT_BURST` in `k8s/configmap-secrets.yaml` and key rate limiter by `user_id` for authenticated routes. |
| Rising Kafka / Event Hubs consumer lag | Spark executors under-provisioned or skew on hot partition | Increase `SPARK_SHUFFLE_PARTITIONS` and Event Hubs partitions (`16 -> 32`); scale `spotify-spark-processor` replicas. |
| HPA shows `<unknown>` for CPU target | `metrics-server` not running in cluster | `kubectl get apiservice v1beta1.metrics.k8s.io`; ensure AKS metrics-server add-on is healthy and containers specify `resources.requests`. |
| TLS handshake error on Ingress | `cert-manager` Let's Encrypt HTTP-01 challenge failed | `kubectl -n spotify-streaming describe certificate spotify-tls-cert`; verify DNS A-record points to Ingress LoadBalancer IP. |
