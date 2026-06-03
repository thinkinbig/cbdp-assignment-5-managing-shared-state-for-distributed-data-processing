## 1. Microsoft Azure — student credits and CLI

Deploy the Assignment 5 coordinator/worker stack on Azure. Shared state between the
aggregate and merge phases uses **Azure Blob Storage** when `CBDP_AZURE_ACCOUNT` and
`CBDP_AZURE_TOKEN` are set (see Section 2).

Before proceeding, activate your institutional Microsoft account through
[TUM Online](https://campus.tum.de/) (Microsoft 365 tile, bottom right; allow 1–2 hours).
Check activation at [myaccount.microsoft.com](https://myaccount.microsoft.com/).

Register for student credits:
[Azure for Students](https://azure.microsoft.com/en-us/free/students/) with your `@mytum.de` /
`@tum.de` email (Start Free → Sign in to an organization → `tum.de` or `in.tum.de`).

Portal: https://portal.azure.com/#home  
Confirm credits under
[Cost Management + Billing](https://portal.azure.com/#view/Microsoft_Azure_GTM/ModernBillingMenuBlade/~/Overview).

Install tools on your machine:

```bash
sudo apt install cmake g++ libcurl4-openssl-dev libssl-dev uuid-dev docker.io
# Azure CLI: https://learn.microsoft.com/en-us/cli/azure/install-azure-cli-linux
az login
az account list -o table   # should show "Azure for Students", State Enabled
```

**`SubscriptionNotFound` when creating a storage account is usually not “you need to pay”.**
It often means the **Microsoft.Storage** resource provider is not registered yet (Section 2).

---

## 2. Storage account and shared state (do this first)

Assignment 5 stores intermediate aggregates and per-subpartition top-25 results in a blob
container (default name `cbdp-assignment-5`). Coordinator and workers must use the **same**
storage account, container, and access token.

### 2.1 Pick a region

Azure for Students may **block some regions** (e.g. `westeurope`) with
`RequestDisallowedByAzure`. Use a region that works for your subscription. TUM accounts
often succeed with **`swedencentral`**:

```bash
export AZ_LOCATION=swedencentral
az group create --name cbdp-resourcegroup --location "$AZ_LOCATION"
```

If creation fails, try another region from `az account list-locations -o table`, or create
the resource group in the portal and note which region succeeded.

### 2.2 Register the Storage resource provider

Required once per subscription. Without it, `az storage account create` may fail with
misleading `SubscriptionNotFound`:

```bash
az provider register --namespace Microsoft.Storage
# Wait until Registered (can take 1–2 minutes):
az provider show -n Microsoft.Storage --query registrationState -o tsv
```

In the portal: **Subscriptions → Azure for Students → Resource providers →
Microsoft.Storage → Register**.

### 2.3 Create the storage account

Name must be **globally unique**, 3–24 characters, **lowercase letters and digits only**:

```bash
STORAGE_NAME="cbdp$(openssl rand -hex 3)"   # example: cbdpa1b2c3
az storage account create \
  --name "$STORAGE_NAME" \
  --resource-group cbdp-resourcegroup \
  --location "$AZ_LOCATION" \
  --sku Standard_LRS
echo "Storage account: $STORAGE_NAME"
```

### 2.4 IAM role (required for blob access token)

In the portal: open the storage account → **Access control (IAM)** → **Add role assignment**
→ role **Storage Blob Data Contributor** → assign your user (`go72wog@mytum.de` or similar).

CLI alternative (replace with your user object id if needed):

```bash
az role assignment create \
  --role "Storage Blob Data Contributor" \
  --assignee "$(az ad signed-in-user-id)" \
  --scope "$(az storage account show -n "$STORAGE_NAME" -g cbdp-resourcegroup --query id -o tsv)"
```

### 2.5 Access token and environment variables

Tokens from `az account get-access-token` expire in about **one hour** — re-export before
long runs.

```bash
export CBDP_AZURE_ACCOUNT="$STORAGE_NAME"
export CBDP_AZURE_TOKEN=$(az account get-access-token \
  --resource https://storage.azure.com/ -o tsv --query accessToken)
# optional; default is cbdp-assignment-5
export CBDP_AZURE_CONTAINER=cbdp-assignment-5
```

### 2.6 Quick test on your laptop (before Docker)

Build once (path must match the `Dockerfile`; see Section 3):

```bash
cmake -S . -B cmake-build-debug && cmake --build cmake-build-debug -j
```

**One command** (refreshes token, checks blob access, starts coordinator + workers):

```bash
BUILD_DIR=cmake-build-debug ./runAzure.sh              # full clickbench
BUILD_DIR=cmake-build-debug ./runAzure.sh --quick      # data/test.csv smoke test
BUILD_DIR=build ./runAzure.sh --workers 8              # if you use ./build
```

Manual two-terminal run (equivalent):

```bash
export CBDP_AZURE_ACCOUNT=<storage-account>
export CBDP_AZURE_TOKEN=$(az account get-access-token \
  --resource https://storage.azure.com/ -o tsv --query accessToken)
./cmake-build-debug/coordinator \
  "https://db.in.tum.de/teaching/ws2425/clouddataprocessing/data/filelist.csv" \
  4242 16
# other terminal(s):
./cmake-build-debug/worker localhost 4242
```

Success: coordinator prints the **overall top 25** and phase timings
(`aggregate phase: …`, `merge phase: …`).

---

## 3. Dockerize the application

The `Dockerfile` copies binaries from `cmake-build-debug/` and expects Azure env vars at
runtime for blob-backed shared state.

```bash
cmake -S . -B cmake-build-debug && cmake --build cmake-build-debug -j

docker build -t cbdp_coordinator --target coordinator .
docker build -t cbdp_worker --target worker .
docker network create cbdp_net
```

Local Docker run **with Azure shared state** (after Section 2):

```bash
docker run -d --network=cbdp_net --name=coordinator \
  -e CBDP_AZURE_ACCOUNT -e CBDP_AZURE_TOKEN -e CBDP_AZURE_CONTAINER \
  cbdp_coordinator

docker run --network=cbdp_net -d \
  -e CBDP_COORDINATOR=coordinator \
  -e CBDP_AZURE_ACCOUNT -e CBDP_AZURE_TOKEN -e CBDP_AZURE_CONTAINER \
  cbdp_worker

docker ps
docker logs -f coordinator    # top-25 output + phase timings
```

Without Azure env vars, containers fall back to a local `./shared_state` directory inside
each container (not shared between coordinator and workers — only use for smoke tests).

Cleanup:

```bash
docker rm -f coordinator $(docker ps -aq --filter ancestor=cbdp_worker)
docker network rm cbdp_net
```

---

## 4. Deploy and run on Azure Container Instances

Follow the
[deploy container instance](https://learn.microsoft.com/en-us/training/modules/intro-to-containers/6-deploy-docker-image-to-container-instance)
flow. Use the **same** `AZ_LOCATION` as Section 2.

```bash
az login
export AZ_LOCATION=swedencentral   # or your working region

# Re-export if the token may have expired:
export CBDP_AZURE_ACCOUNT="<your-storage-account-name>"
export CBDP_AZURE_TOKEN=$(az account get-access-token \
  --resource https://storage.azure.com/ -o tsv --query accessToken)
export CBDP_AZURE_CONTAINER=cbdp-assignment-5

# Resource group (skip if cbdp-resourcegroup already exists)
az group create --name cbdp-resourcegroup --location "$AZ_LOCATION"

# Container registry — name must be globally unique (letters+digits only)
REGISTRY_NAME="cbdpgroup999"   # change to your group id
az acr create --name "$REGISTRY_NAME" --resource-group cbdp-resourcegroup \
  --sku standard --admin-enabled true --location "$AZ_LOCATION"
az acr credential show --name "$REGISTRY_NAME" --resource-group cbdp-resourcegroup
docker login "$REGISTRY_NAME.azurecr.io"

docker tag cbdp_coordinator "$REGISTRY_NAME.azurecr.io/cbdp_coordinator"
docker push "$REGISTRY_NAME.azurecr.io/cbdp_coordinator"
docker tag cbdp_worker "$REGISTRY_NAME.azurecr.io/cbdp_worker"
docker push "$REGISTRY_NAME.azurecr.io/cbdp_worker"
az acr repository list --name "$REGISTRY_NAME" --resource-group cbdp-resourcegroup

az network vnet create -g cbdp-resourcegroup --name cbdpVnet --location "$AZ_LOCATION"
az network vnet subnet create -g cbdp-resourcegroup --vnet-name cbdpVnet \
  -n cbdpSubnet --address-prefixes 10.0.0.0/24

# Coordinator — pass Azure credentials into the container
az container create -g cbdp-resourcegroup --location "$AZ_LOCATION" \
  --vnet cbdpVnet --subnet cbdpSubnet --restart-policy Never \
  --name coordinator --image "$REGISTRY_NAME.azurecr.io/cbdp_coordinator" \
  --environment-variables \
    CBDP_AZURE_ACCOUNT="$CBDP_AZURE_ACCOUNT" \
    CBDP_AZURE_TOKEN="$CBDP_AZURE_TOKEN" \
    CBDP_AZURE_CONTAINER="$CBDP_AZURE_CONTAINER"

COORDINATOR=$(az container show -g cbdp-resourcegroup --name coordinator \
  --query ipAddress.ip -o tsv)
echo "Coordinator IP: $COORDINATOR"

# Workers — same Azure env + coordinator hostname on the VNet
az container create -g cbdp-resourcegroup --location "$AZ_LOCATION" \
  --vnet cbdpVnet --subnet cbdpSubnet --restart-policy Never \
  --name "worker$RANDOM" --image "$REGISTRY_NAME.azurecr.io/cbdp_worker" \
  --environment-variables \
    CBDP_COORDINATOR="$COORDINATOR" \
    CBDP_AZURE_ACCOUNT="$CBDP_AZURE_ACCOUNT" \
    CBDP_AZURE_TOKEN="$CBDP_AZURE_TOKEN" \
    CBDP_AZURE_CONTAINER="$CBDP_AZURE_CONTAINER"

# Start more workers by repeating the last command with a new --name

az container logs --name coordinator -g cbdp-resourcegroup

# Delete when done (saves credits)
az container list -g cbdp-resourcegroup -o table
az container delete --name coordinator -g cbdp-resourcegroup --yes
# delete workers by name as well
```

**Section 1 (report):** use these logs and the container **Metrics** blade for CPU/network
screenshots. For pre-uploaded input (Section 1.iii), upload partitions + `filelist.csv` to
the same storage account and point the coordinator at a blob-backed filelist URL.

---

## 5. Container monitoring and cost

Verify resources:
https://portal.azure.com/#view/HubsExtension/BrowseAll

<img src="screenshots/resources.png" width="512"/>

Per-container CPU, memory, and network:
<img src="screenshots/monitoring.png" width="512"/>

Check remaining credits:
<img src="screenshots/billing.png" width="512"/>

Always **delete** container instances and unused registries when finished.

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|--------|----------------|-----|
| `SubscriptionNotFound` on `az storage account create` | `Microsoft.Storage` not registered | Section 2.2 |
| `RequestDisallowedByAzure` / region policy | Region not allowed for your student sub | Use `swedencentral` or another region from portal/CLI |
| `shared-state reset` / HTTP 403 on blob | Missing **Storage Blob Data Contributor** | Section 2.4 |
| Coordinator idle timeout, no workers | No worker connected within 120s | Start workers; check `CBDP_COORDINATOR` IP |
| Workers OK locally, blobs empty in Azure | Azure env vars not passed into containers | Section 4 `environment-variables` |
| Run stops mid-job | Token expired (~1h) | Re-run `export CBDP_AZURE_TOKEN=...` and recreate containers |
