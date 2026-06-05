#!/usr/bin/env bash
# Build, push, and run coordinator + workers on Azure Container Instances.
#
# Prerequisites:
#   - docker, az CLI (az login)
#   - ACR + storage account already created (see AZURE_TUTORIAL.md Sections 2 & 4)
#   - Storage Blob Data Contributor on CBDP_AZURE_ACCOUNT
#
# Usage:
#   ./deployAzure.sh                     # build, push, deploy, wait, save results
#   ./deployAzure.sh --workers 8
#   ./deployAzure.sh --hybrid --workers 16   # hybrid scheduler + P2P steal on ACI
#   ./deployAzure.sh --skip-build        # push existing local images only
#   ./deployAzure.sh --skip-build --skip-push   # redeploy images already in ACR
#   ./deployAzure.sh --no-wait           # deploy only, do not wait for completion
#   ./deployAzure.sh --collect           # fetch logs from current run, save to results/
#   ./deployAzure.sh --delete            # remove coordinator + worker* containers
#   ./deployAzure.sh --status            # show container state + coordinator logs
#
#   ./deployAzure.sh --blob-input         # read input from cbdp-input blob container
#   ./deployAzure.sh --filelist <url>     # custom filelist URL for coordinator
#
# Results are saved under results/azure-<timestamp>.log (and results/latest.log).
#
# Environment (optional overrides):
#   AZ_LOCATION          (default: swedencentral)
#   CBDP_RESOURCE_GROUP  (default: cbdp-resourcegroup)
#   CBDP_REGISTRY        (default: cbdpgroup472)
#   CBDP_AZURE_ACCOUNT   (default: cbdpa226)
#   CBDP_AZURE_CONTAINER (default: cbdp-assignment-5)
#   CBDP_INPUT_CONTAINER (default: cbdp-input)
#   CBDP_SCHEDULER_MODE   (central|hybrid; set automatically by --hybrid)
#
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"

HTTP_FILELIST="https://db.in.tum.de/teaching/ws2425/clouddataprocessing/data/filelist.csv"

AZ_LOCATION="${AZ_LOCATION:-swedencentral}"
RESOURCE_GROUP="${CBDP_RESOURCE_GROUP:-cbdp-resourcegroup}"
REGISTRY_NAME="${CBDP_REGISTRY:-cbdpgroup472}"
REGISTRY="${REGISTRY_NAME}.azurecr.io"
CBDP_AZURE_ACCOUNT="${CBDP_AZURE_ACCOUNT:-cbdpa226}"
CBDP_AZURE_CONTAINER="${CBDP_AZURE_CONTAINER:-cbdp-assignment-5}"

WORKERS=4
SUBPARTITIONS=16
HYBRID=0
P2P_PORT=4243
FILELIST_URL=""
BLOB_INPUT=0
SKIP_BUILD=0
SKIP_PUSH=0
NO_WAIT=0
COLLECT_ONLY=0
DELETE_ONLY=0
STATUS_ONLY=0
WAIT_SECONDS=1800
RESULTS_DIR="${RESULTS_DIR:-results}"

usage() {
   sed -n '3,22p' "$0" | sed 's/^# \?//'
   exit "${1:-0}"
}

while [[ $# -gt 0 ]]; do
   case "$1" in
      -h|--help) usage 0 ;;
      --workers) WORKERS="$2"; shift 2 ;;
      --hybrid) HYBRID=1; shift ;;
      --subpartitions) SUBPARTITIONS="$2"; shift 2 ;;
      --filelist) FILELIST_URL="$2"; shift 2 ;;
      --blob-input) BLOB_INPUT=1; shift ;;
      --skip-build) SKIP_BUILD=1; shift ;;
      --skip-push) SKIP_PUSH=1; shift ;;
      --no-wait) NO_WAIT=1; shift ;;
      --collect) COLLECT_ONLY=1; shift ;;
      --wait) WAIT_SECONDS="$2"; shift 2 ;;
      --delete) DELETE_ONLY=1; shift ;;
      --status) STATUS_ONLY=1; shift ;;
      --account) CBDP_AZURE_ACCOUNT="$2"; shift 2 ;;
      --registry) REGISTRY_NAME="$2"; REGISTRY="${REGISTRY_NAME}.azurecr.io"; shift 2 ;;
      --location) AZ_LOCATION="$2"; shift 2 ;;
      *) echo "unknown option: $1" >&2; usage 1 ;;
   esac
done

require_tools() {
   command -v az >/dev/null || { echo "az CLI not found." >&2; exit 1; }
   command -v docker >/dev/null || { echo "docker not found." >&2; exit 1; }
}

acr_password() {
   az acr credential show -n "$REGISTRY_NAME" -g "$RESOURCE_GROUP" \
      --query 'passwords[0].value' -o tsv
}

blob_token() {
   az account get-access-token \
      --resource https://storage.azure.com/ -o tsv --query accessToken
}

list_cbdp_containers() {
   az container list -g "$RESOURCE_GROUP" \
      --query "[?starts_with(name, 'worker') || name=='coordinator'].name" -o tsv
}

delete_containers() {
   local names
   names="$(list_cbdp_containers || true)"
   if [[ -z "$names" ]]; then
      echo "No coordinator/worker containers to delete."
      return 0
   fi
   echo "Deleting: $names"
   while IFS= read -r name; do
      [[ -n "$name" ]] || continue
      az container delete -g "$RESOURCE_GROUP" --name "$name" --yes -o none
   done <<<"$names"
   sleep 5
}

show_status() {
   az container list -g "$RESOURCE_GROUP" -o table
   echo
   if az container show -g "$RESOURCE_GROUP" -n coordinator >/dev/null 2>&1; then
      echo "--- coordinator state ---"
      coordinator_instance_state
      echo "--- coordinator logs ---"
      fetch_coordinator_logs || true
   fi
}

coordinator_instance_state() {
   az container show -g "$RESOURCE_GROUP" -n coordinator \
      --query "containers[0].instanceView" -o json
}

coordinator_container_state() {
   az container show -g "$RESOURCE_GROUP" -n coordinator \
      --query "containers[0].instanceView.currentState.state" -o tsv 2>/dev/null || true
}

coordinator_exit_code() {
   az container show -g "$RESOURCE_GROUP" -n coordinator \
      --query "containers[0].instanceView.currentState.exitCode" -o tsv 2>/dev/null || true
}

fetch_coordinator_logs() {
   local logs=""
   for _ in $(seq 1 5); do
      logs="$(az container logs -g "$RESOURCE_GROUP" -n coordinator 2>/dev/null || true)"
      if [[ -n "$logs" && "$logs" != "None" && "$logs" != "null" ]]; then
         printf '%s\n' "$logs"
         return 0
      fi
      sleep 3
   done
   echo "(coordinator logs not available yet)" >&2
   return 1
}

write_run_meta() {
   local stamp="$1"
   local meta_file="${RESULTS_DIR}/azure-${stamp}.meta"
   {
      echo "timestamp=$stamp"
      echo "resource_group=$RESOURCE_GROUP"
      echo "location=$AZ_LOCATION"
      echo "workers=$WORKERS"
      echo "scheduler_mode=$([ "$HYBRID" -eq 1 ] && echo hybrid || echo central)"
      echo "subpartitions=$SUBPARTITIONS"
      echo "filelist_url=$FILELIST_URL"
      echo "input_source=${INPUT_SOURCE:-http}"
      echo "storage_account=$CBDP_AZURE_ACCOUNT"
      echo "storage_container=$CBDP_AZURE_CONTAINER"
      echo "coordinator_state=$(coordinator_container_state)"
      echo "coordinator_exit_code=$(coordinator_exit_code)"
      if az container show -g "$RESOURCE_GROUP" -n coordinator >/dev/null 2>&1; then
         echo "coordinator_ip=$(az container show -g "$RESOURCE_GROUP" -n coordinator --query ipAddress.ip -o tsv)"
      fi
   } >"$meta_file"
   ln -sfn "$(basename "$meta_file")" "${RESULTS_DIR}/latest.meta"
}

collect_results() {
   local stamp logs log_file
   stamp="$(date +%Y%m%d-%H%M%S)"
   mkdir -p "$RESULTS_DIR"
   log_file="${RESULTS_DIR}/azure-${stamp}.log"
   logs="$(fetch_coordinator_logs || true)"
   printf '%s\n' "$logs" >"$log_file"
   ln -sfn "$(basename "$log_file")" "${RESULTS_DIR}/latest.log"
   write_run_meta "$stamp"
   print_summary "$log_file"
   collect_worker_stats "$stamp"
}

print_summary() {
   local log_file="$1"
   local exit_code
   exit_code="$(coordinator_exit_code)"

   echo
   echo "========== run summary =========="
   echo "coordinator exit code: ${exit_code:-unknown}"
   echo "log file:              $log_file"
   echo

   if [[ -f "$log_file" ]]; then
      if grep -q . <<<"$(grep -E 'idle timeout|collect results|task\(|connect\(\)|blob access' "$log_file" 2>/dev/null || true)"; then
         echo "--- messages ---"
         grep -E 'idle timeout|aggregated|merge phase|collect results|task\(|connect\(\)' "$log_file" || true
         echo
      fi
      echo "--- top 25 (stdout) ---"
      # domain lines: "<name> <count>" without leading log prefix
      awk '/^[^[:space:]]+[[:space:]]+[0-9]+$/{print}' "$log_file" | head -25
   fi
   echo "================================="
}

collect_worker_stats() {
   # Each worker prints its per-operation [stats] lines (blob put/get ms/op,
   # per-partition dl+parse vs write) at process exit, but only when CBDP_STATS
   # is set. Pull them into one file keyed to the same timestamp as the
   # coordinator log, so an instrumented run's latency breakdown is captured
   # without manual `az container logs` per worker.
   local stamp="$1" out i state
   [[ -n "${CBDP_STATS:-}" ]] || return 0

   out="${RESULTS_DIR}/worker-stats-${stamp}.txt"
   echo "Collecting worker stats to $out (waiting for workers to terminate) ..."
   : >"$out"

   # Stats print on exit, so wait for workers to terminate first — but poll all
   # of them together with one overall timeout (~90s), not 60s each serially.
   for _ in $(seq 1 45); do
      local pending=0
      for i in $(seq 1 "$WORKERS"); do
         state="$(az container show -g "$RESOURCE_GROUP" -n "worker$i" \
            --query "containers[0].instanceView.currentState.state" -o tsv 2>/dev/null || true)"
         [[ "$state" == "Terminated" ]] || pending=$((pending + 1))
      done
      [[ "$pending" -eq 0 ]] && break
      sleep 2
   done

   for i in $(seq 1 "$WORKERS"); do
      {
         echo "########## worker$i ##########"
         az container logs -g "$RESOURCE_GROUP" -n "worker$i" 2>/dev/null \
            | grep -E '\[stats' || echo "(no stats lines)"
      } >>"$out"
   done
   echo "Worker stats saved: $out"
}

wait_and_collect_results() {
   local stamp log_file
   stamp="$(date +%Y%m%d-%H%M%S)"
   mkdir -p "$RESULTS_DIR"
   log_file="${RESULTS_DIR}/azure-${stamp}.log"

   echo "Streaming coordinator logs to $log_file (timeout ${WAIT_SECONDS}s) ..."
   echo "(full clickbench can take several minutes)"
   echo

   # --follow prints output live, but on reconnect the az CLI re-emits buffered
   # lines, which duplicates them in the saved file (we saw each line ×3, and a
   # stuck run logged its one line 440×). Stream to the console for a live view,
   # then overwrite the saved file with a single clean fetch once the container
   # has stopped so the authoritative log is de-duplicated.
   if ! timeout "$WAIT_SECONDS" az container logs -g "$RESOURCE_GROUP" -n coordinator --follow \
      | tee "$log_file"; then
      echo >&2
      echo "Log stream ended (timeout or container stopped)." >&2
   fi

   if [[ "$(coordinator_container_state)" == "Terminated" ]]; then
      local clean
      clean="$(az container logs -g "$RESOURCE_GROUP" -n coordinator 2>/dev/null || true)"
      if [[ -n "$clean" && "$clean" != "None" && "$clean" != "null" ]]; then
         printf '%s\n' "$clean" >"$log_file"
      fi
   fi

   ln -sfn "$(basename "$log_file")" "${RESULTS_DIR}/latest.log"
   write_run_meta "$stamp"
   print_summary "$log_file"
   collect_worker_stats "$stamp"
}

build_images() {
   echo "Building Docker images (compile inside ubuntu:22.04) ..."
   docker build -t cbdp_coordinator --target coordinator .
   docker build -t cbdp_worker --target worker .
}

push_images() {
   echo "Logging into ACR $REGISTRY ..."
   az acr login --name "$REGISTRY_NAME" >/dev/null
   docker tag cbdp_coordinator "$REGISTRY/cbdp_coordinator:latest"
   docker tag cbdp_worker "$REGISTRY/cbdp_worker:latest"
   echo "Pushing to $REGISTRY ..."
   docker push "$REGISTRY/cbdp_coordinator:latest"
   docker push "$REGISTRY/cbdp_worker:latest"
}

deploy_containers() {
   local acr_pass i coord_dns_label coord_fqdn
   acr_pass="$(acr_password)"
   export CBDP_AZURE_ACCOUNT CBDP_AZURE_CONTAINER
   export CBDP_AZURE_TOKEN
   CBDP_AZURE_TOKEN="$(blob_token)"

   if [[ -n "$FILELIST_URL" ]]; then
      INPUT_SOURCE="custom"
   elif [[ "$BLOB_INPUT" -eq 1 ]]; then
      echo "Refreshing blob input filelist (SAS) ..."
      FILELIST_URL="$("$ROOT/uploadInputAzure.sh" --filelist-url | tail -1)"
      INPUT_SOURCE="blob"
   else
      FILELIST_URL="$HTTP_FILELIST"
      INPUT_SOURCE="http"
   fi
   echo "Filelist:       $INPUT_SOURCE"
   echo "Subpartitions:  $SUBPARTITIONS"

   echo "Checking blob access ..."
   az storage container create --account-name "$CBDP_AZURE_ACCOUNT" \
      --name "$CBDP_AZURE_CONTAINER" --auth-mode login -o none
   if ! az storage blob list --account-name "$CBDP_AZURE_ACCOUNT" \
      --container-name "$CBDP_AZURE_CONTAINER" --auth-mode login -o none; then
      echo "blob access failed — assign Storage Blob Data Contributor on $CBDP_AZURE_ACCOUNT" >&2
      exit 1
   fi

   delete_containers

   # Give the coordinator a deterministic DNS name so workers can target it
   # without first querying its IP. This lets us create the coordinator and the
   # workers *concurrently* instead of waiting for the coordinator's IP — the two
   # container cold-starts (~30 s each on ACI) then overlap rather than add up.
   # Workers retry-connect by name until the coordinator is up (see worker.cpp).
   coord_dns_label="${CBDP_DNS_LABEL:-cbdp-coord-$RANDOM$RANDOM}"
   coord_fqdn="${coord_dns_label}.${AZ_LOCATION}.azurecontainer.io"
   echo "Coordinator FQDN: $coord_fqdn"

   scheduler_env=()
   if [[ "$HYBRID" -eq 1 ]]; then
      scheduler_env+=(CBDP_SCHEDULER_MODE=hybrid)
      echo "Scheduler:      hybrid (shared-state claims + P2P steal on port $P2P_PORT)"
   else
      echo "Scheduler:      central"
   fi

   coord_env=(
      CBDP_FILELIST_URL="$FILELIST_URL"
      CBDP_SUBPARTITIONS="$SUBPARTITIONS"
      CBDP_AZURE_ACCOUNT="$CBDP_AZURE_ACCOUNT"
      CBDP_AZURE_TOKEN="$CBDP_AZURE_TOKEN"
      CBDP_AZURE_CONTAINER="$CBDP_AZURE_CONTAINER"
      CBDP_STATS="${CBDP_STATS:-}"
   )
   coord_env+=("${scheduler_env[@]}")

   echo "Creating coordinator + $WORKERS worker(s) on Azure ($AZ_LOCATION), in parallel ..."
   az container create -g "$RESOURCE_GROUP" --location "$AZ_LOCATION" \
      --name coordinator \
      --image "$REGISTRY/cbdp_coordinator:latest" \
      --os-type Linux \
      --registry-login-server "$REGISTRY" \
      --registry-username "$REGISTRY_NAME" \
      --registry-password "$acr_pass" \
      --restart-policy Never \
      --cpu 2 --memory 2 \
      --ip-address Public \
      --ports 4242 \
      --dns-name-label "$coord_dns_label" \
      --environment-variables "${coord_env[@]}" \
      -o none &

   for i in $(seq 1 "$WORKERS"); do
      worker_dns_label="${CBDP_WORKER_DNS_PREFIX:-cbdp-w${i}}-$RANDOM$RANDOM"
      worker_fqdn="${worker_dns_label}.${AZ_LOCATION}.azurecontainer.io"
      worker_env=(
         CBDP_COORDINATOR="$coord_fqdn"
         CBDP_AZURE_ACCOUNT="$CBDP_AZURE_ACCOUNT"
         CBDP_AZURE_TOKEN="$CBDP_AZURE_TOKEN"
         CBDP_AZURE_CONTAINER="$CBDP_AZURE_CONTAINER"
         CBDP_STATS="${CBDP_STATS:-}"
      )
      worker_env+=("${scheduler_env[@]}")
      if [[ "$HYBRID" -eq 1 ]]; then
         worker_env+=(
            CBDP_P2P_HOST="$worker_fqdn"
            CBDP_P2P_PORT="$P2P_PORT"
         )
      fi

      if [[ "$HYBRID" -eq 1 ]]; then
         az container create -g "$RESOURCE_GROUP" --location "$AZ_LOCATION" \
            --name "worker$i" \
            --image "$REGISTRY/cbdp_worker:latest" \
            --os-type Linux \
            --registry-login-server "$REGISTRY" \
            --registry-username "$REGISTRY_NAME" \
            --registry-password "$acr_pass" \
            --restart-policy Never \
            --cpu 1 --memory 1 \
            --ip-address Public \
            --ports "$P2P_PORT" \
            --dns-name-label "$worker_dns_label" \
            --environment-variables "${worker_env[@]}" \
            -o none &
      else
         az container create -g "$RESOURCE_GROUP" --location "$AZ_LOCATION" \
            --name "worker$i" \
            --image "$REGISTRY/cbdp_worker:latest" \
            --os-type Linux \
            --registry-login-server "$REGISTRY" \
            --registry-username "$REGISTRY_NAME" \
            --registry-password "$acr_pass" \
            --restart-policy Never \
            --cpu 1 --memory 1 \
            --environment-variables "${worker_env[@]}" \
            -o none &
      fi
   done
   wait

   echo "Deployed. Coordinator listens on $coord_fqdn:4242"
   if [[ "$HYBRID" -eq 1 ]]; then
      echo "Hybrid workers expose P2P steal on port $P2P_PORT (public DNS per worker)."
   fi
}

require_tools

echo "Resource group: $RESOURCE_GROUP"
echo "Registry:       $REGISTRY"
echo "Storage:        $CBDP_AZURE_ACCOUNT / $CBDP_AZURE_CONTAINER"
echo "Location:       $AZ_LOCATION"
echo "Workers:        $WORKERS"
echo "Scheduler:      $([ "$HYBRID" -eq 1 ] && echo hybrid || echo central)"
echo "CLI user:       $(az account show --query user.name -o tsv)"

if [[ "$DELETE_ONLY" -eq 1 ]]; then
   delete_containers
   exit 0
fi

if [[ "$STATUS_ONLY" -eq 1 ]]; then
   show_status
   exit 0
fi

if [[ "$COLLECT_ONLY" -eq 1 ]]; then
   collect_results
   exit 0
fi

if [[ "$SKIP_BUILD" -eq 0 ]]; then
   build_images
fi

if [[ "$SKIP_PUSH" -eq 0 ]]; then
   push_images
fi

deploy_containers

if [[ "$NO_WAIT" -eq 0 ]]; then
   wait_and_collect_results
else
   echo "Skipping wait (--no-wait). Later: ./deployAzure.sh --collect"
fi
