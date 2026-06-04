#!/usr/bin/env bash
# Upload clickbench input partitions to Azure Blob (Section 1.iii).
#
# Creates a separate input container (default cbdp-input). Shared-state blobs
# stay in cbdp-assignment-5 and are cleared each run by the coordinator.
#
# Usage:
#   ./uploadInputAzure.sh                  # download + upload ~100 partitions (~1 GB, once)
#   ./uploadInputAzure.sh --filelist-url   # refresh SAS tokens, print coordinator URL
#   ./uploadInputAzure.sh --status         # show input container blob count
#
# Environment:
#   CBDP_AZURE_ACCOUNT   (default: cbdpa226)
#   CBDP_INPUT_CONTAINER (default: cbdp-input)
#   SAS_HOURS            (default: 12)
#
set -euo pipefail

CBDP_AZURE_ACCOUNT="${CBDP_AZURE_ACCOUNT:-cbdpa226}"
INPUT_CONTAINER="${CBDP_INPUT_CONTAINER:-cbdp-input}"
SAS_HOURS="${SAS_HOURS:-12}"
COURSE_FILELIST="${COURSE_FILELIST:-https://db.in.tum.de/teaching/ws2425/clouddataprocessing/data/filelist.csv}"
FILELIST_BLOB="filelist.csv"

URL_ONLY=0
STATUS_ONLY=0

while [[ $# -gt 0 ]]; do
   case "$1" in
      --filelist-url) URL_ONLY=1; shift ;;
      --status) STATUS_ONLY=1; shift ;;
      -h|--help)
         sed -n '3,16p' "$0" | sed 's/^# \?//'
         exit 0
         ;;
      *) echo "unknown option: $1" >&2; exit 1 ;;
   esac
done

command -v az >/dev/null || { echo "az CLI not found." >&2; exit 1; }

sas_expiry() {
   date -u -d "+${SAS_HOURS} hours" '+%Y-%m-%dT%H:%MZ'
}

blob_read_url() {

   
   local blob="$1"
   local expiry sas
   expiry="$(sas_expiry)"
   sas="$(az storage blob generate-sas \
      --account-name "$CBDP_AZURE_ACCOUNT" \
      --container-name "$INPUT_CONTAINER" \
      --name "$blob" \
      --permissions r \
      --expiry "$expiry" \
      --auth-mode login \
      --as-user \
      -o tsv)"
   printf 'https://%s.blob.core.windows.net/%s/%s?%s\n' \
      "$CBDP_AZURE_ACCOUNT" "$INPUT_CONTAINER" "$blob" "$sas"
}

ensure_container() {
   az storage container create --account-name "$CBDP_AZURE_ACCOUNT" \
      --name "$INPUT_CONTAINER" --auth-mode login -o none
}

if [[ "$STATUS_ONLY" -eq 1 ]]; then
   echo "Account:   $CBDP_AZURE_ACCOUNT"
   echo "Container: $INPUT_CONTAINER"
   az storage blob list --account-name "$CBDP_AZURE_ACCOUNT" \
      --container-name "$INPUT_CONTAINER" --auth-mode login \
      --query "length(@)" -o tsv 2>/dev/null | xargs -I{} echo "Blobs: {}"
   exit 0
fi

ensure_container

mapfile -t partition_urls < <(curl -fsSL "$COURSE_FILELIST" | sed '/^[[:space:]]*$/d')

if [[ "$URL_ONLY" -eq 0 ]]; then
   echo "Partitions: ${#partition_urls[@]}" >&2
   n=0
   for url in "${partition_urls[@]}"; do
      blob="$(basename "$url")"
      if az storage blob exists --account-name "$CBDP_AZURE_ACCOUNT" \
         --container-name "$INPUT_CONTAINER" --name "$blob" --auth-mode login \
         --query exists -o tsv | grep -q true; then
         continue
      fi
      n=$(( n + 1 ))
      echo "[$n] upload $blob ..." >&2
      tmp="$(mktemp)"
      curl -fsSL "$url" -o "$tmp"
      az storage blob upload --account-name "$CBDP_AZURE_ACCOUNT" \
         --container-name "$INPUT_CONTAINER" --name "$blob" \
         --file "$tmp" --auth-mode login -o none
      rm -f "$tmp"
   done
fi

echo "Writing filelist with fresh SAS tokens ..." >&2
tmp_list="$(mktemp)"
for url in "${partition_urls[@]}"; do
   blob_read_url "$(basename "$url")" >>"$tmp_list"
done
az storage blob upload --account-name "$CBDP_AZURE_ACCOUNT" \
   --container-name "$INPUT_CONTAINER" --name "$FILELIST_BLOB" \
   --file "$tmp_list" --overwrite --auth-mode login -o none
rm -f "$tmp_list"

filelist_url="$(blob_read_url "$FILELIST_BLOB")"
echo "$filelist_url"
