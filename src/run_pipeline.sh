#!/usr/bin/env bash
# End-to-end pipeline, to run from the root of the repository in the Onyxia
# vscode-pyspark service. Every step is idempotent: the script can be re-run as is.
#
#   bash src/run_pipeline.sh            # all steps
#   bash src/run_pipeline.sh ingest     # 1. Kubernetes Job -> S3 bronze
#   bash src/run_pipeline.sh transform  # 2. dbt build      -> S3 silver + gold
#   bash src/run_pipeline.sh verify     # 3. independent verification
set -euo pipefail

STEP="${1:-all}"
# The AWS "default" profile lives in $HOME, which is lost when the Onyxia service restarts:
# rebuild it from the AWS_* variables injected by Onyxia when it is missing.
if ! aws configure list --profile default >/dev/null 2>&1; then
  for k in aws_access_key_id aws_secret_access_key aws_session_token; do
    aws configure set "$k" "$(printenv "${k^^}")" --profile default
  done
  aws configure set region "${AWS_DEFAULT_REGION:-us-east-1}" --profile default
  aws configure set endpoint_url "https://$AWS_S3_ENDPOINT" --profile default
fi
export AWS_PAGER=""
export LAB_BUCKET_NAME="${LAB_BUCKET_NAME:-$KUBERNETES_NAMESPACE}"
export LAKE_ROOT="s3://$LAB_BUCKET_NAME/accidents"
export S3_ENDPOINT_URL=$(aws configure get endpoint_url --profile default || echo "https://$AWS_S3_ENDPOINT")
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LOGS="$ROOT/evidence/logs"
mkdir -p "$LOGS"
stamp() { echo "=== $(date '+%Y-%m-%d %H:%M:%S %Z') | namespace=$KUBERNETES_NAMESPACE | $*"; }

ingest() {
  stamp "1/3 ingestion: Kubernetes Job ingest-bronze"
  # Configuration and credentials, (re)created at each run: the Onyxia tokens are temporary
  kubectl create configmap ingest-script --from-file="$ROOT/src/ingest/download_baac.py" \
    --dry-run=client -o yaml | kubectl apply -f -
  kubectl create configmap s3-config \
    --from-literal=AWS_ENDPOINT_URL="$S3_ENDPOINT_URL" \
    --from-literal=AWS_DEFAULT_REGION="$(aws configure get region --profile default || echo us-east-1)" \
    --from-literal=LAB_BUCKET_NAME="$LAB_BUCKET_NAME" \
    --dry-run=client -o yaml | kubectl apply -f -
  aws configure export-credentials --profile default --format env-no-export \
    | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > /tmp/s3.env
  kubectl create secret generic s3-credentials --from-env-file=/tmp/s3.env \
    --dry-run=client -o yaml | kubectl apply -f -
  rm -f /tmp/s3.env

  kubectl delete job ingest-bronze --ignore-not-found
  kubectl apply -f "$ROOT/k8s/job-ingest-bronze.yaml"
  kubectl wait --for=condition=complete job/ingest-bronze --timeout=600s
  { stamp "kubectl get job,pods"; kubectl get job ingest-bronze -o wide; kubectl get pods -l job-name=ingest-bronze;
    stamp "logs download (init container)"; kubectl logs job/ingest-bronze -c download;
    stamp "logs upload"; kubectl logs job/ingest-bronze -c upload; } | tee "$LOGS/01_ingest.log"
}

transform() {
  stamp "2/3 transformation: dbt build (silver + gold on S3)"
  cd "$ROOT/src/dbt_accidents"
  uv run dbt deps --quiet 2>/dev/null || true
  uv run dbt build 2>&1 | tee "$LOGS/02_dbt_build.log"
  uv run dbt docs generate --static > /dev/null
  { stamp "gold_victimes_par_mode";
    uv run duckdb -c "SELECT * FROM read_parquet('$LAKE_ROOT/gold/victimes_par_mode.parquet')" 2>/dev/null \
    || uv run python -c "import duckdb; print(duckdb.sql(\"select * from '$LAKE_ROOT/gold/victimes_par_mode.parquet'\"))"; } \
    | tee "$LOGS/02_gold_victimes_par_mode.txt"
  cd "$ROOT"
}

verify() {
  stamp "3/3 independent verification"
  rm -rf "$ROOT/bronze_local" && mkdir -p "$ROOT/bronze_local"
  aws s3 cp "$LAKE_ROOT/bronze/" "$ROOT/bronze_local/" --recursive --profile default --exclude "*" --include "*.csv"
  { stamp "verify_results.py"; uv run python "$ROOT/src/verify/verify_results.py" \
      --bronze "$ROOT/bronze_local" --gold "$LAKE_ROOT/gold"; } | tee "$LOGS/03_verify.log"
  { stamp "S3 content"; aws s3 ls "s3://$LAB_BUCKET_NAME/accidents/" --recursive --human-readable --summarize --profile default; } \
    | tee "$LOGS/04_s3_content.log"
}

case "$STEP" in
  ingest) ingest ;;
  transform) transform ;;
  verify) verify ;;
  all) ingest; transform; verify ;;
  *) echo "unknown step: $STEP"; exit 1 ;;
esac
stamp "done ($STEP)"
