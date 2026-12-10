#!/usr/bin/env bash
# deploy-kind.sh — bring the streaming-churn Helm chart up on a local
# kind cluster. Run from the project root (or anywhere; the script finds
# the project root from its own location):
#
#   bash laptop/deploy-kind.sh
#
# Then verify with:  bash laptop/verify.sh   (MODE=kind)
#
# Idempotent: if the kind cluster already exists it is reused, the
# image is rebuilt/reloaded, and the Helm release is upgraded in place.
# NOT executed in the build environment (no Docker/K8s there); first
# execution is on the user's laptop tonight. See laptop/RUNBOOK.md.
set -euo pipefail

cd "$(dirname "$0")/.."
PROJECT_ROOT="$(pwd)"
CLUSTER="streaming-churn"
IMAGE="streaming-churn:0.1.0"

fail() { echo "ERROR: $*" >&2; exit 1; }

for tool in docker kind kubectl helm; do
  command -v "$tool" >/dev/null 2>&1 || fail "$tool is not installed. See laptop/RUNBOOK.md prerequisites."
done
docker info >/dev/null 2>&1 || fail "Docker is not running. Start Docker Desktop and wait until it is green."

echo "== 1. kind cluster ($CLUSTER) =="
if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  echo "Cluster '$CLUSTER' already exists, reusing it."
else
  kind create cluster --config laptop/kind-config.yaml
fi

echo "== 2. build + load the app image =="
docker build -t "$IMAGE" .
kind load docker-image "$IMAGE" --name "$CLUSTER"

echo "== 3. install/upgrade the Helm chart =="
helm upgrade --install streaming-churn ./helm/streaming-churn \
  --set image.repository=streaming-churn \
  --set image.tag=0.1.0

echo "== 4. wait for pods to be ready (up to 5 min; Kafka takes ~1 min) =="
kubectl wait --for=condition=ready pod --selector=app=streaming-churn \
  --timeout=300s

echo "== 5. expose NodePort services =="
kubectl apply -f laptop/kind-nodeports.yaml

echo
echo "== done =="
kubectl get pods -l app=streaming-churn
echo
echo "API URL (NodePort):  http://localhost:30080"
echo "  health:  curl http://localhost:30080/health"
echo "  scores:  curl http://localhost:30080/scores?limit=5"
echo "If localhost:30080 does not answer, use port-forward instead:"
echo "  kubectl port-forward svc/churn-api 8000:80"
echo "  curl http://localhost:8000/health"
echo "Kafka (inside the cluster): churn-kafka:9092"
echo "Verify everything:  bash laptop/verify.sh   (MODE=kind)"
