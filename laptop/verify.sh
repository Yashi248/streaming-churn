#!/usr/bin/env bash
# verify.sh: prove the real streaming-churn stack works end to end.
#
#   bash laptop/verify.sh              # docker-compose path (default)
#   MODE=kind bash laptop/verify.sh    # kind path
#
# What it checks, in order:
#   1. the stack's containers/pods are running
#   2. Kafka is up and the `events` + `churn-scores` topics exist
#   3. (compose only) the Spark master UI answers and the Spark job
#      container is alive with no ERROR in its recent logs
#   4. five test events for a known customer are produced to `events`
#   5. a churn score for that customer appears in the FastAPI service
#      (this proves producer -> Kafka -> streaming job -> scores topic
#      -> API, the whole path, with real Kafka, not the stand-in)
#   6. the API's /health, /ready and /scores endpoints answer
#   7. (compose only) Prometheus is healthy
#
# Every check prints PASS or FAIL with the exact command that was run.
# The script exits 0 only if every check passed, non-zero otherwise.
# It never claims success it did not observe.
#
# Git Bash on Windows converts absolute Unix paths (like
# /opt/kafka/bin/...) to Windows paths (C:/Program Files/Git/...) when
# calling Windows binaries such as docker.exe and kubectl.exe, which
# breaks docker compose exec / kubectl exec calls that target paths
# inside containers. This switch turns that conversion off for every
# command this script spawns. Relative paths and URLs are unaffected.
export MSYS_NO_PATHCONV=1

# Run from anywhere; the script cds to the project root first.
set -u

cd "$(dirname "$0")/.."

MODE="${MODE:-compose}"
COMPOSE_FILE="${COMPOSE_FILE:-laptop/docker-compose.full.yml}"
if [ "$MODE" = "kind" ]; then
  API_URL="${API_URL:-http://localhost:30080}"
else
  API_URL="${API_URL:-http://localhost:8000}"
fi

FAILURES=0
PF_PID=""

note() { echo "--- $*"; }
pass() { echo "PASS: $*"; }
fail() {
  echo "FAIL: $*"
  FAILURES=$((FAILURES + 1))
}

cleanup() {
  if [ -n "$PF_PID" ]; then kill "$PF_PID" 2>/dev/null || true; fi
}
trap cleanup EXIT

# ---------- 0. tools ----------
note "0. tools (MODE=$MODE)"
if [ "$MODE" = "kind" ]; then
  command -v kubectl >/dev/null 2>&1 && command -v curl >/dev/null 2>&1 \
    && pass "kubectl + curl present" \
    || fail "kubectl and curl are required (command -v kubectl curl)"
else
  docker info >/dev/null 2>&1 && docker compose version >/dev/null 2>&1 \
    && pass "docker running + docker compose present" \
    || fail "docker is not running or docker compose is missing (docker info)"
fi

# ---------- 1. stack running ----------
note "1. stack running"
if [ "$MODE" = "kind" ]; then
  if kubectl wait --for=condition=ready pod --selector=app=streaming-churn --timeout=120s >/tmp/verify-pods.log 2>&1; then
    pass "all streaming-churn pods ready (kubectl wait --for=condition=ready pod --selector=app=streaming-churn)"
  else
    fail "not all pods became ready (kubectl wait --for=condition=ready pod --selector=app=streaming-churn --timeout=120s); see kubectl get pods -l app=streaming-churn"
    kubectl get pods -l app=streaming-churn || true
  fi
else
  # ps --services lists one service per line; fold newlines to spaces
  # first, or the " $svc " match below never matches anything.
  RUNNING="$(docker compose -f "$COMPOSE_FILE" ps --status running --services 2>/dev/null | tr '\n' ' ' || true)"
  MISSING=""
  for svc in kafka spark-master spark-worker spark-job api producer; do
    case " $RUNNING " in *" $svc "*) ;; *) MISSING="$MISSING $svc";; esac
  done
  if [ -z "$MISSING" ]; then
    pass "compose services running: kafka spark-master spark-worker spark-job api producer"
  else
    fail "compose services NOT running:$MISSING (docker compose -f $COMPOSE_FILE ps --status running --services)"
    docker compose -f "$COMPOSE_FILE" ps || true
  fi
fi

# ---------- 2. Kafka topics ----------
note "2. Kafka topics (events, churn-scores)"
if [ "$MODE" = "kind" ]; then
  TOPICS_CMD="kubectl exec churn-kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list"
  TOPICS="$($TOPICS_CMD 2>&1)" || true
else
  TOPICS_CMD="docker compose -f $COMPOSE_FILE exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list"
  TOPICS="$($TOPICS_CMD 2>&1)" || true
fi
if echo "$TOPICS" | grep -qx "events" && echo "$TOPICS" | grep -qx "churn-scores"; then
  pass "topics events + churn-scores exist"
else
  fail "topics missing. Command: $TOPICS_CMD ; output: $TOPICS"
fi

# ---------- 3. Spark (compose only) ----------
note "3. Spark master + Spark job (compose only)"
if [ "$MODE" = "kind" ]; then
  echo "SKIP: kind path runs the Python worker, not Spark (see RUNBOOK)."
else
  if curl -sf -m 5 "http://localhost:8080/" >/dev/null 2>&1; then
    pass "Spark master UI answers on http://localhost:8080/"
  else
    fail "Spark master UI did not answer (curl -sf http://localhost:8080/)"
  fi
  if docker compose -f "$COMPOSE_FILE" ps --status running --services 2>/dev/null | grep -qx "spark-job"; then
    pass "spark-job container is running"
  else
    fail "spark-job container is not running (docker compose -f $COMPOSE_FILE ps spark-job); check its logs: docker compose -f $COMPOSE_FILE logs --tail=100 spark-job"
  fi
  if docker compose -f "$COMPOSE_FILE" logs --tail=100 spark-job 2>&1 | grep -qi "error"; then
    fail "spark-job logs contain ERROR (docker compose -f $COMPOSE_FILE logs --tail=100 spark-job | grep -i error)"
  else
    pass "no ERROR in recent spark-job logs"
  fi
fi

# ---------- 4. produce test events ----------
note "4. produce 5 test events for customer verify-customer-001"
NOW="$(date +%s)"
read -r -d '' EVENTS <<EOF || true
{"event_id": "verify-1", "customer_id": "verify-customer-001", "event_type": "purchase", "amount": 49.99, "channel": "web", "ts": $NOW}
{"event_id": "verify-2", "customer_id": "verify-customer-001", "event_type": "view", "amount": 0.0, "channel": "web", "ts": $NOW}
{"event_id": "verify-3", "customer_id": "verify-customer-001", "event_type": "add_to_cart", "amount": 29.99, "channel": "app", "ts": $NOW}
{"event_id": "verify-4", "customer_id": "verify-customer-001", "event_type": "view", "amount": 0.0, "channel": "app", "ts": $NOW}
{"event_id": "verify-5", "customer_id": "verify-customer-001", "event_type": "support_contact", "amount": 0.0, "channel": "web", "ts": $NOW}
EOF
if [ "$MODE" = "kind" ]; then
  PRODUCE_CMD="kubectl exec -i churn-kafka-0 -- /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic events"
  if printf '%s\n' "$EVENTS" | $PRODUCE_CMD >/dev/null 2>&1; then
    pass "5 test events produced to topic events"
  else
    fail "could not produce test events. Command: $PRODUCE_CMD (stdin: 5 JSON lines for verify-customer-001)"
  fi
else
  PRODUCE_CMD="docker compose -f $COMPOSE_FILE exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic events"
  if printf '%s\n' "$EVENTS" | $PRODUCE_CMD >/dev/null 2>&1; then
    pass "5 test events produced to topic events"
  else
    fail "could not produce test events. Command: $PRODUCE_CMD (stdin: 5 JSON lines for verify-customer-001)"
  fi
fi

# ---------- 5. wait for the score (the whole path, end to end) ----------
note "5. score appears in the API for verify-customer-001 (poll up to 90s)"
if [ "$MODE" = "kind" ]; then
  # NodePort may not answer (kind port mapping); fall back to port-forward.
  if ! curl -sf -m 5 "$API_URL/health" >/dev/null 2>&1; then
    echo "NodePort $API_URL did not answer; starting kubectl port-forward svc/churn-api 8000:80"
    kubectl port-forward svc/churn-api 8000:80 >/tmp/verify-portforward.log 2>&1 &
    PF_PID="$!"
    API_URL="http://localhost:8000"
    sleep 3
  fi
fi
SCORE=""
for _ in $(seq 1 18); do
  SCORE="$(curl -sf -m 5 "$API_URL/scores/verify-customer-001" 2>/dev/null || true)"
  if [ -n "$SCORE" ]; then break; fi
  sleep 5
done
if [ -n "$SCORE" ] && echo "$SCORE" | grep -q "churn_probability"; then
  pass "score found: $SCORE"
else
  fail "no score for verify-customer-001 after 90s (curl -sf $API_URL/scores/verify-customer-001). The events may not have been consumed/scored, check the streaming job: compose: docker compose -f $COMPOSE_FILE logs --tail=100 spark-job ; kind: kubectl logs -l app=streaming-churn,component=worker --tail=100"
fi

# ---------- 6. API endpoints ----------
note "6. API endpoints ($API_URL)"
if curl -sf -m 5 "$API_URL/health" >/dev/null 2>&1; then
  pass "GET /health -> 200 (curl -sf $API_URL/health)"
else
  fail "GET /health failed (curl -sf $API_URL/health)"
fi
if curl -sf -m 5 "$API_URL/ready" >/dev/null 2>&1; then
  pass "GET /ready -> 200 (curl -sf $API_URL/ready)"
else
  fail "GET /ready failed: score consumer may not be running (curl -sf $API_URL/ready)"
fi
TOP="$(curl -sf -m 5 "$API_URL/scores?limit=5" 2>/dev/null || true)"
if [ -n "$TOP" ] && echo "$TOP" | grep -q "customers_tracked"; then
  pass "GET /scores?limit=5 answers: $TOP"
else
  fail "GET /scores?limit=5 failed or returned no customers (curl -sf $API_URL/scores?limit=5)"
fi

# ---------- 7. Prometheus (compose only) ----------
note "7. Prometheus (compose only)"
if [ "$MODE" = "kind" ]; then
  echo "SKIP: the Helm chart does not deploy Prometheus."
else
  if curl -sf -m 5 "http://localhost:9090/-/healthy" >/dev/null 2>&1; then
    pass "Prometheus healthy on http://localhost:9090/ (curl -sf http://localhost:9090/-/healthy)"
  else
    fail "Prometheus did not answer (curl -sf http://localhost:9090/-/healthy)"
  fi
fi

# ---------- summary ----------
echo
if [ "$FAILURES" -eq 0 ]; then
  echo "ALL CHECKS PASSED ($MODE mode). The real stack works end to end:"
  echo "  producer -> Kafka -> Spark streaming job -> churn-scores -> FastAPI"
  echo "  Top scores: curl $API_URL/scores?limit=5"
  exit 0
else
  echo "$FAILURES check(s) FAILED ($MODE mode). See the FAIL lines above and laptop/RUNBOOK.md."
  exit 1
fi
