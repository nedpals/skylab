#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
compose=(docker compose --project-name skylab-qa --env-file /dev/null -f qa/compose.yaml)
kube=(kubectl --context "${SKYLAB_QA_KUBE_CONTEXT:-orbstack}")
namespace=skylab-qa
kubens=("${kube[@]}" -n "$namespace")
db="qa_k8s_${RANDOM}_$$"
port=18783
log=$(mktemp)
forward_pid=
namespace_created=
db_created=
cleanup() {
  if [[ -n "$forward_pid" ]]; then
    kill "$forward_pid" 2>/dev/null || true
    wait "$forward_pid" 2>/dev/null || true
  fi
  if [[ -n "$namespace_created" ]]; then
    "${kube[@]}" delete namespace "$namespace" --timeout=45s
  fi
  if [[ -n "$db_created" ]]; then
    "${compose[@]}" exec -T postgres dropdb --force -U qa "$db"
  fi
  unlink "$log"
}
trap cleanup EXIT

"${kube[@]}" create namespace "$namespace"
namespace_created=1
"${compose[@]}" exec -T postgres createdb -U qa "$db"
db_created=1
for migration in migrations/*.sql; do
  awk '/^-- \+goose Down/ {exit} {print}' "$migration" |
    "${compose[@]}" exec -T postgres psql -v ON_ERROR_STOP=1 -U qa -d "$db"
done
"${compose[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
  --create --if-not-exists --topic ride.requested --partitions 1 --replication-factor 1

"${kubens[@]}" apply -f k8s/configmap.yaml -f k8s/api-service.yaml
"${kubens[@]}" patch configmap skylab-config --type merge \
  -p '{"data":{"KAFKA_HOST":"kafka.skylab-qa.orb.local:39092"}}'
"${kubens[@]}" create secret generic skylab-secret \
  --from-literal="DATABASE_URL=postgres://qa:qa@postgres.skylab-qa.orb.local:5432/$db?sslmode=disable" \
  --from-literal="REDIS_URL=redis://redis.skylab-qa.orb.local:6379/0"

# Apply repository deployments with the fresh QA images built from its Dockerfile.
sed 's/skylab-api:dev/skylab-api:qa/' k8s/api-deployment.yaml | "${kubens[@]}" apply -f -
sed 's/skylab-worker:dev/skylab-worker:qa/' k8s/worker-deployment.yaml | "${kubens[@]}" apply -f -
sed 's/skylab-relay:dev/skylab-relay:qa/' k8s/relay-deployment.yaml | "${kubens[@]}" apply -f -
"${kubens[@]}" rollout status deployment/skylab-api --timeout=35s
"${kubens[@]}" rollout status deployment/skylab-worker --timeout=35s
"${kubens[@]}" rollout status deployment/skylab-relay --timeout=35s
"${kubens[@]}" get pods -o wide

"${kubens[@]}" port-forward --address 127.0.0.1 service/skylab-api "$port:80" >"$log" 2>&1 &
forward_pid=$!
for ((attempt=0; attempt<50; attempt++)); do
  if grep -q "Forwarding from 127.0.0.1:$port" "$log"; then
    break
  fi
  if ! kill -0 "$forward_pid" 2>/dev/null; then
    cat "$log"
    exit 1
  fi
  sleep 0.1
done
if ! grep -q "Forwarding from 127.0.0.1:$port" "$log"; then
  cat "$log"
  exit 1
fi

smoke() {
  local attempt unpublished
  SKYLAB_QA_K8S_URL="http://127.0.0.1:$port" SKYLAB_QA_K8S_REDIS_FIXTURE=1 \
    go test -v -count=1 -timeout=30s ./qa -run '^TestKubernetesHTTPAllocationSmoke$'

  # Kafka can reach the worker before the relay records the acknowledgement.
  for ((attempt=0; attempt<30; attempt++)); do
    unpublished=$("${compose[@]}" exec -T postgres psql -X -v ON_ERROR_STOP=1 -U qa -d "$db" -Atq <<'SQL'
SELECT count(*) FROM rides WHERE NOT EXISTS (
  SELECT 1 FROM outbox_events
  WHERE aggregate_id = rides.id::text AND event_type = 'ride.requested' AND published_at IS NOT NULL
);
SQL
)
    if [[ "$unpublished" == 0 ]]; then
      echo "All QA rides have a published ride.requested outbox event"
      return
    fi
    sleep 0.2
  done
  echo "$unpublished ride(s) lack a published ride.requested outbox event" >&2
  "${kubens[@]}" logs deployment/skylab-relay --tail=20 >&2 || true
  return 1
}
smoke
"${kubens[@]}" scale deployment/skylab-worker --replicas=3
"${kubens[@]}" rollout status deployment/skylab-worker --timeout=35s
worker=$("${kubens[@]}" get pods -l app=skylab-worker --sort-by=.metadata.creationTimestamp -o name | tail -n 1)
"${kubens[@]}" delete "$worker" --timeout=30s
"${kubens[@]}" rollout status deployment/skylab-worker --timeout=35s
"${kubens[@]}" get pods -l app=skylab-worker
"${kubens[@]}" rollout restart deployment/skylab-relay
"${kubens[@]}" rollout status deployment/skylab-relay --timeout=35s
smoke
