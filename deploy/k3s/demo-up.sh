#!/usr/bin/env bash
# ScamRadar VN: make the cluster live after the three VMs start. Run on any VM (copied there as ~/scamradar/demo-up.sh).
# 1 wait for 3 Ready nodes, 2 wait for Kafka, 3 restart the CT feed at the current end of each log,
# 4 clear the speed-layer checkpoints and restart stream_detect from the newest offsets, 5 print status.
set -euo pipefail
export KUBECONFIG=${KUBECONFIG:-$HOME/.kube/config}
step() { printf '\n== %s\n' "$*"; }

step "1/5 Nodes"
until [ "$(kubectl get nodes --no-headers 2>/dev/null | awk '$2=="Ready"' | wc -l)" -ge 3 ]; do
  echo "waiting for 3 Ready nodes..."; sleep 10
done
kubectl get nodes -o wide

step "2/5 Kafka (at least 2 of 3 brokers ready; up to 10 minutes)"
for _ in $(seq 60); do
  ready=$(kubectl get pods -n kafka -l strimzi.io/broker-role=true --no-headers 2>/dev/null | awk '$2=="1/1"' | wc -l || true)
  [ "$ready" -ge 2 ] && break
  sleep 10
done
kubectl get pods -n kafka -l strimzi.io/broker-role=true -o wide

step "3/5 CT feed: start at the current end of each CT log (no replay of the hours the VMs were off)"
kubectl rollout restart deploy/certstream-server -n ingestion
kubectl rollout status deploy/certstream-server -n ingestion --timeout=3m

step "4/5 Speed layer: clear checkpoints, restart stream_detect from the newest offsets"
kubectl exec -n minio deploy/minio -- sh -c 'export MC_CONFIG_DIR=/tmp/mc
  mc alias set -q local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
  mc rm -q --recursive --force local/checkpoints/stream_detect/ >/dev/null; echo "checkpoints cleared"'
# restartPolicy Always: the Spark Operator resubmits the application after the driver is gone
kubectl delete pod stream-detect-driver -n spark --ignore-not-found --wait=false
sleep 20
for _ in $(seq 36); do
  state=$(kubectl get sparkapplication stream-detect -n spark -o jsonpath='{.status.applicationState.state}' 2>/dev/null || true)
  driver=$(kubectl get pod stream-detect-driver -n spark -o jsonpath='{.status.phase}' 2>/dev/null || true)
  echo "stream-detect: ${state:-?}, driver ${driver:-none}"
  [ "$state" = RUNNING ] && [ "$driver" = Running ] && break
  sleep 10
done

step "5/5 Status"
"$(dirname "$0")/status.sh"
