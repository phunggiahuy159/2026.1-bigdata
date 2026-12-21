#!/usr/bin/env bash
# ScamRadar VN: one-screen status of the three-VM cluster. Run on any VM (copied there as ~/scamradar/status.sh).
set -euo pipefail
export KUBECONFIG=${KUBECONFIG:-$HOME/.kube/config}
echo "== Nodes"; kubectl get nodes -o wide | awk '{print $1, $2, $6}' | column -t
echo; echo "== Where the main pods run"
kubectl get pods -A --no-headers -o custom-columns='NS:.metadata.namespace,POD:.metadata.name,PHASE:.status.phase,READY:.status.containerStatuses[0].ready,NODE:.spec.nodeName' \
  | grep -E 'kafka-broker|minio-|certstream|collector|stream-detect|mongodb|redis-|serving-|airflow-|grafana-|prometheus-' | column -t || true
echo; echo "== Certificates per second into Kafka (ct.raw, 10 s)"
off() { kubectl exec -n kafka bigd-kafka-broker-0 -c kafka -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic "$1" 2>/dev/null | awk -F: '{s+=$3} END{print s+0}' || echo 0; }
a=$(off ct.raw); sleep 10; b=$(off ct.raw); echo "ct.raw: $(( (b - a) / 10 )) records/s"
echo; echo "== Web UIs (any VM address works; this VM: $(hostname -I | awk '{print $1}'))"
for p in "Streamlit 30851" "MinIO-console 30901" "Airflow 30880" "Grafana 30300" "Prometheus 30990"; do
  set -- $p; printf '%-14s http://%s:%s\n' "$1" "$(hostname -I | awk '{print $1}')" "$2"
done
