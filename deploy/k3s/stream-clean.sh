#!/usr/bin/env bash
# Xoá executor Spark mồ côi của stream-detect và stream-bronze (kubectl dùng KUBECONFIG của môi trường):
#   deploy/k3s/stream-clean.sh [--dry-run]
# Spark Operator chạy lại ứng dụng sau khi node chạy driver khởi động lại, nhưng executor của lần chạy cũ có
# ownerReference là SparkApplication (không phải pod driver cũ) nên không bị GC; nó giữ chỗ trên node stream-exec
# và executor mới Pending. Với mỗi ứng dụng đang có pod `<app>-driver`: lấy nhãn spark-app-selector của driver, xoá
# executor (spark-role=executor, cùng app) có spark-app-selector khác. Không có gì để xoá thì im lặng.
# --dry-run chỉ in "sẽ xoá". Không có pod driver (ứng dụng không chạy) thì bỏ qua, không đụng executor nào.
set -euo pipefail
dry=0
[[ "${1:-}" == "--dry-run" ]] && dry=1
ns="${SPARK_NAMESPACE:-spark}"
for app in stream-detect stream-bronze; do
  sel="$(kubectl get pod "${app}-driver" -n "$ns" -o 'jsonpath={.metadata.labels.spark-app-selector}' 2> /dev/null || true)"
  [[ -n "$sel" ]] || continue
  kubectl get pods -n "$ns" -l "spark-role=executor,sparkoperator.k8s.io/app-name=${app}" \
    -o 'jsonpath={range .items[*]}{.metadata.name}{" "}{.metadata.labels.spark-app-selector}{"\n"}{end}' 2> /dev/null \
    | while read -r name pod_sel; do
      [[ -n "$name" && "$pod_sel" != "$sel" ]] || continue
      if [[ $dry -eq 1 ]]; then
        echo "sẽ xoá executor cũ $name của $app (selector $pod_sel, driver hiện tại $sel)"
      else
        kubectl delete pod "$name" -n "$ns" --wait=false > /dev/null
        echo "đã xoá executor cũ $name của $app (selector $pod_sel, driver hiện tại $sel)"
      fi
    done
done
