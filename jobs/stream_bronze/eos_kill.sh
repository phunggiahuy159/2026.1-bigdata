#!/usr/bin/env bash
# Dùng: eos_kill.sh <thư_mục_log> 2 3 1 2. Giết driver bronze-eos-test ngay sau lần commit Iceberg thứ N của mỗi lượt chạy (cửa sổ commit Iceberg -> commit offset).
S=$1; shift; i=0; prev=""
for n in "$@"; do
  i=$((i+1))
  until uid=$(kubectl get pod bronze-eos-test-driver -n spark -o jsonpath='{.metadata.uid}{" "}{.status.phase}' 2>/dev/null) && [ "${uid%% *}" != "$prev" ] && [ "${uid##* }" = "Running" ]; do sleep 2; done
  prev=${uid%% *}; sleep 3
  kubectl logs -f -n spark bronze-eos-test-driver 2>&1 | tee $S/eos_attempt_$i.log | grep -m "$n" --line-buffered "SparkWrite: Committed in" >/dev/null
  kubectl delete pod bronze-eos-test-driver -n spark --grace-period=0 --force >/dev/null 2>&1
  echo "$(date -u +%T) kill#$i sau commit thứ $n; batch cuối in ra: $(grep -o 'batch=[0-9]*' $S/eos_attempt_$i.log | tail -1); commit đếm: $(grep -c 'SparkWrite: Committed in' $S/eos_attempt_$i.log)" >> $S/kills.log
done
echo "$(date -u +%T) xong $i lần kill" >> $S/kills.log
