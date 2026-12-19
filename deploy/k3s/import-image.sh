#!/usr/bin/env bash
# Đưa một image Docker của máy này vào containerd của k3s trên một VM, không cần registry:
#   deploy/k3s/import-image.sh <ssh-target> <image:tag> [--force]
# docker save, nén gzip, đẩy qua ssh vào `sudo k3s ctr -n k8s.io images import -`. Bỏ qua nếu VM đã có image
# (trừ --force). Image tên `bigd/x:tag` thành `docker.io/bigd/x:tag` trong containerd, khớp imagePullPolicy IfNotPresent.
set -euo pipefail
[[ $# -ge 2 ]] || { sed -n '2,5p' "$0" | sed 's/^# \{0,1\}//'; exit 2; }
target="$1" image="$2" force="${3:-}"
ref="docker.io/${image}"
if [[ "$force" != "--force" ]] \
  && ssh "$target" "sudo k3s ctr -n k8s.io images ls -q" 2>/dev/null | grep -qx "$ref"; then
  echo "bỏ qua: $target đã có $ref"
  exit 0
fi
docker image inspect "$image" > /dev/null 2>&1 || { echo "máy này chưa có image $image (build trước)" >&2; exit 1; }
echo "đẩy $image tới $target (nén gzip)"
docker save "$image" | gzip -1 | ssh "$target" "gunzip | sudo k3s ctr -n k8s.io images import -"
