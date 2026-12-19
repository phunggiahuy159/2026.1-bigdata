#!/usr/bin/env bash
# Đưa một image hệ thống (kéo từ registry công khai) vào containerd của k3s trên một VM:
#   deploy/k3s/import-system-image.sh <ssh-target> <image>
# <image> có thể là repo:tag hoặc repo:tag@sha256:...; bỏ qua nếu VM đã có. Máy này kéo bằng
# `docker pull --platform linux/amd64`, rồi docker save | gzip | ssh | ctr import (VM khỏi kéo qua mạng chậm).
# Ref ghim digest: sau import chạy `ctr images tag` để CRI nhận ra tên repo@sha256:...
set -euo pipefail
[[ $# -eq 2 ]] || { sed -n '2,6p' "$0" | sed 's/^# \{0,1\}//'; exit 2; }
target="$1" ref="$2"
tagged="${ref%@*}" digest=""
[[ "$ref" == *@* ]] && digest="${ref#*@}"
repo="${tagged%:*}"

# tên containerd chuẩn hoá: docker.io/ và library/ nếu thiếu
norm() {
  local n="${1#docker.io/}"
  if [[ "$n" != */* ]]; then
    echo "docker.io/library/$n"
  else
    case "${n%%/*}" in *.* | *:* | localhost) echo "$n" ;; *) echo "docker.io/$n" ;; esac
  fi
}
final="$(norm "$tagged")"
[[ -n "$digest" ]] && final="$(norm "$repo")@$digest"
if ssh "$target" "sudo k3s ctr -n k8s.io images ls -q" 2> /dev/null | grep -Fxq "$final"; then
  echo "bỏ qua: $target đã có $final"
  exit 0
fi
docker pull --platform linux/amd64 "$ref" > /dev/null
# docker save theo tên có tag (không --platform, giữ nội dung và digest)
docker tag "$ref" "$tagged" 2> /dev/null || true
echo "đẩy $tagged tới $target"
docker save "$tagged" | gzip -1 | ssh "$target" "gunzip | sudo k3s ctr -n k8s.io images import -"
if [[ -n "$digest" ]]; then
  ssh "$target" "sudo k3s ctr -n k8s.io images tag '$(norm "$tagged")' '$final'" \
    || echo "cảnh báo: không gắn được tên digest $final trên $target" >&2
fi
