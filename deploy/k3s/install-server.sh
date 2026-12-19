#!/usr/bin/env bash
# Cài k3s server trên VM1 (Ubuntu 24.04), chạy bằng user có sudo:
#   deploy/k3s/install-server.sh --node-ip <ip-tailscale-vm1> --version <vX.Y.Z+k3sN> [--iface tailscale0] [--tls-san <ip hoặc tên>]...
# Dùng IP Tailscale cho node, API server và flannel; tắt traefik và servicelb cho đỡ RAM (không dùng Ingress
# hay LoadBalancer; Streamlit đi qua port-forward). Giữ local-storage (StorageClass local-path) cho STORAGE=local-path.
# --dry-run chỉ in lệnh sẽ chạy. Không ghi IP hay token vào repo.
set -euo pipefail

node_ip="" iface="tailscale0" version="${K3S_VERSION:-}" dry_run=0
tls_san=()
usage() { sed -n '2,8p' "$0" | sed 's/^# \{0,1\}//'; exit "${1:-2}"; }
while [[ $# -gt 0 ]]; do
  case "$1" in
    --node-ip) node_ip="${2:?thiếu giá trị cho --node-ip}"; shift 2 ;;
    --iface) iface="${2:?thiếu giá trị cho --iface}"; shift 2 ;;
    --version) version="${2:?thiếu giá trị cho --version}"; shift 2 ;;
    --tls-san) tls_san+=("${2:?thiếu giá trị cho --tls-san}"); shift 2 ;;
    --dry-run) dry_run=1; shift ;;
    -h | --help) usage 0 ;;
    *) echo "tham số lạ: $1" >&2; usage ;;
  esac
done
[[ -n "$node_ip" ]] || { echo "thiếu --node-ip" >&2; usage; }
[[ -n "$version" ]] || { echo "thiếu --version (hoặc biến K3S_VERSION): ghim phiên bản k3s" >&2; usage; }

if [[ $dry_run -eq 0 ]]; then
  ip -o addr show dev "$iface" 2>/dev/null | grep -qw "$node_ip" \
    || { echo "lỗi: $node_ip không nằm trên $iface (Tailscale đã lên chưa?)" >&2; exit 1; }
fi

args=(server --node-ip "$node_ip" --advertise-address "$node_ip" --flannel-iface "$iface"
  --disable traefik --disable servicelb --write-kubeconfig-mode 600 --tls-san "$node_ip")
for san in "${tls_san[@]}"; do args+=(--tls-san "$san"); done

if [[ $dry_run -eq 1 ]]; then
  echo "INSTALL_K3S_VERSION=$version INSTALL_K3S_EXEC=\"${args[*]}\" sh -  (từ https://get.k3s.io)"
  exit 0
fi
curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION="$version" INSTALL_K3S_EXEC="${args[*]}" sh -
echo "xong. Token join: sudo cat /var/lib/rancher/k3s/server/node-token (không dán vào repo hay lệnh có lịch sử)"
