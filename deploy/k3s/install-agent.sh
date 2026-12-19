#!/usr/bin/env bash
# Cài k3s agent trên VM2 hoặc VM3 (Ubuntu 24.04), chạy bằng user có sudo:
#   K3S_TOKEN_FILE=<file chứa token> deploy/k3s/install-agent.sh --url https://<ip-tailscale-vm1>:6443 \
#       --node-ip <ip-tailscale-vm> --version <vX.Y.Z+k3sN> [--iface tailscale0] [--token-file <file>]
# Token đọc từ file (--token-file hoặc biến K3S_TOKEN_FILE) hoặc biến K3S_TOKEN; không nhận qua tham số dòng lệnh
# để khỏi lộ trong danh sách tiến trình. Cùng phiên bản k3s với server. --dry-run chỉ in lệnh (che token).
set -euo pipefail

url="" node_ip="" iface="tailscale0" version="${K3S_VERSION:-}" token_file="${K3S_TOKEN_FILE:-}" dry_run=0
usage() { sed -n '2,7p' "$0" | sed 's/^# \{0,1\}//'; exit "${1:-2}"; }
while [[ $# -gt 0 ]]; do
  case "$1" in
    --url) url="${2:?thiếu giá trị cho --url}"; shift 2 ;;
    --node-ip) node_ip="${2:?thiếu giá trị cho --node-ip}"; shift 2 ;;
    --iface) iface="${2:?thiếu giá trị cho --iface}"; shift 2 ;;
    --version) version="${2:?thiếu giá trị cho --version}"; shift 2 ;;
    --token-file) token_file="${2:?thiếu giá trị cho --token-file}"; shift 2 ;;
    --dry-run) dry_run=1; shift ;;
    -h | --help) usage 0 ;;
    *) echo "tham số lạ: $1" >&2; usage ;;
  esac
done
[[ -n "$url" ]] || { echo "thiếu --url" >&2; usage; }
[[ -n "$node_ip" ]] || { echo "thiếu --node-ip" >&2; usage; }
[[ -n "$version" ]] || { echo "thiếu --version (hoặc biến K3S_VERSION)" >&2; usage; }
if [[ -n "$token_file" ]]; then
  [[ -r "$token_file" ]] || { echo "không đọc được $token_file" >&2; exit 1; }
  K3S_TOKEN="$(cat "$token_file")"
fi
[[ -n "${K3S_TOKEN:-}" ]] || { echo "thiếu token: --token-file, K3S_TOKEN_FILE hoặc K3S_TOKEN" >&2; usage; }

if [[ $dry_run -eq 0 ]]; then
  ip -o addr show dev "$iface" 2>/dev/null | grep -qw "$node_ip" \
    || { echo "lỗi: $node_ip không nằm trên $iface (Tailscale đã lên chưa?)" >&2; exit 1; }
fi
exec_args="agent --node-ip $node_ip --flannel-iface $iface"

if [[ $dry_run -eq 1 ]]; then
  echo "K3S_URL=$url K3S_TOKEN=*** INSTALL_K3S_VERSION=$version INSTALL_K3S_EXEC=\"$exec_args\" sh -  (từ https://get.k3s.io)"
  exit 0
fi
export K3S_URL="$url" K3S_TOKEN
curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION="$version" INSTALL_K3S_EXEC="$exec_args" sh -
