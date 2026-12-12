#!/usr/bin/env bash
# Tạo Secret `serving` (namespace serving) chứa MONGODB_URI cho ứng dụng Streamlit.
# Giá trị lấy từ Secret mongodb-app ở namespace data (ứng dụng ở namespace khác không mount được).
# Không in giá trị ra màn hình, không để mật khẩu trong argv (qua file tạm 0600), không ghi đè Secret đã có.
set -euo pipefail
KUBECTL="${KUBECTL:-kubectl}"

"$KUBECTL" get namespace serving >/dev/null 2>&1 || "$KUBECTL" create namespace serving
if [[ -n "$("$KUBECTL" get secret serving -n serving -o name --ignore-not-found)" ]]; then
  echo "bỏ qua: secret serving/serving đã tồn tại (xoá bằng tay nếu muốn đổi)"
  exit 0
fi
get() { "$KUBECTL" get secret mongodb-app -n data -o "jsonpath={.data.$1}" | base64 -d; }
user="$(get USERDB_USER)"
pass="$(get USERDB_PASSWORD)"
[[ -n "$user" && -n "$pass" ]] || { echo "lỗi: thiếu user/mật khẩu trong Secret data/mongodb-app" >&2; exit 1; }

tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT
chmod 600 "$tmp"
printf 'MONGODB_URI=mongodb://%s:%s@mongodb.data.svc:27017/scamradar?authSource=scamradar\n' \
  "$user" "$pass" > "$tmp"
"$KUBECTL" create secret generic serving -n serving --from-env-file="$tmp"
