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

# MONGO_MODE=replicaset: URI nhiều host, replicaSet, ghi majority; đọc ưu tiên primary nhưng vẫn đọc được từ
# secondary khi bầu primary mới (dashboard chỉ đọc). Mặc định giữ URI 1 node.
mongo_uri() {
  if [[ "${MONGO_MODE:-standalone}" == replicaset ]]; then
    local d="mongodb-internal.data.svc.cluster.local:27017"
    printf 'mongodb://%s:%s@mongodb-0.%s,mongodb-1.%s/scamradar?authSource=scamradar&replicaSet=%s&w=majority&wtimeoutMS=10000&readPreference=primaryPreferred' \
      "$1" "$2" "$d" "$d" "${MONGO_RS_NAME:-rs0}"
  else
    printf 'mongodb://%s:%s@mongodb.data.svc:27017/scamradar?authSource=scamradar' "$1" "$2"
  fi
}

tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT
chmod 600 "$tmp"
printf 'MONGODB_URI=%s\n' "$(mongo_uri "$user" "$pass")" > "$tmp"
"$KUBECTL" create secret generic serving -n serving --from-env-file="$tmp"
