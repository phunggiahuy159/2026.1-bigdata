#!/usr/bin/env bash
# Tạo Secret stream-detect (namespace spark) cho job stream_detect: MONGODB_URI và REDIS_URL.
# Giá trị lấy từ Secret mongodb-app và redis-auth ở namespace data (ứng dụng ở namespace khác không
# mount được Secret của data). Không in giá trị ra màn hình; không ghi đè Secret đã có.
set -euo pipefail
KUBECTL="${KUBECTL:-kubectl}"

if [[ -n "$("$KUBECTL" get secret stream-detect -n spark -o name --ignore-not-found)" ]]; then
  echo "bỏ qua: secret spark/stream-detect đã tồn tại (xoá bằng tay nếu muốn đổi)"
  exit 0
fi
get() { "$KUBECTL" get secret "$1" -n data -o "jsonpath={.data.$2}" | base64 -d; }
mongo_user="$(get mongodb-app USERDB_USER)"
mongo_pass="$(get mongodb-app USERDB_PASSWORD)"
redis_pass="$(get redis-auth 'auth\.conf')"
redis_pass="${redis_pass#requirepass }"
[[ -n "$mongo_pass" && -n "$redis_pass" ]] || { echo "lỗi: thiếu mật khẩu trong Secret ở namespace data" >&2; exit 1; }

# MONGO_MODE=replicaset: URI nhiều host (không có Service `mongodb`), replicaSet, ghi majority (PSA: primary và
# secondary đủ đa số). wtimeoutMS để ghi báo lỗi thay vì treo khi mất một node dữ liệu. Mặc định giữ URI 1 node.
mongo_uri() {
  if [[ "${MONGO_MODE:-standalone}" == replicaset ]]; then
    local d="mongodb-internal.data.svc.cluster.local:27017"
    printf 'mongodb://%s:%s@mongodb-0.%s,mongodb-1.%s/scamradar?authSource=scamradar&replicaSet=%s&w=majority&wtimeoutMS=10000' \
      "$1" "$2" "$d" "$d" "${MONGO_RS_NAME:-rs0}"
  else
    printf 'mongodb://%s:%s@mongodb.data.svc:27017/scamradar?authSource=scamradar' "$1" "$2"
  fi
}

tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT
chmod 600 "$tmp"
{
  printf 'MONGODB_URI=%s\n' "$(mongo_uri "$mongo_user" "$mongo_pass")"
  printf 'REDIS_URL=redis://:%s@redis.data.svc:6379/0\n' "$redis_pass"
} > "$tmp"
"$KUBECTL" create secret generic stream-detect -n spark --from-env-file="$tmp"
