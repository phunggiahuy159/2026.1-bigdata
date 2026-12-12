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

tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT
chmod 600 "$tmp"
{
  printf 'MONGODB_URI=mongodb://%s:%s@mongodb.data.svc:27017/scamradar?authSource=scamradar\n' \
    "$mongo_user" "$mongo_pass"
  printf 'REDIS_URL=redis://:%s@redis.data.svc:6379/0\n' "$redis_pass"
} > "$tmp"
"$KUBECTL" create secret generic stream-detect -n spark --from-env-file="$tmp"
