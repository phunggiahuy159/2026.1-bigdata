#!/usr/bin/env bash
# Tải bảng iptoasn MỘT LẦN và ghim phiên bản: file đích mang ngày bản dữ liệu, sha256 phải khớp
# enrichment/asn-version.txt. File tải về KHÔNG commit (chỉ script và asn-version.txt).
# Dùng: enrichment/download_asn.sh [thư_mục_đích]   (mặc định ~/bigd/work/p2/cache/asn)
# iptoasn.com cập nhật liên tục và không giữ bản cũ nên sha256 chỉ khớp bản đã ghim: bản đó nằm trong
# cache của server; script chỉ tải lại khi chưa có, và từ chối file khác sha256 đã ghim.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
DEST="${1:-$HOME/bigd/work/p2/cache/asn}"
# shellcheck disable=SC1091
source "$HERE/asn-version.txt"
FILE="$DEST/ip2asn-combined-$ASN_VERSION.tsv.gz"

mkdir -p "$DEST"
if [ -f "$FILE" ] && echo "$ASN_SHA256  $FILE" | sha256sum -c - >/dev/null 2>&1; then
  echo "đã có $FILE (sha256 khớp)"
  exit 0
fi
curl --fail --silent --show-error --location --retry 3 --output "$FILE.tmp" "$ASN_URL"
GOT="$(sha256sum "$FILE.tmp" | cut -d' ' -f1)"
if [ "$GOT" != "$ASN_SHA256" ]; then
  echo "sha256 $GOT khác bản đã ghim $ASN_SHA256; bản mới của iptoasn. Giữ ở $FILE.tmp, cập nhật" \
       "asn-version.txt (ngày + sha256) nếu muốn đổi phiên bản." >&2
  exit 1
fi
mv "$FILE.tmp" "$FILE"
echo "tải $FILE"
