#!/usr/bin/env bash
set -euo pipefail

# === 환경 설정 ===
OS_HOST="우리 opensearch 도메인"  # https 제외
INDEX="iot-*"                     # 여러 인덱스 대상
REGION=""
TS_FIELD="timestamp"
TTL_EXPR="now-60m"                # 1시간 (필요하면 now-95m 등으로)

# cron 환경에선 PATH가 짧음 → awscurl 경로 포함
export PATH="$HOME/.local/bin:/usr/local/bin:/usr/bin:/bin:$PATH"

# 요청 본문
BODY=$(cat <<'JSON'
{ "query": { "range": { "__TS_FIELD__": { "lt": "__TTL_EXPR__" } } } }
JSON
)
BODY=${BODY/__TS_FIELD__/$TS_FIELD}
BODY=${BODY/__TTL_EXPR__/$TTL_EXPR}

# 삭제 호출
awscurl --service es --region "$REGION" \
  -XPOST "https://${OS_HOST}/${INDEX}/_delete_by_query?conflicts=proceed&slices=auto&refresh=true&allow_no_indices=true&ignore_unavailable=true" \
  -H 'Content-Type: application/json' \
  --data "$BODY"
