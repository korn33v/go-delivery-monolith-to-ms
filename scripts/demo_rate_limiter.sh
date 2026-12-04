#!/usr/bin/env bash
set -euo pipefail
api=${SAGA_API:-http://localhost:8080}
endpoint="$api/api/v1/migration"
tmp=$(mktemp -d)
reset() { curl -fsS -X POST "$api/__demo/rate/reset" >/dev/null; }
cleanup() { reset || true; rm -rf "$tmp"; }
trap cleanup EXIT
reset
echo "Одиночный запрос: $(curl -fsS -o /dev/null -w '%{http_code}' "$endpoint")"
reset
jobs=()
for i in {1..24}; do
    curl -sS --max-time 4 -D "$tmp/$i.headers" -o /dev/null -w '%{http_code}\n' "$endpoint" >"$tmp/$i.status" &
    jobs+=("$!")
done
for job in "${jobs[@]}"; do wait "$job"; done
echo "Ответы при всплеске:"
sort "$tmp"/*.status | uniq -c
rg_result=$(awk '/^200$/{ok++} /^429$/{limited++} END{if(ok>0 && limited>0 && ok+limited==NR) print "ok"}' "$tmp"/*.status)
test "$rg_result" = ok
retry_after=$(awk 'tolower($1)=="retry-after:" {gsub("\r","",$2); print $2; exit}' "$tmp"/*.headers)
test "$retry_after" -ge 1
echo "Retry-After: $retry_after"
sleep "$retry_after"
test "$(curl -fsS -o /dev/null -w '%{http_code}' "$endpoint")" = 200
echo "После пополнения: HTTP 200"
