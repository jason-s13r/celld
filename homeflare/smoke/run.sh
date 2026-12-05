#!/usr/bin/env bash
# Run each smoke Worker under `celld dev` and fail if its report isn't ok.
# A Worker's paths.txt adds requests: "PATH<TAB>TEXT" lines, each passing when
# GET PATH answers 200 with TEXT in its body.
#   homeflare/smoke/run.sh [path/to/celld]
# Defaults to target/debug/celld. Needs esbuild on PATH (celld bundles with it).
set -euo pipefail

SMOKE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SMOKE_DIR/../.." && pwd)"
CELLD="${1:-$REPO_DIR/target/debug/celld}"
CELLD="$(cd "$(dirname "$CELLD")" && pwd)/$(basename "$CELLD")"
PORT="${SMOKE_PORT:-9876}"

[ -x "$CELLD" ] || { echo "no celld at $CELLD" >&2; exit 1; }

status=0
for worker in "$SMOKE_DIR"/*/; do
  name="$(basename "$worker")"
  log="$(mktemp)"
  (cd "$worker" && NO_COLOR=1 exec "$CELLD" dev --clean --port "$PORT") >"$log" 2>&1 &
  pid=$!
  report=""
  for _ in $(seq 1 120); do
    report="$(curl -sS "http://127.0.0.1:$PORT/${SMOKE_QUERY:-}" 2>/dev/null || true)"
    [ -n "$report" ] && break
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.5
  done
  extra=""
  if [ -f "$worker/paths.txt" ]; then
    while IFS=$'\t' read -r path want; do
      [ -n "$path" ] || continue
      got="$(curl -sS -w '\n%{http_code}' "http://127.0.0.1:$PORT$path" 2>&1 || true)"
      code="${got##*$'\n'}"; body="${got%$'\n'*}"
      if [ "$code" != 200 ] || [[ "$body" != *"$want"* ]]; then
        extra+="GET $path: $code $body"$'\n'
      fi
    done < "$worker/paths.txt"
  fi
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  rm -rf "$worker/.celld"
  if printf '%s' "$report" | grep -q '"ok":true' && [ -z "$extra" ]; then
    echo "ok   $name"
  else
    echo "FAIL $name"
    if [ -n "$report" ]; then printf '%s\n' "$report"; else cat "$log"; fi
    printf '%s' "$extra"
    status=1
  fi
  rm -f "$log"
done
exit "$status"
