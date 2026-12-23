#!/usr/bin/env bash
set -u

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
action="${1:-}"
if [ -z "$action" ]; then
  echo "usage: $0 <vet|lint|test|build|security>" >&2
  exit 2
fi
shift || true

status=0
for module in . internal/sqltest; do
  dir="$root/$module"
  if [ ! -d "$dir" ]; then
    echo "==> skipping missing module directory ${module}" >&2
    status=1
    continue
  fi
  echo "==> ${module}: ${action}"
  case "$action" in
    vet)
      (cd "$dir" && go vet ./...)
      ;;
    lint)
      (cd "$dir" && test -z "$(gofmt -l .)" && golangci-lint run ./...)
      ;;
    test)
      (cd "$dir" && go test ./...)
      ;;
    build)
      (cd "$dir" && go build ./...)
      ;;
    security)
      (cd "$dir" && govulncheck ./... && gosec -severity high -confidence medium ./...)
      ;;
    *)
      echo "unknown action: ${action}" >&2
      exit 2
      ;;
  esac
  result=$?
  if [ "$result" -ne 0 ]; then
    echo "==> ${module}: ${action} failed (exit ${result})" >&2
    status=1
  fi
done

exit "$status"
