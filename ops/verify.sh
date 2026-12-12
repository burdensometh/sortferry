#!/bin/sh
set -eu

compose() {
  docker compose -f compose.yaml "$@"
}

finish() {
  rc=$?
  trap - EXIT
  if [ "$rc" -ne 0 ]; then compose logs --no-color || true; fi
  compose down --volumes --remove-orphans >/dev/null 2>&1 || true
  exit "$rc"
}
trap finish EXIT

docker image inspect --format '{{.Id}}' forgecache-go:1.24.2-aliyun-20261125
docker image inspect --format '{{.Id}}' docker.1ms.run/library/postgres:16-alpine
docker image inspect --format '{{.Id}}' ghcr.io/astral-sh/uv:python3.12-alpine
compose --profile verify build objects control client check
compose run --rm --no-deps prepare-blobs
compose up -d postgres objects control
compose run --rm --no-deps client /opt/sortferry/scenario.py
compose restart objects control
compose run --rm --no-deps client /opt/sortferry/scenario.py --resume
compose exec -T postgres createdb -U sortferry sortferry_model
compose run --rm --no-deps -T -e 'SORTFERRY_DSN=postgres://sortferry:sortferry_fixture@postgres:5432/sortferry_model?sslmode=disable' client /opt/sortferry/model_smoke.py --binary /usr/local/bin/sortferry
compose exec -T postgres createdb -U sortferry sortferry_follow
compose run --rm --no-deps -T -e 'SORTFERRY_DSN=postgres://sortferry:sortferry_fixture@postgres:5432/sortferry_follow?sslmode=disable' client /opt/sortferry/follow_smoke.py --binary /usr/local/bin/sortferry
if [ "$#" -gt 0 ]; then
  compose run --rm --no-deps -T -v "$PWD/.author-probes:/author:ro" client /author/"$1"
fi
