#!/usr/bin/env bash
# Install pgTAP into the local docker-compose Postgres used by PgFlow tests.
# Required for upstream harness --suite pgtap (first-class profile; fails if missing).
# Safe to re-run; no-op when the package is already present.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
COMPOSE_FILE="$ROOT/test/support/db/compose.yaml"

CONTAINER_ID="$(docker compose -f "$COMPOSE_FILE" ps -q db)"
if [ -z "$CONTAINER_ID" ]; then
  echo "db service is not running; start it with: docker compose -f $COMPOSE_FILE up -d" >&2
  exit 1
fi

if ! docker exec "$CONTAINER_ID" bash -c 'command -v apt-get >/dev/null'; then
  echo "apt-get is unavailable in $CONTAINER_ID; install postgresql-*-pgtap on the host image manually" >&2
  exit 1
fi

# Install only the pgTAP package. Its current builds depend on a newer Postgres, and
# letting apt upgrade the running server breaks every library it loads afterwards.
docker exec "$CONTAINER_ID" bash -ex -c '
  if dpkg -s postgresql-17-pgtap >/dev/null 2>&1; then exit 0; fi
  apt-get update -qq
  cd "$(mktemp -d)"
  apt-get download -qq postgresql-17-pgtap
  dpkg --force-depends -i postgresql-17-pgtap_*.deb
'

echo "pgTAP package installed. Harness creates CREATE EXTENSION pgtap on fixture databases."
