#!/bin/bash
# Starts the mock LLM endpoint as a container on the PoC network.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
NETWORK=sof-poc
NAME=sof-mock-llm

docker network inspect "$NETWORK" >/dev/null 2>&1 || docker network create "$NETWORK" >/dev/null
docker rm -f "$NAME" >/dev/null 2>&1 || true
docker run -d --name "$NAME" --network "$NETWORK" -p 18000:8000 \
  -v "$HERE/server.py:/srv/server.py:ro" python:3.12-slim python3 /srv/server.py >/dev/null

for _ in $(seq 1 30); do
  if curl -fsS -m 2 http://localhost:18000/healthz >/dev/null 2>&1; then
    echo "mock LLM is up: http://sof-mock-llm:8000/v1 inside the '$NETWORK' network, http://localhost:18000/v1 from the host"
    exit 0
  fi
  sleep 1
done
echo "mock LLM did not become healthy; see: docker logs $NAME" >&2
exit 1
