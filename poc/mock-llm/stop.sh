#!/bin/bash
# Stops the mock LLM endpoint and removes the PoC network.
docker rm -f sof-mock-llm >/dev/null 2>&1 || true
docker network rm sof-poc >/dev/null 2>&1 || true
echo "mock LLM stopped"
