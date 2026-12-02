#!/bin/bash
mkdir -p /logs/verifier
if [ "$(python3 /app/sum.py 2 3 2>/dev/null)" = "5" ] && [ "$(python3 /app/sum.py 10 -4 2>/dev/null)" = "6" ]; then
  echo 1 > /logs/verifier/reward.txt
else
  echo 0 > /logs/verifier/reward.txt
fi
