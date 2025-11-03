#!/usr/bin/env bash
CONNECT_URL=${CONNECT_URL:-http://localhost:8083}
for f in connectors/*.json; do
  echo "Registering $f"
  curl -X POST -H "Content-Type: application/json" --data @$f $CONNECT_URL/connectors || true
done
