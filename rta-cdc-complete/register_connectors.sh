#!/usr/bin/env bash
set -e
CONNECT=${CONNECT_URL:-http://localhost:8083}
for f in connectors/*.json; do
  echo Registering $f
  curl -s -X DELETE $CONNECT/connectors/$(jq -r .name $f) || true
  sleep 1
  curl -s -X POST -H "Content-Type: application/json" --data @$f $CONNECT/connectors | jq
done
