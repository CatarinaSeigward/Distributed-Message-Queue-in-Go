#!/bin/bash
# Helper script to spin up a local 3-node GoMQ cluster for development/testing.
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

echo "Building gomqd..."
cd "$PROJECT_DIR"
go build -o bin/gomqd ./cmd/gomqd

DATA_DIR="/tmp/gomq-cluster"
mkdir -p "$DATA_DIR/node1" "$DATA_DIR/node2" "$DATA_DIR/node3"

echo "Starting 3-node cluster..."

bin/gomqd \
  --node-id 1 \
  --tcp-addr 127.0.0.1:4150 \
  --cluster \
  --cluster-addr 127.0.0.1:4160 \
  --cluster-peers "2:127.0.0.1:4161,3:127.0.0.1:4162" \
  --data-dir "$DATA_DIR/node1" \
  --metrics-addr 127.0.0.1:9100 &
PID1=$!

bin/gomqd \
  --node-id 2 \
  --tcp-addr 127.0.0.1:4250 \
  --cluster \
  --cluster-addr 127.0.0.1:4161 \
  --cluster-peers "1:127.0.0.1:4160,3:127.0.0.1:4162" \
  --data-dir "$DATA_DIR/node2" \
  --metrics-addr 127.0.0.1:9200 &
PID2=$!

bin/gomqd \
  --node-id 3 \
  --tcp-addr 127.0.0.1:4350 \
  --cluster \
  --cluster-addr 127.0.0.1:4162 \
  --cluster-peers "1:127.0.0.1:4160,2:127.0.0.1:4161" \
  --data-dir "$DATA_DIR/node3" \
  --metrics-addr 127.0.0.1:9300 &
PID3=$!

echo "Cluster started:"
echo "  Node 1: tcp=127.0.0.1:4150 cluster=127.0.0.1:4160 metrics=127.0.0.1:9100 (PID=$PID1)"
echo "  Node 2: tcp=127.0.0.1:4250 cluster=127.0.0.1:4161 metrics=127.0.0.1:9200 (PID=$PID2)"
echo "  Node 3: tcp=127.0.0.1:4350 cluster=127.0.0.1:4162 metrics=127.0.0.1:9300 (PID=$PID3)"
echo ""
echo "Press Ctrl+C to stop all nodes."

trap "kill $PID1 $PID2 $PID3 2>/dev/null; exit 0" INT TERM
wait
