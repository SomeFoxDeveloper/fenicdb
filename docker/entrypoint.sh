#!/bin/bash
# FenicDB Entrypoint Script

set -e

# Create data directory
mkdir -p /data

# Set defaults
export FENICDB_AOF_PATH=${FENICDB_AOF_PATH:-/data/appendonly.aof}

# Print configuration
echo "=== FenicDB Configuration ==="
echo "Threads: ${FENICDB_THREADS:-auto}"
echo "Cluster: ${FENICDB_CLUSTER:-false}"
echo "Node ID: ${FENICDB_NODE_ID:-auto}"
echo "Replica Of: ${FENICDB_REPLICAOF:-none}"
echo "AOF Path: ${FENICDB_AOF_PATH}"
echo "============================"

# Execute FenicDB
exec ./fenicdb "$@"
