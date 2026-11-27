#!/bin/sh
# Joins this container to the Ray cluster, then runs the node as a Ray actor.
# RAY_HEAD=1 makes this container the head; every other node joins it.
set -eu

HEAD_ADDRESS="${RAY_HEAD_ADDRESS:-node1:6379}"
# Ray 2.60 enables token authentication by default, and each container would
# generate its own token. The demo cluster lives on a private Docker network,
# so it is turned off unless the operator sets a mode explicitly.
export RAY_AUTH_MODE="${RAY_AUTH_MODE:-disabled}"
# Small on purpose: nodes pass blobs and records, not large datasets, and the
# demo runs several containers on one machine.
RAY_OPTS="--num-cpus=1 --object-store-memory=${RAY_OBJECT_STORE_BYTES:-100000000} --disable-usage-stats"

if [ "${RAY_HEAD:-0}" = "1" ]; then
  # The dashboard flag is accepted only on the head; workers refuse it.
  ray start --head --port=6379 --include-dashboard=false $RAY_OPTS
else
  until ray start --address="$HEAD_ADDRESS" $RAY_OPTS; do
    echo "waiting for the Ray head at $HEAD_ADDRESS"
    ray stop --force >/dev/null 2>&1 || true
    sleep 2
  done
fi

exec python -m almacen.ray_launcher
