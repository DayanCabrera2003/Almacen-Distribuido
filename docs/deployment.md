# Deploying a cluster by hand

Every node in this system is the same kind of node: there is no coordinator,
no metadata server and no client process. That is why there is a single
`docker/Dockerfile`, and why deploying a cluster is the same `docker run`
repeated once per node with a different identity.

The cluster is deployed with plain `docker` commands rather than an
orchestration file, so that each decision — the network, the container names,
how nodes find each other, where data lives — is a command you type and can
see. This guide is the step-by-step for a five-node cluster.

## 1. Build the image

From the repository root:

    docker build -f docker/Dockerfile -t almacen:latest .

The build context is the repository root because the image needs
`pyproject.toml` and `almacen/`; the Dockerfile itself lives under `docker/`.

## 2. Create the network

    docker network create almacen-net

A user-defined bridge network, not the default `bridge`: only on a
user-defined network does Docker run an embedded DNS server that resolves a
container's name to its address. The nodes rely on that — `ALMACEN_PEERS`
names peers by hostname (`node2:50051`), and the hostname is the container
name given with `--name` below.

## 3. Create one volume per node

    for i in 1 2 3 4 5; do docker volume create almacen-node$i-data; done

Each node keeps its blobs and its SQLite metadata under `/data`. A named volume
per node makes that state survive a container being removed and recreated —
which is what lets you stop a node and bring it back with its data, as a real
crashed-and-restarted machine would.

## 4. Start the nodes

Every node gets the same peer list, which **includes itself**: a node finds its
own entry by `ALMACEN_NODE_ID`, and placement (rendezvous hashing) must rank
the same set of nodes everywhere or nodes would disagree on where a blob lives.

    PEERS="node1@node1:50051,node2@node2:50051,node3@node3:50051,node4@node4:50051,node5@node5:50051"

    for i in 1 2 3 4 5; do
      docker run -d \
        --name node$i \
        --hostname node$i \
        --network almacen-net \
        -p 800$i:8000 \
        -v almacen-node$i-data:/data \
        -e ALMACEN_NODE_ID=node$i \
        -e ALMACEN_PEERS="$PEERS" \
        -e ALMACEN_GRPC_PORT=50051 \
        -e ALMACEN_REPLICATION_FACTOR=3 \
        -e ALMACEN_WRITE_QUORUM=2 \
        -e ALMACEN_GOSSIP_INTERVAL_SECONDS=2 \
        -e ALMACEN_SUSPICION_TIMEOUT_SECONDS=6 \
        -e ALMACEN_GRACE_TTL_SECONDS=20 \
        almacen:latest
    done

What each flag decides:

| Flag | Why |
| --- | --- |
| `--name node$i` | The container's DNS name on `almacen-net`; must match the host part of its entry in `ALMACEN_PEERS` |
| `--network almacen-net` | Puts the node where its peers can resolve and reach it |
| `-p 800$i:8000` | Publishes the HTTP API on the host. The gRPC port (50051) is **not** published: only nodes talk gRPC, and they do it inside the network |
| `-v almacen-node$i-data:/data` | The node's durable state |
| `-e ALMACEN_NODE_ID` | Which entry of the peer list is "me" |
| `-e ALMACEN_GOSSIP_INTERVAL_SECONDS=2`, `..._SUSPICION_TIMEOUT_SECONDS=6` | Shortened from the production defaults (5s / 15s) so reconciliation and failure detection are observable within a demo session |
| `-e ALMACEN_GRACE_TTL_SECONDS=20` | **Demo value only.** Shortened from the 24h default so a tombstone purge and a blob collection happen within a demo session. See the warning in section 7 |

The full list of variables is in the README's Configuration section.

Nodes have no startup ordering, so a request in the first seconds may return
503 while peers are still binding their gRPC ports. Give the cluster a moment.

## 5. Use it

Nodes answer on ports 8001-8005. Any node accepts any request:

    curl -F "file=@README.md" -F "name=README.md" -F "tags=demo" http://127.0.0.1:8001/files
    curl "http://127.0.0.1:8005/files?tags=demo"

Or with the command-line client, installed on the host by `pip install -e .`.
`--node` takes a comma-separated list and moves to the next node when one cannot
be reached, which keeps the client working while a node is partitioned:

    almacen-cli --node http://127.0.0.1:8001,http://127.0.0.1:8002 upload README.md --tag demo
    almacen-cli --node http://127.0.0.1:8005 list --tag demo

Ask any node how it sees the cluster — every member's state (`alive`,
`suspect`, `dead`), the replication, gossip and GC settings, and its local
record, tombstone and blob counts:

    curl -s http://127.0.0.1:8001/cluster/status | python3 -m json.tool
    almacen-cli --node http://127.0.0.1:8001 status   # the same, as a table

Inspect a node's logs with `docker logs node3`. The image sets
`ALMACEN_LOG_FORMAT=json`, so each line is one JSON object carrying an `event`
name and the emitting `node_id`, which makes them easy to filter:

    docker logs -f node1 2>&1 | grep -E 'member_state_changed|gossip_round_failed'

Pass `-e ALMACEN_LOG_FORMAT=console` to `docker run` for human-readable lines
instead. The README's Observability section lists the events. Each node's API
docs are at http://127.0.0.1:8003/docs (and so on per port).

## 6. Inject a partition

Disconnecting a container from the network isolates it from every peer:

    docker network disconnect almacen-net node5
    # ... write to other nodes; node5 cannot see them ...
    docker network connect almacen-net node5

Disconnecting also takes away the node's published port: while node5 is cut
off, `http://127.0.0.1:8005` does not answer at all (curl reports `000`). To
write on the isolated side — the way to show both sides diverging and then
being reconciled — call its API from inside the container, where
`127.0.0.1:8000` still answers:

    docker exec node5 python -c "import httpx; print(httpx.get('http://127.0.0.1:8000/cluster/status').text)"

Until node5 has declared its peers dead it still tries them, so a write there
can take up to one RPC timeout (5 s). Detection on the isolated side takes
about 20 s with the settings above, because each gossip probe of an
unreachable peer itself waits out an RPC timeout; `/cluster/status` shows when
it is done. From then on node5's metadata writes return at once. The connected
side is unaffected: once it has declared node5 dead, its writes stop waiting on
node5.

**Do not delete during a partition with the 20 s grace TTL above.** Detection
alone takes about as long as the TTL, so any partition long enough to work in
outlasts it: the isolated side purges its tombstone before the partition heals,
the other side still holds the file live, and the delete is undone on healing —
the resurrection described under the README's Status warning, working as
designed. To show a delete made on one side surviving the heal, start the
cluster with a TTL longer than the partition, e.g.
`-e ALMACEN_GRACE_TTL_SECONDS=120`.

The README walks through the full partition-and-heal demo, including
concurrent writes on both sides.

## 7. Watch a delete being garbage-collected

A `DELETE` only tombstones the record; nothing leaves the disk yet. With the
20-second grace TTL above:

    FILE_ID=$(curl -s -F "file=@README.md" -F "name=doomed.md" \
      http://127.0.0.1:8001/files \
      | python3 -c "import sys,json; print(json.load(sys.stdin)['file_id'])")
    HASH=$(sha256sum README.md | cut -d' ' -f1)

    curl -s -o /dev/null -w "%{http_code}\n" -X DELETE http://127.0.0.1:8001/files/$FILE_ID
    curl -s -o /dev/null -w "%{http_code}\n" http://127.0.0.1:8002/files/$FILE_ID   # 404 once gossiped

    # Per node: is the record still stored (as a tombstone), is the blob on disk?
    state() { for i in 1 2 3 4 5; do printf "node$i rec=%s blob=%s\n" \
      "$(docker exec node$i python -c "import sqlite3; print(len(sqlite3.connect('/data/metadata.db').execute('select 1 from files where file_id=?', ('$FILE_ID',)).fetchall()))")" \
      "$(docker exec node$i ls /data/blobs | grep -c $HASH)"; done; }

    state             # rec=1 on every node, blob=1 on its 3 replicas
    sleep 25; state   # rec=0 everywhere; blobs still on disk, now GC candidates
    sleep 25; state   # blob=0 everywhere

After one TTL (plus a gossip tick) every node purges the tombstoned record, and
each replica's blob becomes a *candidate* — still on disk, listed in the node's
`/data/gc_state.db`. After a second TTL the blobs are deleted. Measured on this
setup: records gone about 22s after the delete, blobs about 42s after. A blob
therefore outlives its delete by roughly two TTLs, on purpose: the record's TTL
protects nodes that have not heard of the delete, and the blob's protects nodes
that may still need to read it.

A `PATCH` that replaces a file's content orphans the old blob the same way, but
it is deleted one TTL after the `PATCH`: the record is still live, it just
points at the new content.

**Do not lower the TTL like this outside a demo.** A tombstone purged before it
reached a partitioned node is indistinguishable from a file that node never
saw, so when the partition heals that node teaches the file back — as a live
file. The grace TTL must exceed the longest partition the deployment expects to
survive; the 24h default is that margin.

## 8. Stop a node, bring it back

    docker stop node3        # crash: the others suspect, then declare it dead
    docker start node3       # recovery: same container, same volume, same data

While node3 is down, `curl -s http://127.0.0.1:8001/cluster/status` shows it go
from `suspect` to `dead` once the suspicion timeout passes, and back to `alive`
with a higher `incarnation` after it restarts and gossips again.

## 9. Tear down

    docker rm -f node1 node2 node3 node4 node5
    docker network rm almacen-net
    docker volume rm almacen-node1-data almacen-node2-data almacen-node3-data \
      almacen-node4-data almacen-node5-data

Removing the volumes erases all stored data. Leave them in place to restart the
cluster later with its state.
