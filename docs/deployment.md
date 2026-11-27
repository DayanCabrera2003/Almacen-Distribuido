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

## 10. Running on Ray

The same nodes can talk to each other through Ray actors instead of gRPC
(architecture §18). The steps differ from the sections above in four ways:

- the image is built with Ray in it;
- one node is the Ray head;
- each container joins the Ray cluster before it starts the node;
- containers get memory limits, because Ray adds several processes per node.

The network (section 2) and the REST API (section 5) are unchanged.

### Build the Ray image

    docker build -f docker/Dockerfile --build-arg EXTRAS=ray -t almacen:ray .

`EXTRAS=ray` installs the optional `ray` dependency group. Without it, the same
Dockerfile builds the gRPC-only image of section 1. Ray roughly doubles the
image: `almacen:ray` is 652 MB, `almacen:latest` 302 MB. The image's default
command still starts a gRPC node. Passing `ray-entrypoint.sh` as the command
runs it on Ray instead.

### Start the nodes

These commands use the names of sections 4 to 9: containers `node$i`, volumes
`almacen-node$i-data` and ports `800$i`. A gRPC cluster started from those
sections must be torn down first (section 9). To run both side by side, rename
the Ray cluster's containers, volumes and ports (the measured run below used
`rnode$i` and ports `810$i`), and change `RAY_HEAD_ADDRESS` and `ALMACEN_PEERS`
to match.

A three-node cluster, with node1 as the head:

    PEERS="node1@node1:0,node2@node2:0,node3@node3:0"

    for i in 1 2 3; do
      MEM=700m; HEAD=0
      [ $i = 1 ] && MEM=1g && HEAD=1
      docker run -d --init \
        --name node$i \
        --hostname node$i \
        --network almacen-net \
        -p 800$i:8000 \
        --memory=$MEM --shm-size=128m \
        -v almacen-node$i-data:/data \
        -e RAY_HEAD=$HEAD \
        -e RAY_HEAD_ADDRESS=node1:6379 \
        -e ALMACEN_TRANSPORT=ray \
        -e ALMACEN_NODE_ID=node$i \
        -e ALMACEN_PEERS="$PEERS" \
        -e ALMACEN_REPLICATION_FACTOR=3 \
        -e ALMACEN_WRITE_QUORUM=2 \
        -e ALMACEN_GOSSIP_INTERVAL_SECONDS=2 \
        -e ALMACEN_SUSPICION_TIMEOUT_SECONDS=6 \
        -e ALMACEN_GRACE_TTL_SECONDS=20 \
        almacen:ray ray-entrypoint.sh
    done

For five nodes, add `node4` and `node5` to `PEERS` and loop over `1 2 3 4 5`.

Under Ray, a node finds a peer by its node id, which is the name of the peer's
actor. The `host:port` part of each `ALMACEN_PEERS` entry is therefore unused,
and `:0` makes that visible. The entry must still be present, and the list must
still be identical on every node: it is the set of nodes that placement ranks.

Workers do not need the head to be up first. `ray-entrypoint.sh` retries
joining every 2 s and prints `waiting for the Ray head at node1:6379` until the
head answers. A node is up when its launcher logs `node_actor_ready`:

    for i in 1 2 3; do docker logs node$i 2>&1 | grep node_actor_ready; done

What the new flags and variables decide:

| Flag / variable | Why |
| --- | --- |
| `almacen:ray ray-entrypoint.sh` | Replaces the image's default command. The script starts Ray on this container (as the head, or joining the head) and then runs `python -m almacen.ray_launcher`, which creates the node's actor and watches it |
| `-e RAY_HEAD=1` (node1 only) | Runs `ray start --head` on port 6379. The head holds Ray's control state (GCS), so there must be exactly one. It is also the only node passed `--include-dashboard=false`, because worker nodes refuse that flag |
| `-e RAY_HEAD_ADDRESS=node1:6379` | Where workers join. This is also the entry point's default |
| `RAY_AUTH_MODE` (not set above) | Ray 2.60 turns on token authentication by default, and each container would generate its own token, so workers could not join. The entry point sets it to `disabled` unless you set a mode. **This is acceptable only on a private network.** Anyone who can reach port 6379 can then run code on every node. Port 6379 is not published here, and `almacen-net` is local to the host. Do not deploy it this way across an untrusted network |
| `RAY_OBJECT_STORE_BYTES` (not set above) | Size of Ray's object store per node. Default 100000000 (100 MB), kept small because nodes exchange blobs and records, not datasets. A blob travels between nodes as one Ray object, so the store is sized for files up to roughly this size; larger files were not tested |
| `-e ALMACEN_TRANSPORT=ray` | Peers are reached through their actors, and no gRPC server is started. The launcher refuses to run without it (exit code 2, event `wrong_transport`) |
| `ALMACEN_HTTP_PORT` (not set above) | Port the actor serves the REST API on inside the container. Default 8000, matching `-p 800$i:8000` |
| `--memory=1g` (head), `--memory=700m` (workers) | Caps each container. Ray's memory monitor kills worker processes when usage reaches 95% of the container's limit. If `docker stats` shows a node close to its limit, raise it |
| `--shm-size=128m` | Ray's object store lives in shared memory (`/dev/shm`). Docker's default of 64 MB is too small for it |
| `--init` | Runs a minimal init as PID 1. It reaps Ray's orphaned child processes, which Python as PID 1 would not, and forwards `docker stop`'s signal to the launcher |

### Sizing a cluster

`ALMACEN_WRITE_QUORUM=2` needs at least three nodes to survive one failure. With
two nodes, a blob has only two replicas, and W=2 needs both, so a single node
down blocks uploads. That is why the two-node walk-through below uses W=1.

Memory measured with `docker stats` on the walk-through below: about 570 MiB
for the head and about 310 MiB per worker. A three-node cluster therefore uses
about 1.2 GiB, and a five-node cluster about 1.8 GiB. The limits above add up
to 2.4 GB and 3.8 GB respectively. Check `free -h` before starting a cluster.

### Use it, read its logs

Requests are the same as in section 5, on ports 8001 onwards.

`docker logs` interleaves two sources. The launcher's own events
(`node_actor_ready`, `stale_node_actor_killed`, `node_actor_lost`,
`node_stopped`) are plain JSON lines. Everything the node itself logs comes
from inside the actor, and Ray forwards it with a prefix such as
`(NodeActor pid=123)` before each JSON object. To filter as in section 5,
strip the prefix first:

    docker logs -f node1 2>&1 | sed 's/^([^)]*) //' | grep member_state_changed

### Stop a node, lose the head

    docker stop -t 20 node2
    docker start node2

On `docker stop`, the launcher asks the actor to shut down. HTTP stops, gossip
stops and the stores are closed, all within a few seconds; the measured clean
stop took 1.9 s. `-t 20` gives Ray's own processes room beyond Docker's default
10 s before the container is killed. On `docker start`, the launcher removes
any actor left over from the previous run that still holds the name, and then
registers a new one.

The head is different. **Stopping node1 stops the Ray cluster.** Workers can
no longer look up peers, and each worker's launcher exits with a non-zero code
once its local Ray processes give up on the head and its health check of its
own actor fails. Bring the head back first (`docker start node1`), then
`docker start` the workers that exited. This single point of failure does not
exist in the gRPC deployment; architecture §18 explains why it is accepted.

### Walk-through: a crash and a partition on two nodes

The following was run and timed on a two-node cluster: a head and one worker,
started with the loop above for `i in 1 2`, with `PEERS` listing two nodes,
`ALMACEN_REPLICATION_FACTOR=2` and `ALMACEN_WRITE_QUORUM=1`. Gossip ran every
2 s, the suspicion timeout was 6 s, and the RPC timeout was the default 5 s.
Timings are measured from the command that caused them.

1. **Replicate.** Upload on node1 (`curl -F file=@README.md -F tags=demo
   http://127.0.0.1:8001/files`). The file is then listed and downloadable on
   node2 (`http://127.0.0.1:8002/files?tags=demo`).
2. **Crash the worker.** `docker stop -t 20 node2` (clean stop: 1.9 s). An
   upload on node1 returns 201 in 0.03 s: node2 has no actor any more, so the
   call to it fails at once instead of waiting out a timeout. In
   `http://127.0.0.1:8001/cluster/status`, node2 is `suspect` after 1 s and
   `dead` after 7 s.
3. **Restart it.** `docker start node2`. The node logs `node_actor_ready`
   9.5 s later. By 12.7 s it lists every file
   and has fetched the blobs it missed (`blob_caught_up`).
4. **Partition it.** `docker network disconnect almacen-net node2`. An upload on
   node1 during the partition takes 5.04 s, one RPC timeout. node2 is still a
   live replica in node1's view, so the write waits for it before W=1 is
   evaluated. node1 marks node2 `suspect` at 7.2 s and `dead` at 8.4 s.
   Meanwhile node2 cannot reach the head: its launcher logs `node_actor_lost`,
   and the container exits with code 1 at 12.1 s. Ray's own health check on the
   head declares node2's Ray node dead only at about 63.5 s. Unlike the gRPC
   partition of section 6, the isolated side does not keep serving, so there
   are no writes on both sides to reconcile.
5. **Heal.** `docker network connect almacen-net node2 && docker start node2`.
   The head still held node2's old actor, so the launcher kills it
   (`stale_node_actor_killed`, 8.5 s). The new actor is ready at 9.4 s, node1
   sees node2 `alive` at 11 s, and node2 has the blobs written during the
   partition at 11.4 s (`blob_caught_up`). Both nodes then list the same files
   and report the same record counts in `/cluster/status`.

### Tear down

Stop the workers before the head, so that each one stops cleanly:

    docker stop -t 20 node2 node3
    docker stop -t 20 node1
    docker rm node1 node2 node3

Remove the volumes as in section 9 if the data is no longer wanted.
