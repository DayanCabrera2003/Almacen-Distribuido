# Project Context — Tag-Based Distributed File Store

This document preserves the original assignment brief and the early framing that
led to the architecture.

**It is not the source of truth for the design.** That is
[architecture.md](architecture.md), which describes the system as built and
supersedes every design statement below. Where the two disagree, architecture.md
wins. What is kept here is the brief (verbatim, as the requirement of record)
and the reasoning behind the earliest decisions.

## Assignment brief (original, verbatim)

> Almacén distribuido de archivos basado en etiquetas
>
> **Descripción**
> La organización por etiquetas permite que un mismo archivo pertenezca a varias
> colecciones lógicas. En un sistema distribuido, los datos y los metadatos pueden
> replicarse de forma distinta, por lo que la frescura de ambos puede divergir y
> generar problemas de consistencia.
>
> **Objetivo general**
> Construir un almacén distribuido donde cada archivo tenga identidad estable,
> contenido, nombre y conjunto de etiquetas, con operaciones de alta, eliminación,
> listado y modificación de etiquetas.
>
> **Funcionalidades y alcance**
> - Identidad estable de archivos.
> - Almacenamiento distribuido del contenido.
> - Índices basados en etiquetas.
> - Operaciones para agregar y eliminar etiquetas.
> - Consultas sobre combinaciones de etiquetas.
> - Definición de consistencia y durabilidad tanto para contenido como para metadatos.
> - Tratamiento de actualizaciones concurrentes.
> - Semántica clara de eliminación.
> - Reconciliación después de particiones.
>
> **Referencias para comparación arquitectónica**
> - CephFS: comparación para separar metadatos y datos distribuidos.
> - IPFS: comparación para identificar contenido independientemente del nombre o ubicación.
> - Investigación sobre sistemas de archivos semánticos o basados en etiquetas:
>   referencia histórica para organización centrada en metadatos.

## Project framing

- **Quality bar**: serious/portfolio-grade, not a minimal course demo. Should hold
  up as a real design, even though scope is scaled to one developer.
- **Team size**: solo developer.
- **Language/stack**: Python.
- **Deployment/demo environment**: Docker — each node is a container started
  by hand with `docker run` (the course forbids docker-compose; see
  `docs/deployment.md`);
  cluster simulated locally, with partitions injected by disconnecting
  containers from the Docker network.

## Architecture decisions made so far

### 1. Consistency model
**AP with reconciliation** (Dynamo-style), not CP/Raft-style consensus. Rationale:
the brief explicitly asks for "reconciliación después de particiones" and
"tratamiento de actualizaciones concurrentes" — both are AP/eventual-consistency
concerns. A CP design (majority quorum, minority stops accepting writes) would
contradict "reconcile after the partition heals," since a true CP system prevents
divergence instead of reconciling it after the fact.

- Metadata (file records + tags): eventually consistent, merged via CRDTs.
- Content: durability via replication to a subset of nodes (see placement below).

### 2. File identity model
**Stable ID ≠ content hash** (inode + blob style, not pure IPFS-style content
addressing). Each file gets a UUID that never changes for its lifetime. The file
record points to a `content_hash` (SHA-256 of the current blob). Updating a file's
content changes which blob the record points to, but the file's identity, name
history, and tags persist. This enables real versioning and keeps name/tags stable
across content updates, which a pure content-addressed identity (where identity
IS the hash) would not allow without manual linking.

### 3. Topology
Symmetric peer nodes — no dedicated coordinator, no separate metadata-server role
like CephFS's MDS. Every node runs the same binary and plays two roles
simultaneously:
- **Data node**: stores a shard of content blobs (content-addressed, SHA-256),
  placed via rendezvous hashing (HRW) across a replica set of size R out of N nodes.
- **Metadata node**: stores a full replica of all file metadata (records + tag
  index), kept eventually consistent via gossip + CRDT merge.

Rationale for not mirroring CephFS's MDS/OSD split: that separation earns its
complexity at datacenter scale (metadata needs different hardware/latency
characteristics than bulk data). At this project's scale (a handful of nodes,
demo/portfolio purposes), splitting roles across physical nodes adds operational
complexity without benefit. Instead, responsibilities are separated **in software**
(independent packages: `storage/`, `cluster/`, `crdt/`, etc.), not across node
types. This trade-off vs. CephFS will be written up explicitly in the final docs,
per the assignment's request for architectural comparison.

Full metadata replication (vs. sharding metadata like content) is a deliberate
choice: it makes tag-combination queries (AND/OR across tags) trivial and fast on
any single node, with no scatter-gather across the cluster — directly serving the
"tag index" and "queries over tag combinations" requirements. Content, being much
larger, is sharded/replicated only to R of N nodes.

### 4. Communication planes
- **Client-facing**: REST over HTTP (FastAPI) — upload/download files, add/remove
  tags, query by tag combination.
- **Internal (node-to-node)**: gRPC — blob replication, gossip membership
  exchange, metadata anti-entropy.

### 5. Membership & failure detection
Gossip protocol, SWIM-inspired but simplified, implemented by hand on top of gRPC
(no mature off-the-shelf SWIM library in Python, and it's a core learning/portfolio
component in its own right): periodic heartbeats, suspicion before declaring a
node dead, propagation of membership changes via gossip.

## Where each early question was settled

| Question | Settled in [architecture.md](architecture.md) |
| --- | --- |
| Local persistence for blobs and metadata | §4 — flat filesystem for blobs, SQLite in WAL mode for metadata |
| Placement and replication parameters | §6 and §7 — HRW over `content_hash`, N=5, R=3, W=2 |
| Concurrency and conflict resolution | §8 — OR-Set for tags, LWW-register for name/content_hash/tombstone |
| Causality tracking | §8 — one vector clock per `FileRecord`, not per field |
| Deletion semantics | §9 — tombstones, grace TTL, reference-counted blob GC |
| Anti-entropy mechanics | §11 — push-pull gossip of `file_id → vector_clock` digests; Merkle diffing deferred |
| Membership and failure detection | §10 — SWIM-style suspicion and refutation |
| Consistency and durability of content vs metadata | §13 |
| Code layout | §17 |
