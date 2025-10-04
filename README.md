# Blobby Mock Cluster

This repository contains a lightweight, in-memory teaching implementation inspired by Hudson River Trading's Blobby filesystem. It models the major moving pieces—clients, proxies, chunk servers, copyset-based placement, a repair worker, and synthetic probers—so you can experiment with the core ideas without running a full distributed system.

## What is Included
- **Client library (`blobby_mock/client.py`)** – exposes the same API sketched in the blog (`create`, `append`, `pread`, etc.) and handles block chunking, parity-aware reads, and append-only writes.
- **Proxy server (`blobby_mock/proxy.py`)** – sits between clients and the metadata store, selects copysets for new blocks, writes chunk metadata, and steers clients to the right chunk servers.
- **Chunk servers (`blobby_mock/chunkserver.py`)** – each server stores chunk payloads on local memory, tracks health, and exposes byte-range reads.
- **Metadata store (`blobby_mock/metadata.py`)** – an in-memory stand-in for FoundationDB that keeps filesystem and cluster metadata with simple ACID-like semantics guarded by a lock.
- **Copyset placement (`blobby_mock/placement.py`)** – deterministic copyset selection that keeps correlated failures low.
- **Simple XOR parity (`blobby_mock/coding.py`)** – adds one parity chunk per block so the system can survive the loss of a single data chunk.
- **Repair worker (`blobby_mock/repair.py`)** – scans metadata, detects missing chunks, and relocates them onto healthy servers using the stored parity.
- **Synthetic prober (`blobby_mock/prober.py`)** – repeatedly writes/reads a file to gather rough latency numbers, mimicking the dedicated probers described in the article.
- **Cluster wiring (`blobby_mock/cluster.py`)** – helper class that wires all services together and exposes a convenient `create_client()` factory.
- **Demonstration script (`examples/demo.py`)** – walks through creating a cluster, writing data, simulating a chunk loss, repairing it, and running the prober.

## Quick Start
```bash
python -m examples.demo
```
The demo script prints a small sample read, simulates a chunk loss on one server, shows that parity keeps the file readable, runs the repair service to move chunks to healthy hardware, and finally executes the synthetic prober.

## Design Notes
- **Append-only writes**: writers buffer data until they have a full block (two data chunks by default) and rely on the proxy to pad and distribute chunks across copysets. Partial writes are supported via `flush()`.
- **Erasure coding**: the mock implements a single XOR parity chunk. Extending it to full Reed–Solomon parity (e.g., 6+3 layout) would require using a proper coding library, but the flow of allocating parity chunks is already modeled.
- **Copysets**: the `CopysetManager` deterministically assigns blocks to pre-defined groups so that two unrelated blocks are less likely to share the exact same failure domain.
- **Repair loop**: when a chunk server fails or loses data, the repair worker rebuilds data chunks from parity or recomputes parity from data, and rewrites the chunk to a healthy server chosen from the same copyset.
- **Prob ing**: probers use the real client library, so performance measurements include the full stack (client + proxy + chunk servers).

## Limitations & Ideas for Exploration
- Networking, persistence, authentication, and real concurrency are out of scope; everything runs in a single process with coarse locking.
- Only a single parity chunk is implemented; adding more parity chunks or switching to replication exercises different design trade-offs.
- Metadata durability is not modeled. To mimic FoundationDB better, you could swap in an embedded KV store or add logging.
- Chaos testing hooks are trivial—but you can extend `RepairService` to schedule work, throttle bandwidth, or inject additional failure modes.

Have fun poking at the internals! Start from `examples/demo.py`, or import `BlobbyCluster` in your own scripts to design new workloads or extend the system.
