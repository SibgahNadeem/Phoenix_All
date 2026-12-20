# Phoenix: a self-healing, zone-aware, Dynamo-style key-value store

Final project for the Master's course **Distributed Systems (Sistem Terdistribusi)**, Faculty of Computer Science, Universitas Brawijaya, 2026.

**Team:** Eric Bukari and Sibgah Nadeem. Original repository: [semkolom/Phoenix_All](https://github.com/semkolom/Phoenix_All).

## What it is

Phoenix is a leaderless, peer-to-peer replicated key-value store. It runs as 6 nodes on 2 computers (zone A: n1-n3, zone B: n4-n6). Every key is stored on N = 3 nodes, always spread over both computers (2 + 1), with quorums R = W = 2. It stays available through node crashes, disk wipes and a partition between the two computers, and then repairs itself without any operator action.

| Part | How |
|---|---|
| Placement | Consistent hashing (SHA-1), 64 virtual nodes per node, zone-aware preference lists |
| Versioning | Vector clocks with disk-epoch actors; concurrent writes kept as siblings; tombstones for deletes |
| Failure detection | Gossip heartbeats every 0.5 s; SUSPECT after 3 s, DEAD after 60 s |
| Healing | Hinted handoff, read repair, Merkle-tree anti-entropy, re-replication |
| Storage | SQLite (WAL, fsync before acknowledging a write) |
| Extensions | E2: CRDTs (OR-Set, PN-Counter); E8: repair throttling with fewest-replicas-first priority |
| Deployment | Docker Compose, one file per computer |

## Repository layout

| Path | Contents |
|---|---|
| `phoenix/` | All project files: source code, tests, Docker and deployment files, experiment scripts and results |
| `phoenix/README.md` | Full documentation: quick start, API examples, two-computer deployment, how to reproduce results |
| `Phoenix-report-Bukari-Nadeem.pdf` | Project report |

## Quick start

See [`phoenix/README.md`](phoenix/README.md) for setup, running the test suite, the chaos suite, a local 6-node cluster and the two-computer deployment.

## AI assistance

Large parts of the code were generated with an AI assistant. This is disclosed in the report and in `phoenix/docs/AI-ASSISTANCE.md`.
