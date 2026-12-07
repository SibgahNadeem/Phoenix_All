# Phoenix: design document (Week 1)

Team: Eric Bukari, Sibgah Nadeem. Code drafted with an AI assistant; see `AI-ASSISTANCE.md`.

## 1. Goal and model
Phoenix is an AP, leaderless, Dynamo-style key-value store. Six nodes run on two computers: zone A holds n1-n3 and zone B holds n4-n6.
Every key has `N=3` replicas spread over both zones, and any node can coordinate a request. The system has to stay available
through crashes, disk loss and an A|B partition, and then heal on its own. Healing is complete when every key has `N`
identical replicas on both computers, no acknowledged write is lost, and no deleted record comes back (P1-P7).
The fault model is crash-recovery (including permanent loss and an empty disk), message loss and delay, and partitions.
Byzantine faults are out of scope.

## 2. Architecture (one process per node)
```
 HTTP API (aiohttp) /kv /crdt /client/* /peer/* /health /metrics /admin/*
        |                                   ^
   Coordinator (get/put/delete/crdt)    peer RPC handlers (replicate, read, ae_*, gc_probe, ...)
        |                                   |
   Ring (vnodes, zone-aware pref lists) <- Membership (gossip, ALIVE/SUSPECT/DEAD)
        |
   Background workers: hint delivery | anti-entropy (Merkle) | handoff GC | tombstone GC | health meter
        |         each repair mechanism takes tokens from its own token bucket (E8)
   Store: in-memory index (4096 hash buckets + generation counters) over SQLite (WAL, synchronous=FULL)
```
The same `Node` class runs on the real HTTP transport and on a deterministic simulated network (seeded latency, jitter,
loss, partitions, crashes). The simulated network uses a virtual-time event loop, so a 60 s chaos run takes well under a second.
All automated tests use the simulated network.

## 3. Key decisions

**Ring and placement (F1, F2).** The position of a key is the first 8 bytes of SHA-1(key). Each node has `V=64` virtual nodes.
The preference list walks the ring clockwise and skips nodes it has already chosen. It takes at most `N-1` nodes from any
one zone, so every key has replicas in both zones (2+1). The nodes after the first `N` form an extended fallback list that
sloppy quorums use. Placement is a pure function of the membership (node → zone), so every node computes the same ring
(TestRingDeterminism). Consecutive ring segments with identical preference lists are merged into "ranges". Ranges are the
unit of Merkle trees and of health accounting.

**Versioning (F4).** Every stored version carries a vector clock, and a put carries the context of the client's last read.
The coordinator increments one entry, and all versions that the new clock does not dominate are kept as siblings.
- *Actor ids.* The actor id is `node.diskEpoch`, and the disk epoch is a random id that is regenerated when a disk is wiped.
  A node that lost its disk therefore never reuses a counter (otherwise two different writes could carry the same dot and
  be confused).
- *Persisted counters.* The highest counter issued per actor is persisted in the same SQLite commit as the write.
  Chaos seed 311 found a bug where a counter was reserved in memory only and reused after a restart.
- *Pruning.* Clocks are not pruned. There are at most ~6 nodes × a few disk epochs, so clocks stay small. Pruning would
  risk dropping a sibling wrongly (P2).
- *Deletes.* A delete is a tombstone version with a clock, so it follows the same dominance rules.

**Membership (F5).** Each node gossips push-pull to `k=2` random peers plus the seeds every `T_gossip=0.5 s`. A node is
SUSPECT after `T_suspect=3 s` without a heartbeat increase and DEAD after `T_dead=60 s`. A SUSPECT node stays in the ring
and is only skipped for new requests; only DEAD changes the ring. This hysteresis avoids repair storms after short blips.
A restarted node uses incarnation = max(persisted+1, wall-clock ms), so it overrides old DEAD rumours.

**Quorums, sloppy quorum and hints (F3, F6).** A put is sent to the N preference-list nodes. For every unreachable or
SUSPECT target, the next healthy fallback receives the version together with a durable hint. Fallbacks in the same zone
as the missing target are preferred, to keep zone diversity. The coordinator acknowledges after `W` durable acks.
`sloppy=false` (strict) only counts the preference list.
A get waits for `R` answers and for at least one real preference-list replica when one can answer. This was added after
the "lose computer B" scenario returned NOT_FOUND from two empty fallbacks. If R answers are not reached, it asks more
fallbacks.
Hint delivery runs every second. Once the target has acknowledged, the fallback drops its temporary copy, but only if
the delivered versions cover everything it holds (chaos seed 20).

**Read repair (F7).** After a read, the coordinator asynchronously pushes the merged result to preference-list
replicas whose answers were missing or older.

**Merkle anti-entropy (F8).** Every `T_ae` seconds, each node first exchanges the root hashes of all shared ranges with
each replica peer. One side per pair (the lower id) then descends the sparse binary tree (depth 10, 1024 leaf buckets per
range) level by level and exchanges only the keys in differing leaves.
Trees are rebuilt lazily: a write bumps a per-bucket generation counter, and a cached tree is rebuilt only when the
generation sum of its range has changed. This "dirty flag" is cheaper than incremental updates and simpler to get right.
On the wire, hashes are truncated to 64 bits.

**Re-replication and temporary replicas (F9).** When a node becomes DEAD, every node rebuilds the ring without it.
Anti-entropy then fills the new replicas; those transfers are counted as "rereplication" in the metrics.
When the node returns, the ring changes back. Orphaned copies (keys a node holds but is not a replica for, and has no live
hint for) are deleted by handoff GC, but only after all N current replicas are ALIVE and confirm (read_many) that they
already hold everything the orphan copy has. Otherwise the copy is pushed to them first. Hints whose target is DEAD are
dropped once the data lives on a real replica (chaos seed 21).

**Tombstones (F10).** A tombstone may be collected after `T_gc` (600 s). Only the range leader collects it, and only if:
- the whole cluster is ALIVE, and
- a `gc_probe` of every node shows that the replicas hold exactly this tombstone, every other node holds nothing for the
  key, and nobody holds a hint for it.

The rule is deliberately conservative. Checking only the replicas was not enough: chaos seed 163 showed a temporary copy
on a non-replica resurrecting a value after replica-only GC.
Remaining risk: a node that is down for longer than `T_gc` and returns with an old value after the tombstone was collected
can resurrect that value. GC needs every member ALIVE, so this happens only if the node is removed from membership and
re-added later. An optional `stale_rejoin_wipe` makes a node that was away longer than `T_gc` discard its data on
rejoin. A permanently dead node blocks tombstone GC until the operator removes it.

**Persistence (F11).** Each node stores its records, hints, issued counters and metadata in one SQLite database on the volume
(WAL, `synchronous=FULL`). A writer thread group-commits, and a request is acknowledged only after its commit (fsync) returns.
A wiped node starts with a new disk epoch and is rebuilt by anti-entropy from its peers ("Phoenix").

**Health meter (F12).** Each node computes the health of the ranges it leads (the first ALIVE node of the preference list).
It compares the Merkle roots of the replicas and, where they differ, the per-key digests. Every key is classified as fully
replicated, under-replicated (fewer than N holders) or diverged (the holders differ). The dashboard sums these over the
cluster and plots them over time together with the fault events.

**E2: CRDTs.** `POST /crdt/{key}` reads the key, joins all CRDT siblings, applies the operation and writes the result with
the read context. Concurrent CRDT siblings are joined automatically wherever versions meet (on write, read, repair and
anti-entropy), so clients never see CRDT siblings.
- OR-Set: element → set of unique tags, plus a removed-tag set (add-wins).
- PN-Counter: one P and one N entry per actor.

**E8: throttling.** Each mechanism (hints, read repair, anti-entropy, re-replication, handoff) has its own token bucket in
bytes/s, so repair traffic can be capped without slowing client traffic. Repair work in each round is sorted by the number
of live holders, so keys with the fewest replicas are repaired first.

## 4. Testing strategy
- Unit and scenario tests run on the deterministic simulated network. They are seeded; the seed is printed and stored in
  `results/test_seeds.log` and can be replayed with `PHOENIX_SEED`.
- The checker (C1-C8) works on the recorded history plus a direct dump of every replica. Every write adds a unique
  `(client, seq)` item, so each acknowledged write can be traced.
- TestChaosHeal runs random crashes, restarts, a wipe, partitions and lossy links for 60 s, then heals and checks.
  Mutation tests (LWW instead of vector clocks, immediate tombstone GC, premature handoff GC, zone awareness off) show
  that the checker catches each of these bugs.
- One HTTP integration test runs 6 real processes.

## 5. Bugs found by the chaos suite ("war stories")
1. Seed 20, lost writes: hint delivery removed the fallback's whole copy, including versions that node had accepted as a
   temporary replica during a partition. Fix: drop the copy only if the delivered hints cover it.
2. Seed 21, orphans never collected: hints for a permanently DEAD node pinned the temporary copies forever.
3. Seed 163, resurrection: tombstone GC that confirms only with replicas lets a temporary copy push an old value back.
   Fix: the cluster-wide gc_probe.
4. Seed 311, resurrection: an issued vector-clock counter was not persisted, so a dot was reused after a restart.
5. Reads that returned NOT_FOUND after losing computer B: R was satisfied by two empty fallbacks.

## 6. Plan and risks
- Measure RTT and jitter on the LAN first, and set `T_rpc` and `T_suspect` from them.
- Python throughput: the spec lowers N5 to 500 ops/s for Python. The single-machine measurement in `results/` is far above
  that, but the 2-computer number must be measured by the team.
- Partitions are injected with iptables on real hardware. The single-machine runs use the application-level
  `/admin/faults` hook instead.
