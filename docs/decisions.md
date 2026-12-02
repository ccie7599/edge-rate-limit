# Design decisions

## 1. Count in memory and replicate deltas; don't increment a KV per request

An atomic NATS KV increment is a compare-and-swap: one RAFT append and fsync per write. In earlier
testing it peaked around 13K/s per node, and it can't be batched, because a batch is all-or-nothing
across unrelated keys. At hundreds of thousands of requests per second that would take dozens of
leaders and put an inter-region quorum round trip on every request.

So each regional adapter holds sliding-window counters in memory and acts on a hit immediately.
Every 100 ms it publishes one message carrying all its accumulated `(policy, key, slot) += n` deltas
to JetStream, the storage layer NATS KV is built on. Other regions merge them. The streams' `MaxAge`
equals the longest window, so a restarted adapter rebuilds its counters by replay.

- (+) A hit is a local memory operation. JetStream load is about 10 messages/s per adapter, whatever
  the request rate.
- (+) A region sees other regions' hits about one flush interval plus the network delay later.
- (−) A caller spraying many regions at once can overshoot by up to rate × convergence delay. For
  long windows this is noise.
- (−) Every node's memory scales with distinct active keys worldwide. See [sizing](sizing.md).

## 2. One delta stream per region

With one shared stream, every delta passes through that stream's leader. Across continents, a Tokyo
hit would travel through a US leader before Singapore saw it, and losing two of the stream's three
regions would stop replication everywhere.

Each region publishes to its own stream, `RL_D_<REGION>`, placed on that region's servers by a server
tag. Publishing never leaves the region. Every adapter runs one ordered consumer per region stream,
so a delta takes the direct path to each reader. Adapters look for new `RL_D_*` streams every few
seconds, so adding a region needs no restart elsewhere. A region outage stops only that region's
deltas, and on restart its stream replays from local disk.

For production, run at least three nodes per region with `STREAM_REPLICAS=3`. The placement tag keeps
every replica local, so replication cost doesn't cross oceans.

Convergence between regions is bounded by distance. Sydney to Frankfurt is about 250 ms round trip,
so "within 100 ms" holds within a continent; between continents, add the one-way network latency.

## 3. One adapter call per edge request, fail open

The worker batches every matched policy's hit into a single `POST /v1/rl/hit` and enforces on the
response. It bounds the call with a tight timeout and treats a timeout or error as "allow". A timeout
abandons only the reply: the adapter counts a hit when the request arrives, so a late answer still
registers (tested from Sydney: 50 requests, 12 timed out, every region counted 50). Only calls that
never reach the adapter go uncounted.

An edge-cached "is this key blocked" flag was rejected. API callers rarely repeat a key on the same
edge server within a cache TTL, so it adds a call without reducing load.

## 4. Keys are SHA-256 of the composed parts

The adapter stores only `policy + hash`, so raw JWTs, claims and body values never leave the edge.
Tokens rotate and carry personal data, so key on claims such as `sub`, not on the token.

A claim from an **unverified** JWT is as spoofable as any header: a caller can rotate it to evade a
limit. Policies keyed only on claims should set `verify: true` or combine the claim with `ip`.

## 5. Blocked requests still count

Every attempt increments the counter, including those that get a 429. A client that keeps hammering
stays blocked until it backs off, instead of being let through again in bursts.

## 6. Strong consistency through key ownership: deferred

For a strongly consistent limit, the adapter could forward each key to a single owner node. That
costs an inter-region round trip on most requests and makes resharding an event. Worth revisiting
only for a policy that can't tolerate a few hundred milliseconds of convergence.

## 7. Slew limits: admitted traffic only, clock-aligned intervals, capped reference

A slew limit's ceiling for an interval is `max(floor, reference + step)`, where the reference is the key's
admitted rate in the previous interval (busiest one-second bucket, or the average). The design choices:

- **Count only admitted requests toward the reference.** The opposite of decision 5: if refused requests
  counted, a caller hammering at 5,000 TPS would raise its own ceiling. Offered traffic is kept
  separately, for reporting.
- **Intervals aligned to the Unix clock.** Every region recalculates on the same boundary with no
  coordination, and the ceiling moves in steps, matching how the limit is usually described ("100 TPS
  more per minute"). A continuous ramp (about 1.7 TPS more every second) is a possible variant.
- **Busiest second by default.** A caller that starts late in an interval would get little credit from
  the average; with `peak` it's credited with the rate it actually reached.
- **Each bucket counts as at most its allowance.** Regions see each other's admissions one flush plus
  the network delay late, so a caller sending through several regions gets a little over the ceiling
  within a second. Without a cap, that excess becomes next interval's reference and the ceiling rises
  faster than `step` (measured: about +150 per interval instead of +100). Each node records the
  allowance it enforced per bucket and counts no more than that.
- **Shorter flush.** Rate windows are minutes long, so 100 ms of lag is noise. Slew compares within
  one-second buckets, so lag is a real fraction of the bucket. In a local three-region test at
  1,000 TPS, `FLUSH_MS=100` admitted 10-18% over the ceiling; `FLUSH_MS=20` admitted within 1%. Between
  continents, add the one-way latency. JetStream load at 20 ms is 50 messages/s per adapter.
- **Why not an edge KV store.** Per-request counting is almost all writes, and per-second enforcement
  needs other regions' counts within a fraction of a second. Akamai EdgeKV is built for read-heavy data
  with writes that propagate in up to about 10 seconds, so it can't hold these counters. It is a good
  fit for per-client slew settings (step, floor, exemptions) that the EdgeWorker reads.
