// Package slew holds per-key slew-rate counters in memory.
//
// A slew limit caps how fast a caller's traffic may grow, not how much traffic
// it may send. Time is cut into fixed intervals (for example one minute),
// aligned to the Unix epoch so every region agrees on the boundaries, and each
// interval into buckets (for example one second). Within an interval the
// ceiling is
//
//	ceiling = max(Floor, reference + Step)   (requests per second)
//
// where reference is the caller's admitted rate in the previous interval: its
// busiest bucket ("peak", the default) or its average ("mean"), with each
// bucket counted as no more than the allowance that was in force for it. With Hold > 1
// the reference is the highest of the last Hold intervals, so a short lull
// doesn't drop the ceiling straight back to Floor.
//
// A caller at 10 TPS may go to 10 + Step in the next interval; a caller at
// 10,000 TPS may stay there indefinitely. Requests over the ceiling are
// refused and are not counted as admitted, so hammering doesn't raise the
// reference. Offered traffic (admitted plus refused) is kept as well, for
// reporting.
//
// Counts are kept per bucket index (unixMillis / bucketMs), so local hits and
// deltas merged from other regions land in the same bucket as long as clocks
// agree to within a bucket.
package slew

import (
	"hash/fnv"
	"math"
	"sort"
	"sync"
	"time"
)

// Prefix marks slew ids in the shared replication stream. Rate-limit ids never
// start with it.
const Prefix = "\x01"

const (
	suffixAdmitted = "\x00a"
	suffixOffered  = "\x00o"
	numShards      = 256
)

// Spec is one policy's slew configuration.
type Spec struct {
	Step     float64       // TPS the ceiling may rise per interval
	Floor    float64       // ceiling for a caller with no history; default Step
	Interval time.Duration // ceiling changes at most once per interval
	Bucket   time.Duration // rate measurement granularity; default 1s
	Hold     int           // intervals of history the reference looks back over; default 1
	Mean     bool          // reference is the interval's average instead of its busiest bucket
}

func (s Spec) normalized() Spec {
	if s.Bucket <= 0 {
		s.Bucket = time.Second
	}
	if s.Hold <= 0 {
		s.Hold = 1
	}
	if s.Floor <= 0 {
		s.Floor = s.Step
	}
	return s
}

// History is how far back a spec reads: the current interval plus Hold before it.
func (s Spec) History() time.Duration {
	s = s.normalized()
	return time.Duration(s.Hold+1) * s.Interval
}

type counts struct {
	admitted, offered uint32
	// allowed is the allowance this node enforced in the bucket (0 if it only
	// heard about the bucket from other regions). The reference counts a bucket
	// as at most its allowance, so admissions that slipped through on
	// replication lag don't compound into a faster-rising ceiling.
	allowed uint32
}

type entry struct {
	bucketMs int64
	spec     Spec // last spec seen on a local hit; zero for remote-only keys
	b        map[int64]*counts
	last     int64

	// Reference cache for one interval. A late remote delta for an earlier
	// bucket clears it.
	refEpoch int64
	refTPS   float64
	refOK    bool
}

type shard struct {
	mu sync.Mutex
	m  map[string]*entry
}

// Store is safe for concurrent use.
type Store struct {
	shards     [numShards]shard
	maxHistory time.Duration
}

// New returns a store that keeps at most maxHistory of buckets per key.
func New(maxHistory time.Duration) *Store {
	s := &Store{maxHistory: maxHistory}
	for i := range s.shards {
		s.shards[i].m = make(map[string]*entry)
	}
	return s
}

// ID is the store key for a policy and hashed caller key.
func ID(policy, key string) string { return Prefix + policy + "\x00" + key }

// Result of a hit.
type Result struct {
	Admitted     bool
	Count        uint32  // admitted in the current bucket, including this hit if admitted
	Allowed      uint32  // admissions allowed in the current bucket
	CeilingTPS   float64 // current ceiling
	ReferenceTPS float64 // the rate the ceiling was built from
	Bucket       int64   // bucket index, for replication
	BucketMs     int64
	NextBucket   time.Duration // until the bucket rolls over
	NextStep     time.Duration // until the ceiling is recalculated
}

func (s *Store) shardFor(id string) *shard {
	h := fnv.New32a()
	h.Write([]byte(id))
	return &s.shards[h.Sum32()%numShards]
}

// Hit offers cost requests for id at now and admits them if they fit under the
// ceiling. The caller replicates Bucket += cost to AdmittedID(id) when
// admitted, and to OfferedID(id) always.
func (s *Store) Hit(id string, spec Spec, cost uint32, now time.Time) Result {
	spec = spec.normalized()
	bms := spec.Bucket.Milliseconds()
	ims := spec.Interval.Milliseconds()
	nowMs := now.UnixMilli()
	cur := nowMs / bms
	epoch := nowMs / ims

	sh := s.shardFor(id)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e := sh.get(id, bms)
	if e.spec != spec {
		e.spec = spec
		e.refOK = false
	}
	ref := e.reference(epoch, spec)
	ceiling := math.Max(spec.Floor, ref+spec.Step)
	allowed := uint32(math.Floor(ceiling * float64(bms) / 1000))
	if allowed == 0 {
		allowed = 1
	}
	c := e.bucket(cur)
	c.offered += cost
	c.allowed = max(c.allowed, allowed)
	r := Result{
		CeilingTPS: ceiling, ReferenceTPS: ref, Allowed: allowed, Bucket: cur, BucketMs: bms,
		NextBucket: time.Duration((cur+1)*bms-nowMs) * time.Millisecond,
		NextStep:   time.Duration((epoch+1)*ims-nowMs) * time.Millisecond,
	}
	if c.admitted+cost <= allowed {
		c.admitted += cost
		r.Admitted = true
	}
	r.Count = c.admitted
	e.prune(cur, spec, s.maxHistory)
	return r
}

// AdmittedID and OfferedID are the replication ids for a slew key's two counters.
func AdmittedID(id string) string { return id + suffixAdmitted }
func OfferedID(id string) string  { return id + suffixOffered }

// Add merges a replicated delta. id is AdmittedID or OfferedID of a slew id;
// width is the bucket width.
func (s *Store) Add(id string, width time.Duration, bucket int64, n uint32, now time.Time) {
	if len(id) < 2 {
		return
	}
	base, kind := id[:len(id)-2], id[len(id)-2:]
	if kind != suffixAdmitted && kind != suffixOffered {
		return
	}
	bms := width.Milliseconds()
	if bms <= 0 || bucket <= (now.UnixMilli()-s.maxHistory.Milliseconds())/bms {
		return
	}
	sh := s.shardFor(base)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e := sh.get(base, bms)
	c := e.bucket(bucket)
	if kind == suffixAdmitted {
		c.admitted += n
		if e.refOK && e.spec.Interval > 0 && bucket < e.refEpoch*e.spec.Interval.Milliseconds()/bms {
			e.refOK = false
		}
	} else {
		c.offered += n
	}
}

// Point is one bucket of a key's history.
type Point struct {
	At       int64  `json:"t"` // bucket start, unix ms
	Admitted uint32 `json:"admitted"`
	Offered  uint32 `json:"offered"`
}

// Snapshot is a key's recent history and its ceiling right now, for display.
type Snapshot struct {
	BucketMs     int64   `json:"bucket_ms"`
	CeilingTPS   float64 `json:"ceiling_tps"`
	ReferenceTPS float64 `json:"reference_tps"`
	Points       []Point `json:"points"`
}

// Peek returns id's buckets since now-span, oldest first, without counting a hit.
func (s *Store) Peek(id string, span time.Duration, now time.Time) Snapshot {
	sh := s.shardFor(id)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, ok := sh.m[id]
	if !ok {
		return Snapshot{Points: []Point{}}
	}
	nowMs := now.UnixMilli()
	from := (nowMs - span.Milliseconds()) / e.bucketMs
	snap := Snapshot{BucketMs: e.bucketMs, Points: []Point{}}
	for i, c := range e.b {
		if i > from && i <= nowMs/e.bucketMs {
			snap.Points = append(snap.Points, Point{At: i * e.bucketMs, Admitted: c.admitted, Offered: c.offered})
		}
	}
	sort.Slice(snap.Points, func(i, j int) bool { return snap.Points[i].At < snap.Points[j].At })
	if e.spec.Interval > 0 {
		snap.ReferenceTPS = e.reference(nowMs/e.spec.Interval.Milliseconds(), e.spec)
		snap.CeilingTPS = math.Max(e.spec.Floor, snap.ReferenceTPS+e.spec.Step)
	}
	return snap
}

// GC drops buckets older than each key's history, and keys left empty, and
// returns the number of live keys.
func (s *Store) GC(now time.Time) int {
	live := 0
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		for id, e := range sh.m {
			cur := now.UnixMilli() / e.bucketMs
			e.prune(cur, e.spec, s.maxHistory)
			if len(e.b) == 0 || e.last <= cur-s.maxHistory.Milliseconds()/e.bucketMs {
				delete(sh.m, id)
			}
		}
		live += len(sh.m)
		sh.mu.Unlock()
	}
	return live
}

func (sh *shard) get(id string, bms int64) *entry {
	e, ok := sh.m[id]
	if !ok || e.bucketMs != bms {
		// New key, or the policy's bucket width changed: start over.
		e = &entry{bucketMs: bms, b: make(map[int64]*counts)}
		sh.m[id] = e
	}
	return e
}

func (e *entry) bucket(i int64) *counts {
	c, ok := e.b[i]
	if !ok {
		c = &counts{}
		e.b[i] = c
	}
	if i > e.last {
		e.last = i
	}
	return c
}

// reference is the admitted rate, in TPS, that the ceiling for interval epoch
// is built from: the highest per-interval peak (or mean) over the Hold
// intervals before it.
func (e *entry) reference(epoch int64, spec Spec) float64 {
	if e.refOK && e.refEpoch == epoch {
		return e.refTPS
	}
	bms := e.bucketMs
	per := spec.Interval.Milliseconds() / bms // buckets per interval
	best := 0.0
	for k := int64(1); k <= int64(spec.Hold); k++ {
		start := (epoch - k) * per
		var peak, sum uint32
		for i := start; i < start+per; i++ {
			if c, ok := e.b[i]; ok {
				a := c.admitted
				if c.allowed > 0 && a > c.allowed {
					a = c.allowed
				}
				sum += a
				peak = max(peak, a)
			}
		}
		v := float64(peak)
		if spec.Mean {
			v = float64(sum) / float64(per)
		}
		best = math.Max(best, v*1000/float64(bms))
	}
	e.refEpoch, e.refTPS, e.refOK = epoch, best, true
	return best
}

// prune drops buckets older than the spec's history (or older than maxHistory
// for a remote-only key, whose spec isn't known here yet).
func (e *entry) prune(cur int64, spec Spec, maxHistory time.Duration) {
	keep := maxHistory.Milliseconds()/e.bucketMs + 1
	if spec.Interval > 0 {
		keep = spec.History().Milliseconds()/e.bucketMs + 1
	}
	if len(e.b) <= int(keep) {
		return
	}
	for i := range e.b {
		if i <= cur-keep {
			delete(e.b, i)
		}
	}
}
