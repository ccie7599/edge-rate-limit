package slew

import (
	"testing"
	"time"
)

// t0 is a minute boundary, so intervals line up with the test's steps.
var t0 = time.UnixMilli(1_790_000_040_000)

var spec = Spec{Step: 100, Floor: 100, Interval: time.Minute}

// offer sends tps requests in each one-second bucket of the minute starting at
// start, and returns how many were admitted per second (the minimum and
// maximum seen) and refused in total.
func offer(s *Store, id string, sp Spec, tps int, start time.Time) (minAdm, maxAdm, refused int) {
	minAdm = 1 << 30
	for sec := 0; sec < 60; sec++ {
		at := start.Add(time.Duration(sec) * time.Second)
		adm := 0
		for i := 0; i < tps; i++ {
			// Spread the requests through the second.
			r := s.Hit(id, sp, 1, at.Add(time.Duration(i*1000/tps)*time.Millisecond))
			if r.Admitted {
				adm++
			} else {
				refused++
			}
		}
		minAdm, maxAdm = min(minAdm, adm), max(maxAdm, adm)
	}
	return
}

// The customer's diagram: 100 TPS, then 200, then 400 offered with 300
// admitted and 100 refused with HTTP 429.
func TestDiagram(t *testing.T) {
	s := New(10 * time.Minute)
	steps := []struct{ offered, admitted, refusedPerSec int }{
		{100, 100, 0},
		{200, 200, 0},
		{400, 300, 100},
		{400, 400, 0}, // having held 300, the ceiling is now 400
	}
	for m, st := range steps {
		lo, hi, ref := offer(s, "c", spec, st.offered, t0.Add(time.Duration(m)*time.Minute))
		if lo != st.admitted || hi != st.admitted || ref != st.refusedPerSec*60 {
			t.Fatalf("minute %d offered %d: admitted %d-%d/s, refused %d; want %d/s and %d", m, st.offered, lo, hi, ref,
				st.admitted, st.refusedPerSec*60)
		}
	}
}

// A caller already at high volume isn't limited: only growth is.
func TestHighSteadyRateIsNotLimited(t *testing.T) {
	s := New(10 * time.Minute)
	sp := Spec{Step: 100, Floor: 100, Interval: 10 * time.Second}
	tps := 100
	for i := 0; i < 30; i++ { // 30 intervals, +100 TPS each: ends near 3000 TPS
		at := t0.Add(time.Duration(i) * sp.Interval)
		for sec := 0; sec < 10; sec++ {
			for j := 0; j < tps; j++ {
				if r := s.Hit("big", sp, 1, at.Add(time.Duration(sec)*time.Second)); !r.Admitted {
					t.Fatalf("interval %d at %d TPS refused (ceiling %.0f)", i, tps, r.CeilingTPS)
				}
			}
		}
		tps += 100
	}
}

// Refused requests don't raise the reference: hammering at 5000 TPS from a
// standing start climbs only Step per interval.
func TestRefusedDoNotRaiseCeiling(t *testing.T) {
	s := New(10 * time.Minute)
	want := 100.0
	for m := 0; m < 4; m++ {
		at := t0.Add(time.Duration(m) * time.Minute)
		r := s.Hit("hammer", spec, 1, at)
		if r.CeilingTPS != want {
			t.Fatalf("minute %d: ceiling %.0f, want %.0f", m, r.CeilingTPS, want)
		}
		offer(s, "hammer", spec, 5000, at)
		want += 100
	}
}

func TestLullDropsToFloorUnlessHeld(t *testing.T) {
	for _, hold := range []int{1, 3} {
		s := New(10 * time.Minute)
		sp := spec
		sp.Hold = hold
		offer(s, "c", sp, 100, t0)
		offer(s, "c", sp, 200, t0.Add(time.Minute))
		// Minute 2 idle; in minute 3 the ceiling comes from minutes 2..(3-hold).
		r := s.Hit("c", sp, 1, t0.Add(3*time.Minute))
		want := map[int]float64{1: 100, 3: 300}[hold]
		if r.CeilingTPS != want {
			t.Fatalf("hold %d: ceiling after a lull %.0f, want %.0f", hold, r.CeilingTPS, want)
		}
	}
}

func TestMeanReference(t *testing.T) {
	s := New(10 * time.Minute)
	sp := spec
	sp.Mean = true
	// 100 TPS for only the last 30 s of a minute: mean 50, peak 100.
	for sec := 30; sec < 60; sec++ {
		for i := 0; i < 100; i++ {
			s.Hit("c", sp, 1, t0.Add(time.Duration(sec)*time.Second))
		}
	}
	if r := s.Hit("c", sp, 1, t0.Add(time.Minute)); r.CeilingTPS != 150 {
		t.Fatalf("mean reference: ceiling %.0f, want 150", r.CeilingTPS)
	}
}

// Deltas from other regions count toward the current bucket and toward the
// next interval's reference, and a late delta for the previous interval
// updates a cached reference.
func TestRemoteDeltas(t *testing.T) {
	s := New(10 * time.Minute)
	id := ID("pay", "k")
	bucket := t0.UnixMilli() / 1000
	s.Hit(id, spec, 1, t0) // local key now has a spec
	s.Add(AdmittedID(id), time.Second, bucket, 99, t0)
	if r := s.Hit(id, spec, 1, t0.Add(10*time.Millisecond)); r.Admitted {
		t.Fatalf("101st admission in a 100/s bucket was allowed: %+v", r)
	}
	next := t0.Add(time.Minute)
	if r := s.Hit(id, spec, 1, next); r.CeilingTPS != 200 {
		t.Fatalf("ceiling %.0f, want 200", r.CeilingTPS)
	}
	s.Add(AdmittedID(id), time.Second, bucket+5, 250, next) // late, into the previous minute
	if r := s.Hit(id, spec, 1, next.Add(time.Millisecond)); r.CeilingTPS != 350 {
		t.Fatalf("after late delta: ceiling %.0f, want 350", r.CeilingTPS)
	}
	s.Add(OfferedID(id), time.Second, bucket, 7, t0)
	if p := s.Peek(id, 2*time.Minute, next); len(p.Points) == 0 || p.Points[0].Offered != 9 || p.Points[0].Admitted != 100 {
		t.Fatalf("peek: %+v", p)
	}
}

func TestGC(t *testing.T) {
	s := New(3 * time.Minute)
	s.Hit("a", spec, 1, t0)
	if n := s.GC(t0.Add(time.Minute)); n != 1 {
		t.Fatalf("live keys %d, want 1", n)
	}
	if n := s.GC(t0.Add(5 * time.Minute)); n != 0 {
		t.Fatalf("live keys %d, want 0", n)
	}
}

// Admissions over the allowance (replication lag) don't raise the next ceiling
// beyond reference + Step.
func TestOvershootDoesNotCompound(t *testing.T) {
	s := New(10 * time.Minute)
	id := ID("pay", "k")
	s.Hit(id, spec, 1, t0)                                           // allowance 100 recorded locally
	s.Add(AdmittedID(id), time.Second, t0.UnixMilli()/1000, 140, t0) // other regions overshot: 141 admitted
	if r := s.Hit(id, spec, 1, t0.Add(time.Minute)); r.CeilingTPS != 200 {
		t.Fatalf("ceiling %.0f, want 200", r.CeilingTPS)
	}
}
