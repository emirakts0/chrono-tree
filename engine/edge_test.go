package engine

import (
	"math"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"
)

// firedIDs runs one Last-price tick and returns the ids it fired, sorted.
func firedIDs(e *Engine, sym string, last Price, ts int64, dims [dimMax]uint16) []AlertID {
	e.matchName(sym, &Tick{Last: last, Present: 1 << uint(PriceLast), TS: ts, Dims: dims})
	e.Sync()
	var ids []AlertID
	for _, tr := range drainTriggers(e) {
		ids = append(ids, tr.ID)
	}
	slices.SortFunc(ids, func(a, b AlertID) int { return slices.Compare(a[:], b[:]) })
	return ids
}

func lastSpec(id uint32, sym string, dir Direction, price Price, dims [dimMax]uint16) AlertSpec {
	return AlertSpec{ID: mkID(id), Symbol: sym, PriceType: PriceLast, Direction: dir,
		TargetPrice: price, ValidFrom: 1, Dims: dims}
}

func wantIDs(t *testing.T, step string, got []AlertID, want ...uint32) {
	t.Helper()
	ids := make([]AlertID, len(want))
	for i, v := range want {
		ids[i] = mkID(v)
	}
	if !slices.Equal(got, ids) {
		t.Fatalf("%s: fired %v, want %v", step, got, ids)
	}
}

// TestLiveTargetsBehindEdgeStillFire pins the edge's safety: ticks skip
// targets that already fired, and anything still live behind the price
// frontier — added later, paused, or not yet valid — must not be skipped.
func TestLiveTargetsBehindEdgeStillFire(t *testing.T) {
	for _, width := range []int{0, 2} {
		liveTargetsBehindEdge(t, width)
	}
}

func liveTargetsBehindEdge(t *testing.T, width int) {
	cfg := DefaultConfig()
	cfg.DimCount = width
	e := New(cfg)
	defer e.Close()
	dims := Dims()
	if width > 0 {
		dims = Dims(3, 4)
	}
	must := func(a AlertSpec) {
		t.Helper()
		if err := e.Upsert(a); err != nil {
			t.Fatal(err)
		}
	}

	// Added behind both edges after they advanced.
	must(lastSpec(1, "A", DirGTE, 100, dims))
	must(lastSpec(2, "A", DirLTE, 100, dims))
	e.Sync()
	wantIDs(t, "gte frontier", firedIDs(e, "A", 200, 1, dims), 1)
	wantIDs(t, "lte frontier", firedIDs(e, "A", 50, 2, dims), 2)
	must(lastSpec(3, "A", DirGTE, 150, dims))
	must(lastSpec(4, "A", DirLTE, 80, dims))
	e.Sync()
	wantIDs(t, "gte behind edge", firedIDs(e, "A", 200, 3, dims), 3)
	wantIDs(t, "lte behind edge", firedIDs(e, "A", 50, 4, dims), 4)

	// Paused and not-yet-valid targets inside a fired span: the span's
	// removal must leave them indexed and the edge must stop at them.
	must(lastSpec(5, "B", DirGTE, 5, dims))
	must(lastSpec(6, "B", DirGTE, 10, dims))
	if err := e.SetStatus(mkID(6), StatusPaused); err != nil {
		t.Fatal(err)
	}
	late := lastSpec(7, "B", DirGTE, 50, dims)
	late.ValidFrom = 50
	must(late)
	must(lastSpec(8, "B", DirGTE, 100, dims))
	e.Sync()
	wantIDs(t, "span", firedIDs(e, "B", 200, 1, dims), 5, 8)
	sid, _ := e.syms.Get("B")
	snap := e.states[sid].snap.Load()
	ti := treeIndex(PriceLast, DirGTE)
	if n := snap.trees[ti].Len(); n != 2 {
		t.Fatalf("width %d: %d entries left after the span removal, want the 2 live ones", width, n)
	}
	if edge := snap.edges(dims, e.dimWidth)[ti].Load(); edge != 10 {
		t.Fatalf("width %d: edge = %d, want 10 (the lowest live target)", width, edge)
	}
	if err := e.SetStatus(mkID(6), StatusActive); err != nil {
		t.Fatal(err)
	}
	wantIDs(t, "resumed", firedIDs(e, "B", 200, 2, dims), 6)
	wantIDs(t, "now valid", firedIDs(e, "B", 200, 50, dims), 7)
	if s := e.Stats(); s.Live != 0 {
		t.Fatalf("width %d: Live = %d, want 0", width, s.Live)
	}
}

// TestEdgeSetLifecycle pins how edge sets travel between snapshots: a block
// that only loses entries keeps sharing its set, an insert swaps in a fresh
// one pulled back over the new target, and a block left empty drops its set.
func TestEdgeSetLifecycle(t *testing.T) {
	defer goleak.VerifyNone(t)
	cfg := DefaultConfig()
	cfg.DimCount = 1
	e := New(cfg)
	defer e.Close()
	x, y := Dims(1), Dims(2)
	for _, a := range []AlertSpec{
		lastSpec(1, "S", DirGTE, 100, x), lastSpec(2, "S", DirGTE, 300, x),
		lastSpec(3, "S", DirGTE, 100, y),
	} {
		if err := e.Upsert(a); err != nil {
			t.Fatal(err)
		}
	}
	e.Sync()
	sid, _ := e.syms.Get("S")
	load := func() *snapshot { return e.states[sid].snap.Load() }
	ti := treeIndex(PriceLast, DirGTE)

	// No alert carries these dims: the tick is a no-op before any tree probe.
	wantIDs(t, "absent block", firedIDs(e, "S", 1000, 1, Dims(9)))
	if got := load().edges(Dims(9), e.dimWidth); got != nil {
		t.Fatal("edge set exists for a dims block without entries")
	}

	wantIDs(t, "block x", firedIDs(e, "S", 200, 1, x), 1)
	s1 := load()
	setX := s1.edges(x, e.dimWidth)
	if edge := setX[ti].Load(); edge != 300 {
		t.Fatalf("edge = %d after the scan, want 300 (the first target it did not reach)", edge)
	}
	if edge := s1.edges(y, e.dimWidth)[ti].Load(); edge != math.MinInt64 {
		t.Fatalf("block y edge = %d, want untouched: blocks are independent", edge)
	}

	// Removal only: the next snapshot shares the set.
	wantIDs(t, "block y", firedIDs(e, "S", 200, 2, y), 3)
	s2 := load()
	if s2 == s1 {
		t.Fatal("snapshot not republished after block y's removal")
	}
	if s2.edges(x, e.dimWidth) != setX {
		t.Fatal("a block that gained no entry must keep sharing its edge set")
	}
	if got := s2.edges(y, e.dimWidth); got != nil {
		t.Fatal("emptied block kept its edge set")
	}
	if n := len(s2.blocks); n != 1 {
		t.Fatalf("blocks = %d, want 1", n)
	}

	// Insert behind the edge: a fresh set, pulled back; the old one untouched.
	if err := e.Upsert(lastSpec(4, "S", DirGTE, 150, x)); err != nil {
		t.Fatal(err)
	}
	e.Sync()
	fresh := load().edges(x, e.dimWidth)
	if fresh == setX {
		t.Fatal("an insert must not reuse the set old-snapshot readers still advance")
	}
	if edge := fresh[ti].Load(); edge != 150 {
		t.Fatalf("fresh edge = %d, want 150", edge)
	}
	if edge := setX[ti].Load(); edge != 300 {
		t.Fatalf("old snapshot's edge = %d, want 300", edge)
	}
	wantIDs(t, "behind edge", firedIDs(e, "S", 200, 3, x), 4)
}

// TestEdgeNeverHidesLiveTargets is the liveness counterpart of TestStressRace:
// under concurrent ticks, inserts and pause/resume, every alert must still
// fire exactly once by the time the price has crossed everything. An edge
// advanced past a live target would strand it silently.
func TestEdgeNeverHidesLiveTargets(t *testing.T) {
	for _, width := range []int{0, 1} {
		edgeNeverHidesLiveTargets(t, width)
	}
}

func edgeNeverHidesLiveTargets(t *testing.T, width int) {
	cfg := DefaultConfig()
	cfg.DimCount = width
	cfg.TriggerQueueSize = 1 << 20
	e := New(cfg)
	defer e.Close()
	blockDims := func(i int) [dimMax]uint16 {
		if width == 0 {
			return Dims()
		}
		return Dims(uint16(i % 3))
	}

	var next atomic.Uint32
	var stop atomic.Bool
	var wg sync.WaitGroup
	for p := 0; p < 4; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(p)))
			price := Price(500)
			for i := 0; !stop.Load(); i++ {
				price = min(max(price+Price(rng.Intn(41)-20), 1), 999)
				e.matchName("HOT", &Tick{Last: price, Present: 1 << uint(PriceLast),
					TS: 100, Dims: blockDims(i)})
			}
		}(p)
	}
	for m := 0; m < 2; m++ {
		wg.Add(1)
		go func(m int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(100 + int64(m)))
			for i := 0; i < 20_000; i++ {
				id := next.Add(1)
				if err := e.Upsert(lastSpec(id, "HOT", Direction(rng.Intn(2)),
					Price(1+rng.Intn(999)), blockDims(rng.Intn(3)))); err != nil {
					t.Error(err)
					return
				}
				if victim := mkID(uint32(1 + rng.Intn(int(id)))); rng.Intn(4) == 0 {
					_ = e.SetStatus(victim, StatusPaused) // fired ones reject; fine
					_ = e.SetStatus(victim, StatusActive)
				}
			}
		}(m)
	}
	time.Sleep(200 * time.Millisecond)
	stop.Store(true)
	wg.Wait()
	e.Sync()

	// Cross everything in every block, both directions.
	for b := 0; b < 3; b++ {
		for _, last := range []Price{math.MaxInt64, math.MinInt64} {
			e.matchName("HOT", &Tick{Last: last, Present: 1 << uint(PriceLast),
				TS: 100, Dims: blockDims(b)})
		}
	}
	e.Sync()
	fired := make(map[AlertID]int)
	for _, tr := range drainTriggers(e) {
		fired[tr.ID]++
	}
	total := next.Load()
	for id := uint32(1); id <= total; id++ {
		if n := fired[mkID(id)]; n != 1 {
			t.Fatalf("width %d: alert %d fired %d times, want exactly 1", width, id, n)
		}
	}
	if s := e.Stats(); s.Live != 0 || s.DroppedTriggers != 0 {
		t.Fatalf("width %d: stats = %+v, want Live 0 and no drops", width, s)
	}
}

// TestStaleRefCannotTouchRecycledOccupant pins the generation check on every
// control-plane transition. A ref can outlive its handout by a moment (the
// flusher retires the slot before the ledger pass drops the ref); once the
// slot is re-handed, acting through the stale ref must fail rather than
// pause or cancel the new occupant.
func TestStaleRefCannotTouchRecycledOccupant(t *testing.T) {
	defer goleak.VerifyNone(t)
	e := New(DefaultConfig())
	defer e.Close()
	if err := e.Upsert(testSpec(1, "S", PriceBid, DirGTE, 100)); err != nil {
		t.Fatal(err)
	}
	e.mu.Lock()
	stale := e.refs[AlertID{1}]
	e.mu.Unlock()
	if err := e.Cancel(AlertID{1}); err != nil {
		t.Fatal(err)
	}
	e.Sync()
	e.slots.recycle(time.Now().Add(time.Hour))
	if err := e.Upsert(testSpec(2, "S", PriceBid, DirGTE, 100)); err != nil {
		t.Fatal(err)
	}
	e.mu.Lock()
	occupant := e.refs[AlertID{2}]
	e.refs[AlertID{1}] = stale // the window, held open
	e.mu.Unlock()
	if entryIdx(occupant.key()) != entryIdx(stale.key()) {
		t.Fatalf("setup failed: occupant on slot %d, wanted recycled %d", entryIdx(occupant.key()), entryIdx(stale.key()))
	}

	if err := e.SetStatus(AlertID{1}, StatusPaused); err != ErrNotFound {
		t.Fatalf("pause through stale ref = %v, want ErrNotFound", err)
	}
	if err := e.Cancel(AlertID{1}); err != ErrInvalidTransition {
		t.Fatalf("cancel through stale ref = %v, want ErrInvalidTransition", err)
	}
	if st, ok := e.Status(AlertID{1}); ok {
		t.Fatalf("Status through stale ref = %v, want not found", st)
	}
	if e.slots.casStatusAny(entryIdx(stale.key()), entryGen(stale.key()), StatusExpired, StatusActive, StatusPaused) {
		t.Fatal("stale-gen CAS transitioned the new occupant")
	}
	if st, ok := e.Status(AlertID{2}); !ok || st != StatusActive {
		t.Fatalf("occupant status = (%v, %v), want (Active, true)", st, ok)
	}
	e.mu.Lock()
	delete(e.refs, AlertID{1})
	e.mu.Unlock()
}

// TestSweepDrainsWholeDueSetInOneCall pins that maxPerSweep bounds the
// scratch buffer, not the sweep: with the old one-chunk-per-tick drain, a
// deadline shared by a million alerts took a hundred reaper ticks to clear.
func TestSweepDrainsWholeDueSetInOneCall(t *testing.T) {
	defer goleak.VerifyNone(t)
	cfg := DefaultConfig()
	cfg.ReaperInterval = time.Hour // the reaper never sweeps on its own
	e := New(cfg)
	const n = 25_000 // two and a half chunks
	exp := time.Now().Add(time.Hour).UnixNano()
	for i := 0; i < n; i++ {
		a := lastSpec(uint32(i+1), "BIG", DirGTE, 100, Dims())
		a.Expires = exp
		if err := e.Upsert(a); err != nil {
			t.Fatal(err)
		}
	}
	waitForExpLen(t, e, n)
	e.Close() // quiesce: the expiry table is reaper-owned while it runs
	e.sweep(exp)
	if left := e.expiry.Len(); left != 0 {
		t.Fatalf("%d registrations left after one sweep, want 0", left)
	}
	if st := e.slots.status(0); st != StatusExpired {
		t.Fatalf("slot 0 status = %v, want StatusExpired", st)
	}
}

// TestFiredSpanRunRemoval pins the flusher's run delete on a span wide
// enough to drop whole tree nodes: exactly the fired entries leave, while
// paused and not-yet-valid targets inside the span, targets beyond it, and
// other dims blocks stay indexed and fire later.
func TestFiredSpanRunRemoval(t *testing.T) {
	for _, width := range []int{0, 2} {
		for _, dir := range []Direction{DirGTE, DirLTE} {
			firedSpanRunRemoval(t, width, dir)
		}
	}
}

func firedSpanRunRemoval(t *testing.T, width int, dir Direction) {
	defer goleak.VerifyNone(t)
	const total, crossed, lateTS = 3000, 2500, 1000
	cfg := DefaultConfig()
	cfg.DimCount = width
	e := New(cfg)
	defer e.Close()
	dims := Dims()
	if width > 0 {
		dims = Dims(3, 4)
	}
	// Alert i sits i steps from the crossing side, so a tick at step
	// crossed-1 crosses the first `crossed` of them in either direction.
	target := func(i int) Price {
		if dir == DirLTE {
			return Price(10_000 - i)
		}
		return Price(10_000 + i)
	}
	held := func(i int) bool { return i%97 == 5 || i%251 == 7 }
	var first, second []uint32
	for i := 0; i < total; i++ {
		a := lastSpec(uint32(i), "R", dir, target(i), dims)
		if i%251 == 7 {
			a.ValidFrom = lateTS
		}
		if err := e.Upsert(a); err != nil {
			t.Fatal(err)
		}
		if i%97 == 5 {
			if err := e.SetStatus(a.ID, StatusPaused); err != nil {
				t.Fatal(err)
			}
		}
		if i < crossed {
			if held(i) {
				second = append(second, uint32(i))
			} else {
				first = append(first, uint32(i))
			}
		}
	}
	others := 0
	if width > 0 { // the neighbouring blocks on both sides, same prices
		for _, d := range [][dimMax]uint16{Dims(3, 3), Dims(3, 5)} {
			for i := 0; i < 200; i++ {
				if err := e.Upsert(lastSpec(uint32(total+others), "R", dir, target(i), d)); err != nil {
					t.Fatal(err)
				}
				others++
			}
		}
	}
	e.Sync()
	indexed := func() int {
		sid, _ := e.syms.Get("R")
		return e.states[sid].snap.Load().trees[treeIndex(PriceLast, dir)].Len()
	}

	wantIDs(t, "span", firedIDs(e, "R", target(crossed-1), 1, dims), first...)
	if n, want := indexed(), total+others-len(first); n != want {
		t.Fatalf("width %d dir %d: %d entries indexed after the span removal, want %d", width, dir, n, want)
	}
	if live := int(e.Stats().Live); live != total+others-len(first) {
		t.Fatalf("width %d dir %d: %d live after the span removal, want %d", width, dir, live, total+others-len(first))
	}

	// What the span held back is still indexed: resumed and valid, it fires.
	for i := 5; i < total; i += 97 {
		if err := e.SetStatus(mkID(uint32(i)), StatusActive); err != nil {
			t.Fatal(err)
		}
	}
	wantIDs(t, "held", firedIDs(e, "R", target(crossed-1), lateTS, dims), second...)
	if n, want := indexed(), total+others-crossed; n != want {
		t.Fatalf("width %d dir %d: %d entries indexed at the end, want %d", width, dir, n, want)
	}
	if d := e.Triggers().Dropped(); d != 0 {
		t.Fatalf("%d triggers dropped; the comparison above is not exhaustive", d)
	}

	// A run that is the whole tree (width 0) empties it in one step; the
	// tree must still index and fire what arrives afterwards.
	if n := len(firedIDs(e, "R", target(total-1), lateTS, dims)); n != total-crossed {
		t.Fatalf("width %d dir %d: the rest fired %d, want %d", width, dir, n, total-crossed)
	}
	if n := indexed(); n != others {
		t.Fatalf("width %d dir %d: %d entries indexed after everything fired, want %d", width, dir, n, others)
	}
	if err := e.Upsert(lastSpec(1<<20, "R", dir, target(0), dims)); err != nil {
		t.Fatal(err)
	}
	e.Sync()
	wantIDs(t, "after emptying", firedIDs(e, "R", target(0), lateTS, dims), 1<<20)
}
