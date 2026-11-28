package engine

import "math"

// Tick is a market tick for the symbol passed to Match. Present is a bitmask
// of PriceType bits for the quote fields the feed carries; absent fields are
// not evaluated.
type Tick struct {
	Bid     Price
	Ask     Price
	Mid     Price
	Last    Price
	Present uint8
	TS      int64          // unix nanos
	Dims    [dimMax]uint16 // width real values; trailing slots normalized by Match
}

// noDims is every tick's dims on an engine without match dims.
var noDims = Dims()

// TickAllPresent returns a Present mask covering all four price types.
func TickAllPresent() uint8 { return 1<<priceTypeCount - 1 }

func priceOf(t *Tick, pt PriceType) Price {
	switch pt {
	case PriceBid:
		return t.Bid
	case PriceAsk:
		return t.Ask
	case PriceMid:
		return t.Mid
	default:
		return t.Last
	}
}

// Symbol resolves a symbol to the id Match takes: a feed resolves once and
// ticks by id, so no tick pays for a string hash. ok is false until the first
// alert on the symbol is upserted; ids are stable for the engine's life.
func (e *Engine) Symbol(sym string) (SymbolID, bool) { return e.syms.Get(sym) }

// Match evaluates a tick against every indexed alert of symbol sid.
// Allocation-free and non-blocking; firing is CAS-gated per alert, tree
// removal is deferred to the flusher.
func (e *Engine) Match(sid SymbolID, t *Tick) {
	if e.closed.Load() {
		return // engine shut down; snapshots are dropped
	}
	if t.Present == 0 {
		return
	}
	// Trailing dim slots are normalized so zero-value ticks work at any
	// width; a sentinel inside width is a malformed tick — dropped (Match
	// cannot return errors).
	dims := noDims
	if e.dimWidth != 0 {
		var ok bool
		if dims, ok = normalizeDims(t.Dims, e.dimWidth); !ok {
			return
		}
	}
	// A sid never handed out by this engine has no state.
	if uint64(sid) >= uint64(len(e.states)) {
		return
	}
	snap := e.states[sid].snap.Load()
	if snap == nil {
		return
	}
	edges := snap.edges(dims, e.dimWidth)
	if edges == nil {
		return // no alert on this symbol carries the tick's dims
	}
	for pt := PriceType(0); pt < priceTypeCount; pt++ {
		if t.Present&(1<<uint(pt)) == 0 {
			continue
		}
		// Most ticks cross neither edge: test here and skip both calls.
		price := priceOf(t, pt)
		if price >= Price(edges[treeIndex(pt, DirGTE)].Load()) {
			e.scanGTE(sid, snap, edges, pt, dims, price, t.TS)
		}
		if price <= Price(edges[treeIndex(pt, DirLTE)].Load()) {
			e.scanLTE(sid, snap, edges, pt, dims, price, t.TS)
		}
	}
}

// scanGTE fires every live target at or below price: it descends from the
// tick price to the tree's edge, below which everything is already consumed.
// The new edge is the first target the tick did not reach, or the lowest one
// the scan left live, so later ticks scan only once the price gets there.
// One removal covering the fired span is queued per scan, not per fire.
//
// The walk runs from the tick's own price towards the edge, not the other
// way: concurrent scans of one tree then start apart and mostly read each
// other's fires. Started together at the edge they would contend for every
// slot in turn (+40% ns/tick on a hot symbol at 12 feeds).
func (e *Engine) scanGTE(sid SymbolID, snap *snapshot, edges *edgeSet, pt PriceType,
	dims [dimMax]uint16, price Price, ts int64) {
	ti := treeIndex(pt, DirGTE)
	edge := &edges[ti]
	floor := Price(edge.Load())
	if price < floor {
		return
	}
	tree := &snap.trees[ti]
	top := entryKeyMax(dims, price) // sorts after every entry at price
	// One keyed descent finds where the tick's price falls; the entry past
	// it and the walk back from it then go by position, which costs no
	// comparisons.
	at, found := tree.IndexOf(top)
	if found {
		at++ // unreachable for a real id, but never skip an entry
	}
	next := Price(math.MaxInt64) // the block holds nothing past the tick
	if en, ok := tree.LookupAt(at); ok && (e.dimWidth == 0 || en.dims == dims) {
		next = en.price
	}
	var lo entry // fired span: from lo through price hi, in tree order
	var hi Price
	fired := false
	var out [triggerBatch]Trigger // this scan's fires, handed over a batch at a time
	n := 0
	for en := range tree.DescendAt(at - 1) {
		if en.price < floor || (e.dimWidth > 0 && en.dims != dims) {
			break
		}
		switch e.fire(&en, ts) {
		case fireHit:
			if !fired {
				hi, fired = en.price, true
			}
			lo = en
			out[n] = Trigger{ID: en.id, Price: price, TS: ts}
			if n++; n == len(out) {
				e.triggers.pushBatch(out[:])
				n = 0
			}
		case fireLive:
			next = en.price
		}
	}
	raise(edge, int64(next))
	if n > 0 {
		e.triggers.pushBatch(out[:n])
	}
	if fired {
		e.mutQ.enqueue(mutation{op: mutRemoveFired, sid: sid, e: lo, hi: hi})
	}
}

// scanLTE mirrors scanGTE: it ascends from the tick price to the edge, above
// which everything is already consumed, and the new edge is the first target
// below the tick.
func (e *Engine) scanLTE(sid SymbolID, snap *snapshot, edges *edgeSet, pt PriceType,
	dims [dimMax]uint16, price Price, ts int64) {
	ti := treeIndex(pt, DirLTE)
	edge := &edges[ti]
	ceil := Price(edge.Load())
	if price > ceil {
		return
	}
	tree := &snap.trees[ti]
	bottom := entryKey(dims, price) // sorts before every entry at price
	at, _ := tree.IndexOf(bottom)
	next := Price(math.MinInt64)
	if en, ok := tree.LookupAt(at - 1); ok && (e.dimWidth == 0 || en.dims == dims) {
		next = en.price
	}
	var lo entry
	var hi Price
	fired := false
	var out [triggerBatch]Trigger
	n := 0
	for en := range tree.AscendAt(at) {
		if en.price > ceil || (e.dimWidth > 0 && en.dims != dims) {
			break
		}
		switch e.fire(&en, ts) {
		case fireHit:
			if !fired {
				lo, fired = en, true
			}
			hi = en.price
			out[n] = Trigger{ID: en.id, Price: price, TS: ts}
			if n++; n == len(out) {
				e.triggers.pushBatch(out[:])
				n = 0
			}
		case fireLive:
			next = en.price
		}
	}
	lower(edge, int64(next))
	if n > 0 {
		e.triggers.pushBatch(out[:n])
	}
	if fired {
		e.mutQ.enqueue(mutation{op: mutRemoveFired, sid: sid, e: lo, hi: hi})
	}
}

// fireResult is what one candidate turned out to be. fireDead is permanent
// for a handout, which is what lets a scan move the tree's edge past it.
type fireResult uint8

const (
	fireDead fireResult = iota // terminal, or its slot serves a newer handout
	fireLive                   // paused or outside its validity window: may fire on a later tick
	fireHit                    // this call won ACTIVE→TRIGGERED
)

// triggerBatch is how many fires a scan collects before handing them to the
// trigger queue: one shared write per batch instead of per fire. Small enough
// that the buffer costs a non-firing scan nothing measurable.
const triggerBatch = 16

// fire performs the exactly-once transition for one candidate entry: lazy
// validity window, CAS ACTIVE→TRIGGERED. The winner's scan dispatches the
// trigger and queues the tree removal.
func (e *Engine) fire(en *entry, ts int64) fireResult {
	if ts < en.validFrom {
		return fireLive
	}
	if en.expires != 0 && ts >= en.expires {
		return fireLive // ticks are not ordered by TS; the reaper retires it
	}
	s := e.slots.get(entryIdx(*en))
	for {
		cur := s.Load()
		if cur>>slotGenShift != entryGen(*en) {
			// The slot was retired, recycled, and re-handed since this
			// entry was published: it now serves a newer handout, and
			// firing here would adopt that occupant.
			return fireDead
		}
		switch slotStatus(cur) {
		case StatusActive:
		case StatusPaused:
			return fireLive
		default:
			return fireDead // already fired, cancelled, or expired
		}
		// Full-word CAS preserves the generation checked above.
		if s.CompareAndSwap(cur, cur&^0xff|uint32(StatusTriggered)) {
			break
		}
	}
	return fireHit
}
