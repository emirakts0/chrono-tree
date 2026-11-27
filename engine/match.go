package engine

import "math"

// Tick is a market tick. Present is a bitmask of PriceType bits for the
// quote fields the feed carries; absent fields are not evaluated.
type Tick struct {
	Symbol  string
	Bid     Price
	Ask     Price
	Mid     Price
	Last    Price
	Present uint8
	TS      int64          // unix nanos
	Dims    [dimMax]uint16 // width real values; trailing slots normalized by Match
}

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

// Match evaluates a tick against every indexed alert for its symbol.
// Allocation-free and non-blocking; firing is CAS-gated per alert, tree
// removal is deferred to the flusher.
func (e *Engine) Match(t *Tick) {
	if e.closed.Load() {
		return // engine shut down; trees may be released
	}
	if t.Present == 0 {
		return
	}
	// Trailing dim slots are normalized so zero-value ticks work at any
	// width; a sentinel inside width is a malformed tick — dropped (Match
	// cannot return errors).
	dims, ok := normalizeDims(t.Dims, e.dimWidth)
	if !ok {
		return
	}
	sid, ok := e.syms.Get(t.Symbol)
	if !ok {
		return
	}
	// Defensive: stateFor never interns past MaxSymbols, so an interned sid
	// is always in range.
	if uint64(sid) >= uint64(len(e.states)) {
		return
	}
	st := &e.states[sid]
	// Pin the snapshot against release; a pin that loses the race with
	// retirement retries on the fresh snapshot.
	var snap *snapshot
	for {
		snap = st.snap.Load()
		if snap == nil {
			return
		}
		if snap.pin() {
			break
		}
	}
	defer snap.unpin()
	edges := snap.edges(dims, e.dimWidth)
	if edges == nil {
		return // no alert on this symbol carries the tick's dims
	}
	for pt := PriceType(0); pt < priceTypeCount; pt++ {
		if t.Present&(1<<uint(pt)) == 0 {
			continue
		}
		price := priceOf(t, pt)
		e.scanGTE(sid, snap, edges, pt, dims, price, t.TS)
		e.scanLTE(sid, snap, edges, pt, dims, price, t.TS)
	}
}

// scanGTE fires every live target at or below price: it descends from the
// tick price to the tree's edge, below which everything is already consumed.
// One removal covering the fired span is queued per scan, not per fire.
func (e *Engine) scanGTE(sid SymbolID, snap *snapshot, edges *edgeSet, pt PriceType,
	dims [dimMax]uint16, price Price, ts int64) {
	ti := treeIndex(pt, DirGTE)
	edge := &edges[ti]
	floor := Price(edge.Load())
	if price < floor {
		return
	}
	// The new edge: the lowest live target seen, or just past the tick price
	// when the whole range turned out consumed.
	next := price
	if price < math.MaxInt64 {
		next = price + 1
	}
	var lo entry // fired span: from lo through price hi, in tree order
	var hi Price
	fired := false
	var out [triggerBatch]Trigger // this scan's fires, handed over a batch at a time
	n := 0
	for en := range snap.trees[ti].Descend(entryKeyMax(dims, price)) {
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
// which everything is already consumed.
func (e *Engine) scanLTE(sid SymbolID, snap *snapshot, edges *edgeSet, pt PriceType,
	dims [dimMax]uint16, price Price, ts int64) {
	ti := treeIndex(pt, DirLTE)
	edge := &edges[ti]
	ceil := Price(edge.Load())
	if price > ceil {
		return
	}
	next := price
	if price > math.MinInt64 {
		next = price - 1
	}
	var lo entry
	var hi Price
	fired := false
	var out [triggerBatch]Trigger
	n := 0
	for en := range snap.trees[ti].Ascend(entryKey(dims, price)) {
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
