package engine

import (
	"math"
	"slices"
	"time"

	"github.com/tidwall/btype"
)

// stateFor interns sym and guarantees an initial published snapshot. The
// limit is checked before interning: the Interner never evicts, so a symbol
// interned past MaxSymbols would be memory a rejected upsert leaks forever.
// Callers serialize on e.mu, so the check and the intern cannot be split.
func (e *Engine) stateFor(sym string) (SymbolID, error) {
	if sid, ok := e.syms.Get(sym); ok {
		return sid, nil
	}
	if e.syms.Len() >= uint64(len(e.states)) {
		return 0, ErrSymbolLimit
	}
	sid := e.syms.Intern(sym)
	st := &e.states[sid]
	if st.snap.Load() == nil {
		st.snap.CompareAndSwap(nil, newSnapshot(e.dimWidth))
	}
	return sid, nil
}

// submit queues m for the flusher. It never blocks and never drops; the
// only error is a best-effort ErrClosed.
func (e *Engine) submit(m mutation) error {
	select {
	case <-e.done:
		return ErrClosed
	default:
	}
	e.mutQ.enqueue(m)
	return nil
}

// Sync blocks until every mutation submitted before Sync has been applied.
func (e *Engine) Sync() {
	done := make(chan struct{})
	if err := e.submit(mutation{op: mutSync, done: done}); err != nil {
		return
	}
	<-done
}

// runFlusher is the single writer: it drains the mutation queue in batches,
// applies each batch to COW copies, and republishes per-symbol snapshots.
// mutClose is the shutdown sentinel — everything enqueued before it is
// applied, then the loop exits. The sentinel can land mid-batch via drain,
// so applyBatch detects it too, not just the dequeue-side check.
func (e *Engine) runFlusher() {
	defer e.flushWG.Done()
	batch := make([]mutation, 0, e.cfg.FlushBatch)
	for {
		m := e.mutQ.dequeue() // parks while idle
		if m.op == mutClose {
			e.applyBatch(batch)
			return
		}
		batch = append(batch, m)
		batch = e.mutQ.drain(batch)
		if e.applyBatch(batch) {
			return
		}
		batch = batch[:0]
	}
}

// refClean is one pending refs-map cleanup item: delete e.refs[id] only if
// the ref is still the removed handout (meta packs its slot idx and gen).
type refClean struct {
	id   AlertID
	meta uint64
}

// rangeDeleteMin is the shortest run cut with a range delete. A range delete
// costs two descents and three small allocations whatever its length; below
// four entries, deleting them one by one is as fast or faster.
const rangeDeleteMin = 4

// firedRun is n consecutive tree entries, all fired, starting at first.
type firedRun struct {
	first entry
	n     int
}

// pending is one symbol's copy-on-write state while a batch is applied.
type pending struct {
	st     *symbolState
	next   *snapshot
	owned  uint8            // bit ti: next.trees[ti] is a private COW copy
	blocks bool             // next.blocks is a private clone
	fresh  []*edgeSet       // edge sets created for this batch, not yet published
	lost   [][dimMax]uint16 // dims blocks that lost entries: edge-set prune candidates

	freshBuf [2]*edgeSet // backs fresh: a batch rarely inserts into more blocks
}

// ownBlocks makes next.blocks safe to modify: until then it is the slice
// the old snapshot's readers are searching. The clone leaves room for one
// more block, the common growth.
func (p *pending) ownBlocks() {
	if !p.blocks {
		p.next.blocks = append(make([]blockEdges, 0, len(p.next.blocks)+1), p.next.blocks...)
		p.blocks = true
	}
}

// edgesForInsert returns the edge set of a dims block that is gaining an
// entry. The block's published set stays with the old snapshot's readers
// (see edgeSet); the first insert of a batch swaps in a copy.
func (e *Engine) edgesForInsert(p *pending, dims [dimMax]uint16) *edgeSet {
	i, ok := findBlock(p.next.blocks, dims, e.dimWidth)
	if ok && slices.Contains(p.fresh, p.next.blocks[i].set) {
		return p.next.blocks[i].set
	}
	set := newEdgeSet()
	p.ownBlocks()
	if ok {
		for ti := range set {
			set[ti].Store(p.next.blocks[i].set[ti].Load())
		}
		p.next.blocks[i].set = set
	} else {
		p.next.blocks = slices.Insert(p.next.blocks, i, blockEdges{dims: dims, set: set})
	}
	p.fresh = append(p.fresh, set)
	return set
}

// noteLoss records that a dims block lost entries in this batch.
func (p *pending) noteLoss(dims [dimMax]uint16) {
	if n := len(p.lost); n == 0 || p.lost[n-1] != dims {
		p.lost = append(p.lost, dims)
	}
}

// blockEmpty reports whether no tree of s holds an entry of the dims block.
func (e *Engine) blockEmpty(s *snapshot, dims [dimMax]uint16) bool {
	for ti := range s.trees {
		for en := range s.trees[ti].Ascend(entryKey(dims, math.MinInt64)) {
			if compareDims(en.dims, dims, e.dimWidth) == 0 {
				return false
			}
			break
		}
	}
	return true
}

// applyBatch applies ops grouped by symbol so each symbol is copied once,
// then publishes each symbol's snapshot with one atomic store.
// It reports whether the mutClose sentinel was in the batch: everything
// before it has been applied, and the flusher must exit.
func (e *Engine) applyBatch(batch []mutation) (stop bool) {
	bySym := e.bySym         // cold path; map is fine
	now := time.Now()        // one clock read per batch
	removals := e.refBuf[:0] // flusher-owned scratch; no per-batch alloc
	parked := e.parkBuf[:0]  // slots this batch retired, parked in one go
	var syncs []chan struct{}
	for i := range batch {
		m := &batch[i]
		switch m.op {
		case mutSync:
			syncs = append(syncs, m.done)
			continue
		case mutClose:
			// Shutdown sentinel; everything FIFO-before it has been applied.
			// Detected here as well because drain can pull it mid-batch,
			// where the dequeue-side check never looks.
			stop = true
			continue
		}
		p := bySym[m.sid]
		if p == nil {
			st := &e.states[m.sid]
			p = &pending{st: st, next: st.snap.Load().copy()}
			p.fresh = p.freshBuf[:0]
			bySym[m.sid] = p
		}
		ti := treeIndex(m.e.priceType(), m.e.direction())
		tree := &p.next.trees[ti]
		if p.owned&(1<<ti) == 0 {
			// First write to this tree in the batch: until now next shared
			// the published header, which only readers may use.
			*tree = *p.st.snap.Load().trees[ti].Copy()
			p.owned |= 1 << ti
		}
		switch m.op {
		case mutInsert:
			tree.Insert(m.e)
			// The new target is live: pull the block's edge back over it.
			edge := &e.edgesForInsert(p, m.e.dims)[ti]
			if price := int64(m.e.price); m.e.direction() == DirLTE {
				edge.Store(max(edge.Load(), price))
			} else {
				edge.Store(min(edge.Load(), price))
			}
		case mutRemove:
			if _, ok := tree.Delete(m.e); ok {
				p.noteLoss(m.e.dims)
			}
			// Retire the slot (gen-gated, duplicate removals park at most
			// once); refs/live cleanup is deferred to one locked pass below.
			if e.slots.retireGen(entryIdx(m.e), entryGen(m.e)) {
				parked = append(parked, entryIdx(m.e))
			}
			removals = append(removals, refClean{id: m.e.id, meta: m.e.meta})
		case mutRemoveFired:
			// Only fired entries go: anything else in the span is either
			// live or owned by its own mutRemove. The walk settles each
			// fired entry's slot and ledger; the tree is cut afterwards, a
			// run of consecutive fired entries at a time.
			runs := e.runBuf[:0]
			var head [rangeDeleteMin]entry // the current run's first entries
			n := 0
			closeRun := func() {
				if n >= rangeDeleteMin {
					runs = append(runs, firedRun{first: head[0], n: n})
				} else {
					for i := range n {
						runs = append(runs, firedRun{first: head[i], n: 1})
					}
				}
				n = 0
			}
			end := entryKeyMax(m.e.dims, m.hi)
			for en := range tree.Ascend(m.e) {
				if e.cmp(en, end) > 0 {
					break
				}
				if !e.slots.triggered(entryIdx(en), entryGen(en)) {
					closeRun()
					continue
				}
				if n < len(head) {
					head[n] = en
				}
				n++
				if e.slots.retireGen(entryIdx(en), entryGen(en)) {
					parked = append(parked, entryIdx(en))
				}
				removals = append(removals, refClean{id: en.id, meta: en.meta})
			}
			closeRun()
			for i := range runs {
				// One range delete drops whole nodes without copying them;
				// entry by entry, every leaf of the run is copied first and
				// then emptied (~800x slower on a 100k run).
				if r := &runs[i]; r.n == 1 {
					tree.Delete(r.first)
				} else if at, ok := tree.IndexOf(r.first); ok {
					tree.DeleteRangeAtOptions(at, r.n, btype.DeleteRangeOptions{NoReturn: true})
				}
			}
			if len(runs) > 0 {
				p.noteLoss(m.e.dims)
			}
			e.runBuf = runs
		}
	}
	// One refs pass per batch, not per removal: only a ref that is still the
	// removed handout is deleted — a same-ID upsert may have replaced it.
	e.mu.Lock()
	for _, r := range removals {
		if ref, ok := e.refs[r.id]; ok && ref.meta == r.meta {
			delete(e.refs, r.id)
			e.live--
			// The removed handout is terminal; drop its expiry
			// registration. deregExpiry takes only the expQ mutex, so it
			// is safe under e.mu.
			e.deregExpiry(ref)
		}
	}
	e.mu.Unlock()
	e.refBuf = removals // keep capacity for the next batch
	for _, p := range bySym {
		// A block left without entries drops its edge set, so the table
		// tracks live blocks instead of every dims value ever seen.
		for _, dims := range p.lost {
			if i, ok := findBlock(p.next.blocks, dims, e.dimWidth); ok && e.blockEmpty(p.next, dims) {
				p.ownBlocks()
				p.next.blocks = slices.Delete(p.next.blocks, i, i+1)
			}
		}
		p.st.snap.Store(p.next) // the old snapshot is the GC's once its scans return
	}
	clear(bySym)
	// Parked once the entries are unpublished, under one lock for the batch:
	// a lock per slot was a third of a fired span's removal.
	e.slots.park(parked, now)
	e.parkBuf = parked
	for _, d := range syncs {
		close(d)
	}
	return stop
}

// Upsert inserts a new alert or atomically replaces the one with the same ID.
// Returns ErrClosed, ErrAlertLimit, ErrSymbolLimit, or a validation error.
func (e *Engine) Upsert(a AlertSpec) error {
	if err := a.validate(); err != nil {
		return err
	}
	if e.closed.Load() {
		return ErrClosed
	}
	// Gate, intern, and publish under one critical section so that:
	//   - a rejected upsert leaves no intern trace (the Interner never
	//     evicts): the limit is checked before interning, and no concurrent
	//     upsert can fill the limit in between;
	//   - two concurrent upserts of one new ID cannot both take the
	//     new-alert path — the second sees the first's published ref, so an
	//     ID never has two live, independently firable handouts;
	//   - the new ref is published only after its insert (and, on replace,
	//     the old entry's removal) are queued, so every remover observing
	//     the ref enqueues its removal after the insert: FIFO order keeps
	//     remove-after-insert, and a tree entry can never outlive its slot
	//     and alias a recycled occupant.
	// Replaces skip the limit (they never grow live). The lock order below
	// is e.mu → slots/expQ/mutQ; nothing takes e.mu while holding any of
	// those (the flusher releases mutQ before applyBatch, and the reaper
	// releases e.mu before submit).
	dims, ok := normalizeDims(a.Dims, e.dimWidth)
	if !ok {
		return ErrDims
	}
	e.mu.Lock()
	if _, replacing := e.refs[a.ID]; !replacing && e.live >= e.cfg.MaxAlerts {
		e.mu.Unlock()
		return ErrAlertLimit
	}
	sid, err := e.stateFor(a.Symbol)
	if err != nil {
		e.mu.Unlock()
		return err
	}
	var replace mutation
	hasReplace := false
	if ref, ok := e.refs[a.ID]; ok {
		// Gated replace: queue the old entry's removal only if we win the
		// CAS to CANCELLED. A terminal slot means another path already owns
		// the removal — a second one would retire the slot twice.
		if old := ref.key(); e.slots.casStatusAny(entryIdx(old), entryGen(old), StatusCancelled, StatusActive, StatusPaused) {
			replace = mutation{op: mutRemove, sid: ref.sid, e: old}
			hasReplace = true
		}
		// Either way this goroutine holds the ref, so it owns the expiry
		// dereg — the flusher's pass will miss the replaced ref.
		e.deregExpiry(ref)
		delete(e.refs, a.ID)
		e.live--
	}
	idx, gen := e.slots.alloc()
	e.slots.setStatus(idx, StatusActive)
	ent := entry{
		price:     a.TargetPrice,
		id:        a.ID,
		dims:      dims,
		validFrom: a.ValidFrom,
		expires:   a.Expires,
		meta:      makeEntryMeta(idx, gen, makeFlags(a.PriceType, a.Direction)),
	}
	ref := newRef(sid, ent)
	// Queue order: removal of the old entry lands before the new insert, and
	// both land before the ref is published. On a best-effort ErrClosed the
	// old entry is already terminal and its removal is lost — the Close race
	// accepted by design (see Close).
	if hasReplace {
		if err := e.submit(replace); err != nil {
			e.mu.Unlock()
			return err
		}
	}
	if err := e.submit(mutation{op: mutInsert, sid: sid, e: ent}); err != nil {
		e.mu.Unlock()
		return err
	}
	// Only real deadlines are registered; never-expiring alerts have no
	// expiry-table presence at all.
	if a.Expires != 0 {
		e.submitExpiry(expCmd{x: expEntry{expires: a.Expires, ref: ref}})
	}
	e.refs[a.ID] = ref
	e.live++
	e.mu.Unlock()
	return nil
}

// submitExpiry registers an alert with the reaper's expiry table. Lossless
// like submit: never blocks, never drops; the closed check is best-effort.
func (e *Engine) submitExpiry(c expCmd) {
	select {
	case <-e.done:
		return
	default:
	}
	e.pushExp(c)
}

// deregExpiry queues an exact-key expiry-table delete for a ref being
// dropped. No-op for never-expiring alerts, which are never registered.
func (e *Engine) deregExpiry(ref *alertRef) {
	if ref.expires == 0 {
		return
	}
	e.pushExp(expCmd{dereg: true, x: expEntry{expires: ref.expires, ref: ref}})
}

// pushExp enqueues an expiry command and wakes the reaper with a
// non-blocking token; no wakeup can be lost.
func (e *Engine) pushExp(c expCmd) {
	e.expQ.enqueue(c)
	select {
	case e.expNotify <- struct{}{}:
	default:
	}
}

// removeIfLive CASes the alert's slot from ACTIVE/PAUSED to want and returns
// its removal mutation.
func (e *Engine) removeIfLive(id AlertID, want Status) (mutation, error) {
	e.mu.Lock()
	ref, ok := e.refs[id]
	e.mu.Unlock()
	if !ok {
		return mutation{}, ErrNotFound
	}
	k := ref.key()
	if !e.slots.casStatusAny(entryIdx(k), entryGen(k), want, StatusActive, StatusPaused) {
		return mutation{}, ErrInvalidTransition
	}
	e.deregExpiry(ref)
	return mutation{op: mutRemove, sid: ref.sid, e: k}, nil
}

// Cancel permanently retires an alert.
func (e *Engine) Cancel(id AlertID) error {
	return e.SetStatus(id, StatusCancelled)
}

// Status reports the alert's current lifecycle state. Ledger semantics: an
// Upsert is visible immediately (the ledger is updated synchronously), a
// terminal transition is observable right away via the slot, and the entry
// reports false once the flusher has applied its removal.
func (e *Engine) Status(id AlertID) (Status, bool) {
	e.mu.Lock()
	ref, ok := e.refs[id]
	e.mu.Unlock()
	if !ok {
		return StatusZero, false
	}
	k := ref.key()
	w := e.slots.get(entryIdx(k)).Load()
	if w>>slotGenShift != entryGen(k) {
		return StatusZero, false // removed and its slot re-handed; the ledger is about to follow
	}
	return slotStatus(w), true
}

// SetStatus transitions an alert between ACTIVE and PAUSED, or cancels it.
// Same-state transitions are idempotent; terminal states reject everything.
func (e *Engine) SetStatus(id AlertID, target Status) error {
	switch target {
	case StatusActive, StatusPaused, StatusCancelled:
	default:
		return ErrInvalidStatus
	}
	if target == StatusCancelled {
		m, err := e.removeIfLive(id, StatusCancelled)
		if err != nil {
			return err
		}
		return e.submit(m)
	}
	e.mu.Lock()
	ref, ok := e.refs[id]
	e.mu.Unlock()
	if !ok {
		return ErrNotFound
	}
	from, to := StatusActive, StatusPaused
	if target == StatusActive {
		from, to = StatusPaused, StatusActive
	}
	k := ref.key()
	s := e.slots.get(entryIdx(k))
	for {
		w := s.Load()
		if w>>slotGenShift != entryGen(k) {
			return ErrNotFound // removed and its slot re-handed; never touch the new occupant
		}
		switch slotStatus(w) {
		case from:
			if s.CompareAndSwap(w, w&^0xff|uint32(to)) {
				return nil
			}
		case to:
			return nil // already there; idempotent
		default:
			return ErrInvalidTransition
		}
	}
}
