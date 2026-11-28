package engine

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tidwall/btree/v2"
)

// Sentinel errors returned by the control plane.
var (
	ErrClosed            = errors.New("chrono-tree: engine closed")
	ErrNotFound          = errors.New("chrono-tree: alert not found")
	ErrInvalidStatus     = errors.New("chrono-tree: invalid status value")
	ErrInvalidTransition = errors.New("chrono-tree: invalid status transition")
	ErrSymbolLimit       = errors.New("chrono-tree: symbol limit exceeded")
	ErrAlertLimit        = errors.New("chrono-tree: max alerts exceeded")
	ErrDims              = errors.New("chrono-tree: sentinel dim value inside configured width")
)

// Config bounds all preallocated structures.
type Config struct {
	MaxSymbols       uint32        // fixed symbolState array size
	MaxAlerts        uint64        // live alert cap
	FlushBatch       int           // max ops applied per flush cycle
	TriggerQueueSize int           // trigger queue capacity
	ReaperInterval   time.Duration // expiry sweep + slot recycle period
	DimCount         int           // number of positional match dims; max 8
}

func DefaultConfig() Config {
	return Config{
		MaxSymbols:       1 << 16,
		MaxAlerts:        10_000_000,
		FlushBatch:       256,
		TriggerQueueSize: 1 << 16,
		ReaperInterval:   time.Second,
	}
}

// AlertSpec is the validated control-plane input for Upsert.
type AlertSpec struct {
	ID          AlertID
	Symbol      string
	PriceType   PriceType
	Direction   Direction
	TargetPrice Price          // base units
	ValidFrom   int64          // unix nanos
	Expires     int64          // unix nanos; 0 = never
	Dims        [dimMax]uint16 // width real values; trailing slots normalized
}

func (a *AlertSpec) validate() error {
	if a.ID == (AlertID{}) {
		return errors.New("chrono-tree: alert id is zero")
	}
	if a.Symbol == "" {
		return errors.New("chrono-tree: symbol is empty")
	}
	if a.PriceType >= priceTypeCount {
		return errors.New("chrono-tree: invalid price type")
	}
	if a.Direction > DirLTE {
		return errors.New("chrono-tree: invalid direction")
	}
	if a.Expires != 0 && a.Expires <= a.ValidFrom {
		return errors.New("chrono-tree: expires at or before valid-from")
	}
	return nil
}

// Stats is a point-in-time observability snapshot; fields are read
// independently, not as one consistent view.
type Stats struct {
	Live            uint64 // live alerts (ledger count)
	Symbols         uint64 // distinct symbols interned since New; never evicted
	MutQDepth       int    // mutations waiting for the flusher
	ExpiryLen       int64  // expiry-table registrations (reaper-written gauge)
	DroppedTriggers uint64
}

// alertRef locates an alert's tree entry for control-plane ops: the entry's
// key and deadline, not a second copy of the record (64 bytes, where the
// record plus its symbol would round up to 80).
// Immutable after publish: created once at upsert, never field-mutated; the
// e.refs map slot may be replaced or deleted, but old pointers stay valid —
// the reaper's expiry table borrows them, so mutation would race sweeps.
type alertRef struct {
	sid     SymbolID
	dims    [dimMax]uint16
	price   Price
	id      AlertID
	expires int64
	meta    uint64 // the entry's meta: slot idx, gen, flags
}

func newRef(sid SymbolID, en entry) *alertRef {
	return &alertRef{sid: sid, dims: en.dims, price: en.price, id: en.id, expires: en.expires, meta: en.meta}
}

// key rebuilds the entry as the trees order it — everything a removal needs.
// validFrom is not part of the order and stays zero.
func (r *alertRef) key() entry {
	return entry{price: r.price, id: r.id, dims: r.dims, expires: r.expires, meta: r.meta}
}

// mutation is a queued index change, applied by the flusher.
type mutation struct {
	op   mutOp
	sid  SymbolID
	e    entry
	hi   Price         // for mutRemoveFired: the span's top price (e is its first entry)
	done chan struct{} // for mutSync: closed once applied
}

type mutOp uint8

const (
	mutInsert mutOp = iota
	mutRemove
	// mutRemoveFired removes every fired entry from e through price hi: a
	// scan queues one of these instead of a mutRemove per fire.
	mutRemoveFired
	mutSync
	mutClose // sentinel: Close enqueues it; the flusher drains to it and exits
)

// expEntry registers an expiring alert with the reaper's expiry table. ref
// borrows the immutable alertRef published in e.refs; liveness at sweep time
// is checked by pointer identity against that map, so no slot index or
// generation is carried here. Never-expiring alerts are not registered.
type expEntry struct {
	expires int64
	ref     *alertRef
}

// expCmd is one expiry-table command for the reaper: a registration insert
// or an exact-key delete. Keys are unique per handout, so ordering between
// commands for different refs never matters.
type expCmd struct {
	dereg bool
	x     expEntry
}

// Engine is the alert evaluation engine. Zero network, zero I/O.
type Engine struct {
	cfg      Config
	dimWidth uint8 // match dim count; fixed for the engine's lifetime
	syms     *Interner
	states   []symbolState // fixed len MaxSymbols, indexed by SymbolID
	slots    *slotArena

	mutQ      *chunkQueue[mutation]
	expQ      *chunkQueue[expCmd] // lossless register/dereg command queue
	expNotify chan struct{}       // cap 1: non-blocking reaper wakeup token
	expBuf    []expCmd            // reaper-owned drain scratch
	dueBuf    []expEntry          // reaper-owned sweep scratch
	expLen    atomic.Int64        // reaper-written gauge of expiry.Len(); race-free test/diag view
	triggers  *TriggerQueue
	expiry    btree.Table[expEntry] // owned by the reaper only
	refBuf    []refClean            // flusher-owned: per-batch refs-cleanup scratch
	parkBuf   []uint32              // flusher-owned: slots retired by the batch
	runBuf    []firedRun            // flusher-owned: one fired span's runs
	bySym     map[SymbolID]*pending // flusher-owned: per-batch COW state
	cmp       func(a, b entry) int  // the trees' comparator

	mu   sync.Mutex // guards refs, live
	refs map[AlertID]*alertRef
	live uint64

	done    chan struct{}
	flushWG sync.WaitGroup
	reapWG  sync.WaitGroup
	closed  atomic.Bool
}

func New(cfg Config) *Engine {
	if cfg.DimCount < 0 || cfg.DimCount > dimMax {
		panic(fmt.Sprintf("chrono-tree: at most %d dims, got %d", dimMax, cfg.DimCount))
	}
	if cfg.ReaperInterval <= 0 {
		panic("chrono-tree: ReaperInterval must be positive")
	}
	if cfg.FlushBatch < 1 {
		panic("chrono-tree: FlushBatch must be positive")
	}
	e := &Engine{
		cfg:       cfg,
		dimWidth:  uint8(cfg.DimCount),
		syms:      NewInterner(),
		states:    make([]symbolState, cfg.MaxSymbols),
		slots:     newSlotArena(),
		mutQ:      newChunkQueue[mutation](mutQueueChunk),
		expQ:      newChunkQueue[expCmd](expChunk),
		expNotify: make(chan struct{}, 1),
		expBuf:    make([]expCmd, 0, expChunk),
		dueBuf:    make([]expEntry, 0, 1024), // grows to sweep high-water, ≤ maxPerSweep
		triggers:  NewTriggerQueue(cfg.TriggerQueueSize),
		refs:      make(map[AlertID]*alertRef),
		bySym:     make(map[SymbolID]*pending),
		cmp:       makeEntryCompare(uint8(cfg.DimCount)),
		done:      make(chan struct{}),
	}
	e.flushWG.Add(1)
	go e.runFlusher()
	e.reapWG.Add(1)
	go e.runReaper()
	return e
}

// Close stops the flusher and reaper and drops every snapshot. Idempotent
// and never waits on Match: a scan still running keeps the snapshot it
// loaded. Callers must stop submitting before Close; a residual race window
// is accepted by design.
func (e *Engine) Close() {
	if !e.closed.CompareAndSwap(false, true) {
		return
	}
	close(e.done)
	e.mutQ.enqueue(mutation{op: mutClose}) // flusher drains to this, then exits
	e.flushWG.Wait()
	e.reapWG.Wait()
	for i := range e.states {
		e.states[i].snap.Store(nil)
	}
}

// Triggers exposes the trigger ring for downstream consumption.
func (e *Engine) Triggers() *TriggerQueue { return e.triggers }

// Stats reports live alerts and queue/table gauges for observability.
func (e *Engine) Stats() Stats {
	e.mu.Lock()
	live := e.live
	e.mu.Unlock()
	return Stats{
		Live:            live,
		Symbols:         e.syms.Len(),
		MutQDepth:       e.mutQ.pending(),
		ExpiryLen:       e.expLen.Load(),
		DroppedTriggers: e.triggers.Dropped(),
	}
}
