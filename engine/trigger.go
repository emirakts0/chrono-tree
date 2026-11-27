package engine

import (
	"math/bits"
	"runtime"
	"sync/atomic"
)

// Trigger is the dispatch payload emitted when an alert fires: 32 bytes.
type Trigger struct {
	ID    AlertID
	Price Price // fired price in base units
	TS    int64
}

// TriggerQueue is the outbound delivery queue: a bounded lock-free ring with
// drop-and-count overflow. Producers are the Match hot path, so pushes never
// block, allocate, or take a lock; a slow consumer degrades to counted
// drops, never to backpressure into matching. Consumers poll via
// Pop/PopBatch and park on Ready() in between. Exactly-once firing is
// guaranteed by the per-alert slot CAS that gates every push, not by the
// queue.
//
// The ring is Vyukov's bounded MPMC queue with one change: a scan claims
// room for a whole batch of fires with a single CAS (pushBatch). One shared
// write per fire — a channel send, a mutex, or the plain ring's tail CAS —
// has every firing goroutine queue up on one cache line, and a burst then
// runs no faster on twelve cores than on one.
type TriggerQueue struct {
	slots   []triggerSlot // power-of-two ring, at least limit cells
	mask    uint64
	limit   uint64        // capacity: most triggers queued at once
	ready   chan struct{} // one wake-up token; see Ready
	_       [16]byte      // tail and head each get their own cache line
	tail    atomic.Uint64 // next position to push; producers claim from here
	_       [56]byte
	head    atomic.Uint64 // next position to pop; consumers claim from here
	_       [56]byte
	dropped atomic.Uint64
}

// triggerSlot is one ring cell. seq says whose turn the cell is: equal to a
// position p, it is free for the push at p; p+1, it holds the trigger for
// the pop at p.
type triggerSlot struct {
	seq atomic.Uint64
	t   Trigger
}

// NewTriggerQueue builds a queue holding up to capacity undelivered
// triggers.
func NewTriggerQueue(capacity int) *TriggerQueue {
	if capacity < 1 {
		capacity = 1
	}
	n := uint64(1) << bits.Len64(uint64(capacity-1))
	q := &TriggerQueue{slots: make([]triggerSlot, n), mask: n - 1, limit: uint64(capacity),
		ready: make(chan struct{}, 1)}
	for i := range q.slots {
		q.slots[i].seq.Store(uint64(i))
	}
	return q
}

// Ready returns a channel that delivers a token after triggers are pushed,
// for consumers that block: receive from it (in a select with your own
// shutdown signal), then drain with Pop or PopBatch until empty. One token
// stands for any number of pushes and may also arrive for triggers already
// drained. The channel is never closed.
func (q *TriggerQueue) Ready() <-chan struct{} { return q.ready }

// pushBatch offers ts in order and returns how many fit; the rest are
// dropped and counted.
func (q *TriggerQueue) pushBatch(ts []Trigger) int {
	var pos uint64
	k := 0
	for {
		pos = q.tail.Load()
		// Every position below head+limit had its previous lap claimed by a
		// pop, so the cells claimed here are free, or about to be. If head
		// has passed pos the room computed is nonsense, but then tail has
		// passed it too and the CAS fails.
		room := q.limit - (pos - q.head.Load())
		if k = min(len(ts), int(room)); k == 0 || q.tail.CompareAndSwap(pos, pos+uint64(k)) {
			break
		}
	}
	for i := range k {
		p := pos + uint64(i)
		s := &q.slots[p&q.mask]
		for s.seq.Load() != p {
			runtime.Gosched() // the pop one lap back is still copying its trigger out
		}
		s.t = ts[i]
		s.seq.Store(p + 1)
	}
	if k < len(ts) {
		q.dropped.Add(uint64(len(ts) - k))
	}
	if k > 0 {
		// A send that finds the token already there returns without taking
		// the channel lock, so only a push after the consumer went idle pays
		// for the wake-up.
		select {
		case q.ready <- struct{}{}:
		default:
		}
	}
	return k
}

// TryPush offers t without blocking; false (and a counted drop) when full.
func (q *TriggerQueue) TryPush(t Trigger) bool {
	return q.pushBatch([]Trigger{t}) == 1
}

// Pop removes one trigger without blocking; ok is false when empty.
func (q *TriggerQueue) Pop() (Trigger, bool) {
	var t [1]Trigger
	ok := q.PopBatch(t[:]) == 1
	return t[0], ok
}

// PopBatch drains up to len(dst) triggers into dst, returning the count. A
// trigger whose push has claimed its cell but not yet written it, and every
// trigger behind it, is not visible yet; with several consumers, one that
// loses a race for the head may also come back empty-handed.
func (q *TriggerQueue) PopBatch(dst []Trigger) int {
	for {
		pos := q.head.Load()
		n := 0
		for n < len(dst) && q.slots[(pos+uint64(n))&q.mask].seq.Load() == pos+uint64(n)+1 {
			n++
		}
		if n == 0 {
			return 0
		}
		// Written cells stay written until a pop claims them, and claiming
		// is this CAS: winning it from pos makes all n ours.
		if !q.head.CompareAndSwap(pos, pos+uint64(n)) {
			continue
		}
		for i := range n {
			p := pos + uint64(i)
			s := &q.slots[p&q.mask]
			dst[i] = s.t
			s.seq.Store(p + q.mask + 1) // free for the push one lap on
		}
		return n
	}
}

// Dropped reports triggers rejected because the queue was full.
func (q *TriggerQueue) Dropped() uint64 { return q.dropped.Load() }

// Len reports the number of queued triggers (advisory).
func (q *TriggerQueue) Len() int {
	// head is read first: it only grows, so a stale value can overcount but
	// never go negative.
	head := q.head.Load()
	return int(q.tail.Load() - head)
}
