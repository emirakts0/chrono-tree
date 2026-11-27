package engine

import (
	"math"
	"runtime"
	"sync/atomic"

	"github.com/tidwall/btype"
)

// treeIndex addresses the per-(priceType, direction) trees of a snapshot, so
// a scan touches exactly one tree.
func treeIndex(pt PriceType, dir Direction) int {
	return int(pt)<<1 | int(dir)
}

// edgeSet marks, per tree of one dims block, where the still-live targets
// begin on the side ticks cross from: a GTE tree holds only terminal entries
// below its edge, an LTE tree only above. Terminal is permanent, so a scan
// may move an edge inward past everything it saw consumed, and later ticks
// skip alerts that fired but still await the flusher — without the edge
// every tick re-walks that backlog.
//
// A set is shared by consecutive snapshots as long as the block only loses
// entries (a removed entry was terminal, so every claim still holds). An
// insert gets the block a fresh set in the new snapshot: readers of the old
// one never saw the new entry and must not vouch for it.
type edgeSet [8]atomic.Int64

func newEdgeSet() *edgeSet {
	set := new(edgeSet)
	for ti := range set {
		if Direction(ti&1) == DirLTE {
			set[ti].Store(math.MaxInt64)
		} else {
			set[ti].Store(math.MinInt64)
		}
	}
	return set
}

// raise moves a GTE edge up to v; lower moves an LTE edge down to v.
func raise(edge *atomic.Int64, v int64) {
	for {
		cur := edge.Load()
		if v <= cur || edge.CompareAndSwap(cur, v) {
			return
		}
	}
}

func lower(edge *atomic.Int64, v int64) {
	for {
		cur := edge.Load()
		if v >= cur || edge.CompareAndSwap(cur, v) {
			return
		}
	}
}

// blockEdges keys an edgeSet by dims block.
type blockEdges struct {
	dims [dimMax]uint16
	set  *edgeSet
}

// compareDims orders two dim vectors within the engine width.
func compareDims(a, b [dimMax]uint16, width uint8) int {
	for i := 0; i < int(width); i++ {
		if a[i] != b[i] {
			if a[i] < b[i] {
				return -1
			}
			return 1
		}
	}
	return 0
}

// findBlock binary-searches blocks (sorted by dims) and returns the block's
// index, or the index it would be inserted at.
func findBlock(blocks []blockEdges, dims [dimMax]uint16, width uint8) (int, bool) {
	lo, hi := 0, len(blocks)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		switch c := compareDims(blocks[mid].dims, dims, width); {
		case c < 0:
			lo = mid + 1
		case c > 0:
			hi = mid
		default:
			return mid, true
		}
	}
	return lo, false
}

// snapshot is an immutable view of one symbol's alert trees, published via
// atomic.Pointer. Readers pin/unpin an atomic count; the flusher defers
// release (btype Release clears table headers in place) until readers drain.
type snapshot struct {
	trees [8]btype.Table[entry]
	// blocks holds one edgeSet per dims block that has entries, sorted by
	// dims: a tick whose dims are absent matches nothing and skips all eight
	// trees. Immutable once published; the flusher clones it before changing
	// which blocks or sets it holds. A plain slice because a symbol carries
	// few blocks (one when the engine has no dims) and the lookup runs on
	// every tick.
	blocks  []blockEdges
	readers atomic.Int32 // in-flight Match scans; gates release
	retired atomic.Bool  // set by the flusher before a replacement publishes
}

func newSnapshot(width uint8) *snapshot {
	s := &snapshot{}
	cmp := makeEntryCompare(width)
	for i := range s.trees {
		s.trees[i] = *btype.NewTableOptions(btype.TableOptions[entry]{Compare: cmp})
	}
	return s
}

// copy returns a private COW clone, safe to mutate before republishing.
func (s *snapshot) copy() *snapshot {
	n := &snapshot{}
	for i := range s.trees {
		n.trees[i] = *s.trees[i].Copy()
	}
	n.blocks = s.blocks
	return n
}

func (s *snapshot) release() {
	for i := range s.trees {
		s.trees[i].Release()
	}
}

// edges returns the edge set of the tick's dims block, or nil when no entry
// in this snapshot carries those dims.
func (s *snapshot) edges(dims [dimMax]uint16, width uint8) *edgeSet {
	if i, ok := findBlock(s.blocks, dims, width); ok {
		return s.blocks[i].set
	}
	return nil
}

// pin registers an in-flight scan so release cannot overlap it. The
// increment-then-recheck pairs with retireRelease's mark-then-check: a
// reader whose increment the flusher misses is guaranteed to observe retired
// and back off.
func (s *snapshot) pin() bool {
	s.readers.Add(1)
	if s.retired.Load() {
		s.readers.Add(-1)
		return false
	}
	return true
}

func (s *snapshot) unpin() { s.readers.Add(-1) }

// shutdownRelease marks the snapshot retired, spins until every reader has
// unpinned, then releases the trees. Close's synchronous variant of
// retireRelease.
func (s *snapshot) shutdownRelease() {
	s.retired.Store(true)
	for s.readers.Load() != 0 {
		runtime.Gosched()
	}
	s.release()
}

// retireRelease marks the snapshot retired and releases its trees once no
// reader remains. Returns false when readers are still pinned; the caller
// parks the snapshot for a later re-check. Flusher-owned.
func (s *snapshot) retireRelease() bool {
	s.retired.Store(true)
	if s.readers.Load() != 0 {
		return false
	}
	s.release()
	return true
}

// symbolState publishes snapshots for one symbol.
type symbolState struct {
	snap atomic.Pointer[snapshot]
}
