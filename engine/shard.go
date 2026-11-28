package engine

import (
	"math"
	"sync/atomic"

	"github.com/tidwall/btree/v2"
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
// atomic.Pointer. Nothing tears a superseded snapshot down: a scan keeps the
// pointer it loaded and the GC reclaims the snapshot, with the tree nodes
// only it reaches, once the last such scan returns.
type snapshot struct {
	trees [8]btree.Table[entry]
	// blocks holds one edgeSet per dims block that has entries, sorted by
	// dims: a tick whose dims are absent matches nothing and skips all eight
	// trees. Immutable once published; the flusher clones it before changing
	// which blocks or sets it holds. A plain slice because a symbol carries
	// few blocks (one when the engine has no dims) and the lookup runs on
	// every tick.
	blocks []blockEdges
}

func newSnapshot(width uint8) *snapshot {
	s := &snapshot{}
	cmp := makeEntryCompare(width)
	for i := range s.trees {
		s.trees[i] = *btree.NewTableOptions(btree.TableOptions[entry]{Compare: cmp})
	}
	return s
}

// copy returns the next snapshot's starting point: it shares every tree
// header with s, so a tree must be swapped for its btree Clone before the
// first write (applyBatch does, per tree — a batch rarely touches more than
// one of the eight). No copy is ever paired with a btree Release: node
// refcounts only decide "shared, copy before writing", every node a batch
// touches is shared with the published snapshot anyway, and unreachable
// nodes are the GC's.
func (s *snapshot) copy() *snapshot {
	return &snapshot{trees: s.trees, blocks: s.blocks}
}

// edges returns the edge set of the tick's dims block, or nil when no entry
// in this snapshot carries those dims.
func (s *snapshot) edges(dims [dimMax]uint16, width uint8) *edgeSet {
	if i, ok := findBlock(s.blocks, dims, width); ok {
		return s.blocks[i].set
	}
	return nil
}

// symbolState publishes snapshots for one symbol.
type symbolState struct {
	snap atomic.Pointer[snapshot]
}
