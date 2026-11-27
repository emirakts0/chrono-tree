package engine

import (
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/tidwall/btype"
)

type confItem struct {
	price float64
	id    uint32
}

func confCompare(a, b confItem) int {
	if a.price < b.price {
		return -1
	}
	if a.price > b.price {
		return 1
	}
	switch {
	case a.id < b.id:
		return -1
	case a.id > b.id:
		return 1
	}
	return 0
}

func newConfTable() *btype.Table[confItem] {
	return btype.NewTableOptions(btype.TableOptions[confItem]{Compare: confCompare})
}

func TestBtypeConformance(t *testing.T) {
	tbl := newConfTable()
	items := []confItem{{10, 1}, {5, 2}, {20, 3}, {10, 0}, {20, 4}}
	for _, it := range items {
		tbl.Insert(it)
	}
	if got := tbl.Len(); got != 5 {
		t.Fatalf("Len = %d, want 5", got)
	}

	// Ascend(key): items >= key, ascending.
	var got []float64
	for it := range tbl.Ascend(confItem{price: 10}) {
		got = append(got, it.price)
	}
	if !slices.Equal(got, []float64{10, 10, 20, 20}) {
		t.Fatalf("Ascend(10) = %v, want [10 10 20 20]", got)
	}

	// Descend(key): items <= key under the FULL compare (price then id),
	// descending. A price-only pivot (id 0) stops at the first id at the
	// boundary price, so same-price items with a larger id are excluded.
	got = got[:0]
	for it := range tbl.Descend(confItem{price: 10}) {
		got = append(got, it.price)
	}
	if !slices.Equal(got, []float64{10, 5}) {
		t.Fatalf("Descend({10,0}) = %v, want [10 5]", got)
	}

	// A max-id probe includes every item at the boundary price: this is the
	// pivot form the engine's GTE scan must use.
	got = got[:0]
	for it := range tbl.Descend(confItem{price: 10, id: math.MaxUint32}) {
		got = append(got, it.price)
	}
	if !slices.Equal(got, []float64{10, 10, 5}) {
		t.Fatalf("Descend({10,max}) = %v, want [10 10 5]", got)
	}

	// Delete removes exactly one item (tie-break by id).
	tbl.Delete(confItem{10, 1})
	if got := tbl.Len(); got != 4 {
		t.Fatalf("Len after delete = %d, want 4", got)
	}

	// Copy is COW: mutating the copy must not affect the original.
	cp := newConfTable()
	*cp = *tbl.Copy()
	cp.Insert(confItem{99, 9})
	if tbl.Len() != 4 || cp.Len() != 5 {
		t.Fatalf("COW isolation broken: orig=%d copy=%d, want 4 and 5", tbl.Len(), cp.Len())
	}
	tbl.Release()
	cp.Release()
}

// TestBtypeDeleteRangeConformance pins what the flusher's run delete relies
// on: IndexOf + DeleteRangeAt on a COW copy removes exactly count items from
// that position, leaves the tree searchable by key and by index, and never
// touches the tree it was copied from. Sizes reach three levels of fanout 64.
func TestBtypeDeleteRangeConformance(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	for _, size := range []int{1, 2, 63, 64, 200, 5000, 300_000} {
		orig := newConfTable()
		ref := make([]confItem, size)
		for i := range ref {
			ref[i] = confItem{price: float64(i / 3), id: uint32(i)}
		}
		for _, i := range rng.Perm(size) {
			orig.Insert(ref[i])
		}
		rounds := 200
		if size > 5000 {
			rounds = 12
		}
		for r := 0; r < rounds; r++ {
			cp := newConfTable()
			*cp = *orig.Copy()
			want := slices.Clone(ref)
			// Several cuts on one copy: later ones run on already-rebalanced
			// nodes, as a batch with more than one span does.
			for cut := 0; cut < 3 && len(want) > 0; cut++ {
				at := rng.Intn(len(want))
				n := 1 + rng.Intn(len(want)-at)
				if rng.Intn(2) == 0 {
					n = 1 + rng.Intn(min(len(want)-at, 200))
				}
				idx, ok := cp.IndexOf(want[at])
				if !ok || idx != at {
					t.Fatalf("size %d: IndexOf = %d,%v, want %d", size, idx, ok, at)
				}
				cp.DeleteRangeAtOptions(idx, n, btype.DeleteRangeOptions{NoReturn: true})
				want = slices.Delete(want, at, at+n)
				if cp.Len() != len(want) {
					t.Fatalf("size %d: Len = %d after cutting %d at %d, want %d", size, cp.Len(), n, at, len(want))
				}
			}
			if got := slices.Collect(cp.All()); !slices.Equal(got, want) {
				t.Fatalf("size %d round %d: contents diverge after range deletes (%d items, want %d)",
					size, r, len(got), len(want))
			}
			// Branch counts and separators survived: index and key lookups
			// agree with the reference, and the tree still takes writes.
			for probe := 0; probe < 50 && len(want) > 0; probe++ {
				i := rng.Intn(len(want))
				if idx, ok := cp.IndexOf(want[i]); !ok || idx != i {
					t.Fatalf("size %d: IndexOf(%v) = %d,%v after cut, want %d", size, want[i], idx, ok, i)
				}
				if it, ok := cp.GetAt(i); !ok || it != want[i] {
					t.Fatalf("size %d: GetAt(%d) = %v,%v, want %v", size, i, it, ok, want[i])
				}
			}
			cp.Insert(confItem{price: -1})
			if first, _ := cp.Front(); first.price != -1 {
				t.Fatalf("size %d: tree rejects writes after range delete", size)
			}
		}
		if got := slices.Collect(orig.All()); !slices.Equal(got, ref) {
			t.Fatalf("size %d: range deletes on copies changed the original", size)
		}
	}
}
