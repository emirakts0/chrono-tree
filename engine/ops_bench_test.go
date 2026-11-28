package engine

import (
	"fmt"
	"sync/atomic"
	"testing"
)

// The benchmarks here time one operation each, on the same book the session
// benchmarks use: 100k alerts over 500 symbols, targets around each spot.

// benchCfg raises MaxAlerts for benchmarks whose book grows with every
// iteration: a long -benchtime must not run into the default cap. The raised
// limit costs nothing, slot chunks allocate lazily.
func benchCfg() Config {
	cfg := DefaultConfig()
	cfg.MaxAlerts = 1 << 27
	return cfg
}

// opsBook is the alert stream the control-plane benchmarks draw from.
func opsBook() []AlertSpec {
	m := newMarket("uniform", 100_000)
	m.ticks = 0
	return m.generate(1).book
}

// BenchmarkUpsert measures a control-plane insert end to end: gate, intern,
// ledger publish, mutation enqueue. The flusher applies it off the clock.
func BenchmarkUpsert(b *testing.B) {
	book := opsBook()
	e := New(benchCfg())
	defer e.Close()
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		a := book[i%len(book)]
		a.ID = mkID(uint32(i))
		i++
		if err := e.Upsert(a); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkUpsertReplace measures the same-ID replace path: terminal CAS on
// the old handout, its removal enqueue, and the new handout's insert.
func BenchmarkUpsertReplace(b *testing.B) {
	book := opsBook()
	e := New(DefaultConfig())
	defer e.Close()
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		a := book[i%len(book)]
		a.ID, a.Symbol = mkID(1), book[0].Symbol
		i++
		if err := e.Upsert(a); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkUpsertParallel measures inserts under contention: every goroutine
// goes through the one gate-and-publish critical section. ns/op is wall
// clock per insert across all of them.
func BenchmarkUpsertParallel(b *testing.B) {
	book := opsBook()
	e := New(benchCfg())
	defer e.Close()
	var next atomic.Uint32
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			i := next.Add(1) - 1
			a := book[int(i)%len(book)]
			a.ID = mkID(i)
			if err := e.Upsert(a); err != nil {
				b.Error(err) // FailNow is main-goroutine-only under RunParallel
				return
			}
		}
	})
	b.StopTimer() // Close drains the flusher's backlog; that is not an insert
}

// BenchmarkCancel measures Cancel: ledger lookup, terminal CAS, removal
// enqueue. Alerts to cancel are loaded in batches off the clock.
func BenchmarkCancel(b *testing.B) {
	const batch = 1 << 16
	book := opsBook()
	e := New(benchCfg())
	defer e.Close()
	b.ReportAllocs()
	i, loaded := 0, 0
	for b.Loop() {
		if i == loaded {
			b.StopTimer()
			e.Sync() // the previous batch's removals are not this one's load
			for ; loaded < i+batch; loaded++ {
				a := book[loaded%len(book)]
				a.ID = mkID(uint32(loaded))
				if err := e.Upsert(a); err != nil {
					b.Fatal(err)
				}
			}
			e.Sync()
			b.StartTimer()
		}
		if err := e.Cancel(mkID(uint32(i))); err != nil {
			b.Fatal(err)
		}
		i++
	}
}

// BenchmarkSyncLatency measures the mutation queue's round trip on a quiet
// engine: one upsert, then a Sync barrier.
func BenchmarkSyncLatency(b *testing.B) {
	book := opsBook()
	e := New(benchCfg())
	defer e.Close()
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		a := book[i%len(book)]
		a.ID = mkID(uint32(i))
		i++
		if err := e.Upsert(a); err != nil {
			b.Fatal(err)
		}
		e.Sync()
	}
}

// idleBook loads the 100k book and returns, per symbol, a tick at the spot:
// every GTE target is above it and every LTE target below, so it crosses
// nothing and what is left to time is the fixed cost every tick pays before
// it reaches a tree. The tick carries last only, or with full all four
// price fields.
func idleBook(b *testing.B, full bool) (*Engine, []SymbolID, []Tick) {
	m := newMarket("uniform", 100_000)
	m.ticks = 0
	sc := m.generate(1)
	e := sc.newEngine(b, 0)
	ticks := make([]Tick, len(sc.syms))
	present := uint8(1 << PriceLast)
	if full {
		present = TickAllPresent()
	}
	for i, s := range sc.syms {
		ticks[i] = Tick{Bid: s.spot, Ask: s.spot, Mid: s.spot, Last: s.spot, Present: present, TS: 2}
	}
	return e, sc.sids, ticks
}

// BenchmarkMatchIdle: a tick that crosses nothing, rotating over the
// symbols, carrying last only or the full quote.
func BenchmarkMatchIdle(b *testing.B) {
	for _, full := range []bool{false, true} {
		name := "quotes=last"
		if full {
			name = "quotes=all"
		}
		b.Run(name, func(b *testing.B) {
			e, sids, ticks := idleBook(b, full)
			defer e.Close()
			i := 0
			for b.Loop() {
				e.Match(sids[i], &ticks[i])
				if i++; i == len(sids) {
					i = 0
				}
			}
		})
	}
}

// BenchmarkMatchIdleSameSymbol: every goroutine ticks one symbol. ns/op
// falls with cores only while the read path writes nothing shared.
func BenchmarkMatchIdleSameSymbol(b *testing.B) {
	e, sids, ticks := idleBook(b, false)
	defer e.Close()
	b.RunParallel(func(pb *testing.PB) {
		t := ticks[0]
		for pb.Next() {
			e.Match(sids[0], &t)
		}
	})
}

// BenchmarkFiredSpanRemoval measures the flusher unindexing what one tick
// fired: k alerts at the low end of a 1M-alert GTE tree, timed from the
// tick's return to a Sync barrier. ns/alert is that per removed alert (tree
// delete, slot retire, ledger cleanup). The holes variant pauses every 100th
// alert in the span, so the fired entries form runs of 99 rather than one.
func BenchmarkFiredSpanRemoval(b *testing.B) {
	const book = 1 << 20
	for _, holes := range []bool{false, true} {
		for _, k := range []int{1, 16, 1000, 100_000} {
			name := fmt.Sprintf("k=%d", k)
			if holes {
				if k < 1000 {
					continue
				}
				name += "/holes"
			}
			b.Run(name, func(b *testing.B) {
				if testing.Short() {
					b.Skip("1M-alert book; skipped by -short")
				}
				e := New(benchCfg())
				defer e.Close()
				spec := func(i int) AlertSpec {
					return AlertSpec{ID: mkID(uint32(i)), Symbol: "BTCUSDT", PriceType: PriceLast,
						Direction: DirGTE, TargetPrice: btcSpot + Price(i)*1_000_003, ValidFrom: 1}
				}
				paused := func(i int) bool { return holes && i%100 == 50 }
				for i := range book {
					if err := e.Upsert(spec(i)); err != nil {
						b.Fatal(err)
					}
					if i < k && paused(i) {
						if err := e.SetStatus(mkID(uint32(i)), StatusPaused); err != nil {
							b.Fatal(err)
						}
					}
				}
				e.Sync()
				sid, _ := e.Symbol("BTCUSDT")
				tick := Tick{Last: spec(k - 1).TargetPrice, Present: 1 << PriceLast, TS: 2}
				fired := 0
				b.ReportAllocs()
				for b.Loop() {
					b.StopTimer()
					e.Match(sid, &tick)
					b.StartTimer()
					e.Sync()
					b.StopTimer()
					for i := range k { // refill the span for the next round
						if paused(i) {
							continue
						}
						fired++
						if err := e.Upsert(spec(i)); err != nil {
							b.Fatal(err)
						}
					}
					e.Sync()
					b.StartTimer()
				}
				if live := e.Stats().Live; live != book {
					b.Fatalf("book drifted to %d alerts, want %d", live, book)
				}
				b.ReportMetric(float64(b.Elapsed())/float64(fired), "ns/alert")
			})
		}
	}
}
