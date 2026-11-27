package engine

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// benchCfg raises MaxAlerts so insert-style benchmarks can let the framework
// ramp b.N freely: capping b.N instead hangs the harness, which re-runs the
// benchmark with a larger N until one run reaches benchtime — a capped run
// never does. The raised limit costs nothing (slot chunks allocate lazily);
// any benchtime long enough to exhaust it would need a book far beyond RAM.
func benchCfg() Config {
	cfg := DefaultConfig()
	cfg.MaxAlerts = 1 << 27
	return cfg
}

// BenchmarkUpsert measures control-plane insert cost end to end (gate,
// intern, refs publish, mutation enqueue). Symbol strings are precomputed so
// the timed loop carries no fmt noise; ns/op is per upsert; Sync is outside
// the timer.
func BenchmarkUpsert(b *testing.B) {
	syms := make([]string, 500)
	for i := range syms {
		syms[i] = fmt.Sprintf("S%03d", i)
	}
	e := New(benchCfg())
	defer e.Close()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		a := AlertSpec{ID: mkID(uint32(i)), Symbol: syms[i%500],
			PriceType: PriceLast, Direction: DirGTE, TargetPrice: Price(100 + i%97),
			ValidFrom: 1}
		if err := e.Upsert(a); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	e.Sync()
}

// BenchmarkUpsertReplace measures the same-ID replace path: terminal CAS on
// the old handout, its removal enqueue, and the new handout's insert. Live
// stays at 1, so no book cap is needed.
func BenchmarkUpsertReplace(b *testing.B) {
	e := New(DefaultConfig())
	defer e.Close()
	if err := e.Upsert(AlertSpec{ID: mkID(1), Symbol: "REPL", PriceType: PriceLast,
		Direction: DirGTE, TargetPrice: 100, ValidFrom: 1}); err != nil {
		b.Fatal(err)
	}
	e.Sync()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		a := AlertSpec{ID: mkID(1), Symbol: "REPL", PriceType: PriceLast,
			Direction: DirGTE, TargetPrice: Price(100 + i%97), ValidFrom: 1}
		if err := e.Upsert(a); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	e.Sync()
}

// BenchmarkUpsertParallel measures insert throughput under contention: many
// goroutines upserting distinct IDs through the single gate/publish critical
// section. ns/op is wall-clock per op across all goroutines.
func BenchmarkUpsertParallel(b *testing.B) {
	syms := make([]string, 500)
	for i := range syms {
		syms[i] = fmt.Sprintf("P%03d", i)
	}
	e := New(benchCfg())
	defer e.Close()
	var next atomic.Uint32
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			i := next.Add(1) - 1
			a := AlertSpec{ID: mkID(i), Symbol: syms[i%500],
				PriceType: PriceLast, Direction: DirGTE, TargetPrice: Price(100 + i%97),
				ValidFrom: 1}
			if err := e.Upsert(a); err != nil {
				b.Error(err) // FailNow is main-goroutine-only under RunParallel
				return
			}
		}
	})
	b.StopTimer()
	e.Sync()
}

// BenchmarkCancel measures Cancel's CAS + removal-enqueue + refs path.
func BenchmarkCancel(b *testing.B) {
	e := New(benchCfg())
	defer e.Close()
	b.StopTimer()
	for i := 0; i < b.N; i++ {
		a := AlertSpec{ID: mkID(uint32(i)), Symbol: fmt.Sprintf("C%03d", i%500),
			PriceType: PriceLast, Direction: DirGTE, TargetPrice: 100,
			ValidFrom: 1}
		if err := e.Upsert(a); err != nil {
			b.Fatal(err)
		}
	}
	e.Sync()
	b.ResetTimer()
	b.StartTimer() // ResetTimer does not resume a timer paused by StopTimer
	for i := 0; i < b.N; i++ {
		if err := e.Cancel(mkID(uint32(i))); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	e.Sync()
}

// BenchmarkFireRemoval measures the fire path at scale: each tick crosses a
// whole book, so ns/op ≈ per-fire cost (validity, CAS, trigger push) plus
// amortized scan and the span's removal enqueue. The book is rebuilt in
// rounds of fireBook alerts: a single book of b.N outgrows RAM, because the
// framework ramps b.N until the timed ticks alone reach benchtime — the
// faster a fire gets, the larger that book would be.
func BenchmarkFireRemoval(b *testing.B) {
	const fireBook = 1 << 20
	e := New(benchCfg())
	defer e.Close()
	b.StopTimer()
	b.ResetTimer()
	for done := 0; done < b.N; {
		n := min(fireBook, b.N-done)
		for i := 0; i < n; i++ {
			a := AlertSpec{ID: mkID(uint32(done + i)), Symbol: "FIRE",
				PriceType: PriceLast, Direction: DirGTE, TargetPrice: 100,
				ValidFrom: 1}
			if err := e.Upsert(a); err != nil {
				b.Fatal(err)
			}
		}
		e.Sync()
		b.StartTimer()
		e.matchName("FIRE", &Tick{Last: 200, Present: 1 << uint(PriceLast),
			TS: time.Now().UnixNano()})
		b.StopTimer()
		e.Sync() // the fired book is unindexed before the next round
		done += n
	}
}

// BenchmarkSyncLatency measures the mutation queue round-trip: one upsert
// then a Sync barrier, per op.
func BenchmarkSyncLatency(b *testing.B) {
	e := New(DefaultConfig())
	defer e.Close()
	a := AlertSpec{ID: mkID(0), Symbol: "SYN", PriceType: PriceLast,
		Direction: DirGTE, TargetPrice: 100, ValidFrom: 1}
	if err := e.Upsert(a); err != nil {
		b.Fatal(err)
	}
	e.Sync()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		a.ID = mkID(uint32(i + 1))
		a.TargetPrice = Price(100 + i%97)
		if err := e.Upsert(a); err != nil {
			b.Fatal(err)
		}
		e.Sync()
	}
}

// idleBook preloads 100k alerts over 500 symbols, none of which a tick at 500
// crosses: what is left to time is the fixed cost every tick pays before it
// reaches a tree.
func idleBook(b *testing.B) (*Engine, []SymbolID, *Tick) {
	const symbols, perSym = 500, 200
	e := New(DefaultConfig())
	sids := make([]SymbolID, symbols)
	for sym := range sids {
		name := fmt.Sprintf("S%03d", sym)
		for i := 0; i < perSym; i++ {
			a := AlertSpec{ID: mkID(uint32(sym*perSym + i)), Symbol: name, PriceType: PriceLast,
				Direction: Direction(i & 1), TargetPrice: Price(1000 + i), ValidFrom: 1}
			if a.Direction == DirLTE {
				a.TargetPrice = Price(-i)
			}
			if err := e.Upsert(a); err != nil {
				b.Fatal(err)
			}
		}
		sids[sym], _ = e.Symbol(name)
	}
	e.Sync()
	return e, sids, &Tick{Last: 500, Present: 1 << uint(PriceLast), TS: 1 << 40}
}

// BenchmarkMatchIdle: a tick that crosses nothing, rotating over the symbols.
func BenchmarkMatchIdle(b *testing.B) {
	e, sids, tick := idleBook(b)
	defer e.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e.Match(sids[i%len(sids)], tick)
	}
}

// BenchmarkMatchIdleSameSymbol: every goroutine ticks one symbol. ns/op
// falls with cores only while the read path writes nothing shared.
func BenchmarkMatchIdleSameSymbol(b *testing.B) {
	e, sids, tick := idleBook(b)
	defer e.Close()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		t := *tick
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
			name := fmt.Sprintf("k%d", k)
			if holes {
				if k < 1000 {
					continue
				}
				name += "/holes"
			}
			b.Run(name, func(b *testing.B) {
				e := New(benchCfg())
				defer e.Close()
				spec := func(i int) AlertSpec {
					return AlertSpec{ID: mkID(uint32(i)), Symbol: "SPAN", PriceType: PriceLast,
						Direction: DirGTE, TargetPrice: Price(i), ValidFrom: 1}
				}
				paused := func(i int) bool { return holes && i%100 == 50 }
				for i := 0; i < book; i++ {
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
				sid, _ := e.Symbol("SPAN")
				tick := Tick{Last: Price(k - 1), Present: 1 << uint(PriceLast)}
				fired := 0
				b.ReportAllocs()
				b.StopTimer()
				b.ResetTimer()
				for n := 0; n < b.N; n++ {
					tick.TS = time.Now().UnixNano()
					e.Match(sid, &tick)
					b.StartTimer()
					e.Sync()
					b.StopTimer()
					for i := 0; i < k; i++ { // refill the span for the next round
						if paused(i) {
							continue
						}
						fired++
						if err := e.Upsert(spec(i)); err != nil {
							b.Fatal(err)
						}
					}
					e.Sync()
				}
				if live := e.Stats().Live; live != book {
					b.Fatalf("book drifted to %d alerts, want %d", live, book)
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(fired), "ns/alert")
			})
		}
	}
}
