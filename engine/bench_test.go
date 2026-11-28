package engine

import (
	"fmt"
	"math/rand/v2"
	"runtime"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The session benchmarks replay a market's tape (bench_market_test.go)
// through a freshly loaded engine. One benchmark iteration is one whole
// session, so -benchtime=Nx sets how many sessions a run averages over, and
// the figures that matter are the custom metrics, not ns/op:
//
//	ns/tick      wall time per tick, all feed goroutines together
//	feed-ns/tick the part of ns/tick that is the benchmark's own feed loop
//	stddev-%     session-to-session deviation of ns/tick within the run
//	fires/tick   how much of the tape fires
//	ns/fire      time spent in firing ticks, per alert fired
//	p50-ns …     distribution of single Match calls
//	trig-p50-ns… tick arrival to its trigger in the consumer's hands
//
// Each session is checked before it counts: against the oracle on a static
// book, against the live-alert ledger under churn, and for zero drops.

// benchSession runs sessions of m until the benchmark has its time. With
// churnRate set, that many mutations per second run beside the feed. timed
// selects what is measured: throughput from GOMAXPROCS feed goroutines, or
// every Match timed from one.
func benchSession(b *testing.B, m market, churnRate int, timed bool) {
	if testing.Short() && m.alerts > 200_000 {
		b.Skip("book over 200k alerts; skipped by -short")
	}
	sc := m.generate(1)
	queue := sc.wantFires
	if churnRate > 0 {
		queue += 1 << 20 // alerts the churn adds can fire too
	}
	var (
		perTick         []float64 // ns/tick, one per session
		fires, firingNs int64
		muts            int64
		churned         time.Duration
		match, deliver  = new(latHist), new(latHist)
	)
	for b.Loop() {
		b.StopTimer()
		e := sc.newEngine(b, queue)
		epoch := time.Now()
		var onBatch func([]Trigger)
		if timed {
			onBatch = func(ts []Trigger) {
				now := stamp(epoch)
				for i := range ts {
					deliver.record(time.Duration(now - ts[i].TS))
				}
			}
		}
		c := consume(e.Triggers(), onBatch)
		runtime.GC() // loading the book left garbage that is not the session's to collect
		var cursor atomic.Int64
		var ch *churner
		if churnRate > 0 {
			ch = sc.churn(e, churnRate, &cursor)
		}
		before := b.Elapsed()

		b.StartTimer()
		var counted int64
		if timed {
			var ns int64
			counted, ns = sc.replayTimed(e, epoch, match, &cursor)
			firingNs += ns
		} else {
			sc.replay(e.Match, runtime.GOMAXPROCS(0), &cursor)
		}
		b.StopTimer()

		perTick = append(perTick, float64(b.Elapsed()-before)/float64(len(sc.tape)))
		if ch != nil {
			ch.finish()
			if ch.err != nil {
				b.Fatal(ch.err)
			}
			muts += ch.ops
			churned += ch.ran
		}
		fired := c.finish()
		fires += fired
		if d := e.Triggers().Dropped(); d != 0 {
			b.Fatalf("%d triggers dropped: the session did less work than it is charged for", d)
		}
		if timed && counted != fired {
			b.Fatalf("feed loop counted %d fires, consumer received %d", counted, fired)
		}
		if ch == nil {
			if fired != int64(sc.wantFires) {
				b.Fatalf("engine fired %d, oracle predicted %d", fired, sc.wantFires)
			}
		} else {
			e.Sync()
			want := int64(len(sc.book)) + ch.upserts - ch.cancels - fired
			if live := int64(e.Stats().Live); live != want {
				b.Fatalf("live = %d after the session, ledger says %d", live, want)
			}
		}
		e.Close()
		e = nil
		runtime.GC() // or two engines are resident while the next one loads
		b.StartTimer()
	}

	ticks := float64(len(perTick) * len(sc.tape))
	b.ReportMetric(float64(fires)/ticks, "fires/tick")
	if churnRate > 0 {
		b.ReportMetric(float64(muts)/churned.Seconds(), "mut/s")
	}
	if !timed {
		mean, sd := meanStddev(perTick)
		b.ReportMetric(mean, "ns/tick")
		b.ReportMetric(100*sd/mean, "stddev-%")
		b.ReportMetric(sc.feedFloor(runtime.GOMAXPROCS(0)), "feed-ns/tick")
		return
	}
	// ns/tick is left out here: it would mostly be the clock.
	match.report(b, "")
	deliver.report(b, "trig-")
	b.ReportMetric(float64(firingNs)/float64(fires), "ns/fire")
	b.ReportMetric(float64(clockFloor()), "clock-ns")
}

// eachProcs runs f as procs=N sub-benchmarks with GOMAXPROCS pinned to 1, 4
// and every CPU. Do not use -cpu for this: with b.Loop, testing (go1.27)
// measures the first entry of a -cpu list at the GOMAXPROCS left over from
// before and reports it under that entry's name.
func eachProcs(b *testing.B, f func(b *testing.B)) {
	n := runtime.NumCPU()
	for _, procs := range slices.Compact([]int{1, min(4, n), n}) {
		b.Run(fmt.Sprintf("procs=%d", procs), func(b *testing.B) {
			defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(procs))
			f(b)
		})
	}
}

// BenchmarkReplay is tick throughput over a static book, fed from as many
// goroutines as the sub-benchmark has procs.
func BenchmarkReplay(b *testing.B) {
	for _, m := range []market{
		newMarket("uniform", 100_000),
		newMarket("uniform", 1_000_000),
		newMarket("uniform", 5_000_000),
		newMarket("dims", 100_000),
		newMarket("dims", 1_000_000),
		newMarket("skewed", 1_000_000),
		newMarket("hot", 1_000_000),
	} {
		b.Run(m.name, func(b *testing.B) {
			eachProcs(b, func(b *testing.B) { benchSession(b, m, 0, false) })
		})
	}
}

// BenchmarkChurn is tick throughput while alerts are added and cancelled at
// a fixed rate: every published batch hands the feed a new snapshot, and its
// garbage is collected under the feed's feet.
func BenchmarkChurn(b *testing.B) {
	for _, rate := range []int{100_000, 1_000_000} {
		b.Run("rate="+si(rate), func(b *testing.B) {
			eachProcs(b, func(b *testing.B) { benchSession(b, newMarket("uniform", 1_000_000), rate, false) })
		})
	}
}

// BenchmarkTickLatency times every Match of a session from one feed goroutine:
// the service time of a single tick, and how long its trigger takes to
// reach a consumer parked on Ready. The feed is replayed back to back, so
// these are not queueing delays.
func BenchmarkTickLatency(b *testing.B) {
	for _, m := range []market{
		newMarket("uniform", 100_000),
		newMarket("uniform", 1_000_000),
		newMarket("skewed", 1_000_000),
		newMarket("hot", 1_000_000),
	} {
		b.Run(m.name, func(b *testing.B) { benchSession(b, m, 0, true) })
	}
	b.Run("uniform/alerts=1M/churn=100k", func(b *testing.B) {
		benchSession(b, newMarket("uniform", 1_000_000), 100_000, true)
	})
}

// btcSpot is 64250.12345678 at 8 decimals.
const btcSpot = Price(6_425_012_345_678)

// BenchmarkBurst is a sudden move on one symbol: a single tick jumps over
// the nearest alerts of a 1M-alert book and fires them all. ns/op is that
// one Match call; per alert fired it reports the fire itself (ns/fire), the
// trigger reaching the consumer (deliver-ns/fire, from the tick's arrival to
// the last trigger popped) and the flusher unindexing the span
// (remove-ns/fire, from Match's return to a Sync barrier).
func BenchmarkBurst(b *testing.B) {
	const book = 1_000_000
	for _, fires := range []int{1_000, 10_000, 100_000} {
		b.Run("fires="+si(fires), func(b *testing.B) {
			if testing.Short() {
				b.Skip("1M-alert book; skipped by -short")
			}
			rng := rand.New(rand.NewPCG(1, 0))
			targets := make([]Price, book)
			for i := range targets {
				targets[i] = btcSpot + 1 + Price(rng.ExpFloat64()*alertReach*float64(btcSpot))
			}
			slices.Sort(targets)
			k := fires
			for k < book && targets[k] == targets[fires-1] {
				k++ // a tick at the level fires everything resting on it
			}
			spec := func(i int) AlertSpec {
				return AlertSpec{ID: mkID(uint32(i)), Symbol: "BTCUSDT", PriceType: PriceLast,
					Direction: DirGTE, TargetPrice: targets[i], ValidFrom: 1}
			}
			cfg := DefaultConfig()
			cfg.TriggerQueueSize = 2 * k
			e := New(cfg)
			defer e.Close()
			for i := range book {
				if err := e.Upsert(spec(i)); err != nil {
					b.Fatal(err)
				}
			}
			e.Sync()
			sid, _ := e.Symbol("BTCUSDT")

			epoch := time.Now()
			delivered := make(chan int64, 1)
			got := 0
			c := consume(e.Triggers(), func(ts []Trigger) {
				if got += len(ts); got == k {
					got = 0
					delivered <- stamp(epoch)
				}
			})
			tick := Tick{Last: targets[fires-1], Present: 1 << PriceLast}
			var deliverNs, removeNs int64
			rounds := 0
			for b.Loop() {
				before := e.triggers.tail.Load()
				tick.TS = stamp(epoch)
				e.Match(sid, &tick)
				b.StopTimer()
				returned := time.Now()
				e.Sync()
				removeNs += int64(time.Since(returned))
				if n := int(e.triggers.tail.Load() - before); n != k {
					b.Fatalf("burst fired %d alerts, want %d", n, k)
				}
				deliverNs += <-delivered - tick.TS
				for i := range k { // re-arm the span for the next burst
					if err := e.Upsert(spec(i)); err != nil {
						b.Fatal(err)
					}
				}
				e.Sync()
				rounds++
				b.StartTimer()
			}
			c.finish()
			if d := e.Triggers().Dropped(); d != 0 {
				b.Fatalf("%d triggers dropped", d)
			}
			all := float64(rounds * k)
			b.ReportMetric(float64(b.Elapsed())/all, "ns/fire")
			b.ReportMetric(float64(deliverNs)/all, "deliver-ns/fire")
			b.ReportMetric(float64(removeNs)/all, "remove-ns/fire")
		})
	}
}

// BenchmarkActivation measures how long a new alert takes to become
// matchable: from the Upsert call to the flusher publishing a snapshot that
// holds it. idle is a quiet engine with a 1M-alert book; load adds four feed
// goroutines replaying the tape and 100k mutations per second ahead of the
// new alert in the flusher's queue (the tape loops, so past its first lap the
// fires are the alerts the churn itself keeps adding).
func BenchmarkActivation(b *testing.B) {
	for _, load := range []bool{false, true} {
		name := "idle"
		if load {
			name = "load"
		}
		b.Run(name, func(b *testing.B) {
			if runtime.GOMAXPROCS(0) < 3 {
				b.Skip("needs 3 Ps: the watcher spins on one while the flusher runs on another")
			}
			m := newMarket("uniform", 1_000_000)
			if testing.Short() {
				m = newMarket("uniform", 100_000)
			}
			sc := m.generate(1)
			e := sc.newEngine(b, 1<<20)
			defer e.Close()

			// The probe symbol is off the tape, so its snapshot changes only
			// when one of this benchmark's own inserts is published.
			rng := rand.New(rand.NewPCG(3, 0))
			spec := func(i int) AlertSpec {
				return AlertSpec{ID: mkID(1<<31 + uint32(i)), Symbol: "PROBE", PriceType: PriceLast,
					Direction: DirGTE, ValidFrom: 1,
					TargetPrice: btcSpot + 1 + Price(rng.ExpFloat64()*alertReach*float64(btcSpot))}
			}
			next := 0
			for ; next < m.alerts/m.symbols; next++ { // an average symbol's book
				if err := e.Upsert(spec(next)); err != nil {
					b.Fatal(err)
				}
			}
			e.Sync()
			sid, _ := e.Symbol("PROBE")
			st := &e.states[sid]

			if load {
				stop := make(chan struct{})
				var cursor, laps atomic.Int64
				var feed sync.WaitGroup
				feed.Go(func() {
					for {
						select {
						case <-stop:
							return
						default:
						}
						cursor.Store(0)
						sc.replay(e.Match, 4, &cursor)
						laps.Add(1)
					}
				})
				c := consume(e.Triggers(), nil)
				ch := sc.churn(e, 100_000, &cursor)
				defer func() {
					close(stop)
					feed.Wait()
					ch.finish()
					c.finish()
				}()
				// The first lap fires a quarter of the resting book at once;
				// let the flusher get past that before measuring steady load.
				for laps.Load() == 0 {
					time.Sleep(time.Millisecond)
				}
				e.Sync()
			}

			// The watcher never parks, so what it reports is the publish
			// itself and not its own wake-up. The caller does park while it
			// waits, as a request handler returning to its socket would.
			var armed atomic.Pointer[snapshot]
			var quit atomic.Bool
			seen := make(chan time.Time)
			var watcher sync.WaitGroup
			watcher.Go(func() {
				for !quit.Load() {
					if old := armed.Load(); old != nil && st.snap.Load() != old {
						at := time.Now()
						armed.Store(nil)
						seen <- at
					}
				}
			})
			h := new(latHist)
			for b.Loop() {
				a := spec(next)
				next++
				armed.Store(st.snap.Load())
				t0 := time.Now()
				if err := e.Upsert(a); err != nil {
					b.Fatal(err)
				}
				h.record((<-seen).Sub(t0))
			}
			quit.Store(true)
			watcher.Wait()
			h.report(b, "")
			b.ReportMetric(float64(clockFloor()), "clock-ns")
		})
	}
}

// footprint collects, returns freed memory to the OS, and reports the live
// heap and what the process still holds from the OS.
func footprint() (heap, held int64) {
	debug.FreeOSMemory()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc), int64(m.Sys - m.HeapReleased)
}

// BenchmarkMemory measures what a resting alert costs in memory: the growth
// from an empty engine to a loaded, settled one, per alert. heap-B/alert is
// live heap; held-B/alert is what the process keeps from the OS, which adds
// allocator fragmentation, GC metadata and the mutation queue's recycled
// chunks. ns/op is the bulk load. The expiring variant gives every alert a
// deadline, and so an entry in the reaper's expiry table.
func BenchmarkMemory(b *testing.B) {
	for _, alerts := range []int{100_000, 1_000_000, 5_000_000} {
		for _, expiring := range []bool{false, true} {
			name := "alerts=" + si(alerts)
			if expiring {
				name += "/expiring"
			}
			b.Run(name, func(b *testing.B) {
				if testing.Short() && alerts > 200_000 {
					b.Skip("book over 200k alerts; skipped by -short")
				}
				m := newMarket("uniform", alerts)
				m.ticks = 0
				sc := m.generate(1)
				if expiring {
					day := time.Now().Add(24 * time.Hour).UnixNano()
					for i := range sc.book {
						sc.book[i].Expires = day + int64(i)
					}
				}
				var heap, held int64
				loads := 0
				for b.Loop() {
					b.StopTimer()
					e := New(DefaultConfig())
					heap0, held0 := footprint()
					b.StartTimer()
					sc.populate(b, e)
					b.StopTimer()
					for e.expQ.pending() > 0 { // the reaper is still registering deadlines
						time.Sleep(time.Millisecond)
					}
					heap1, held1 := footprint()
					heap += heap1 - heap0
					held += held1 - held0
					loads++
					e.Close()
					b.StartTimer()
				}
				n := float64(loads * alerts)
				b.ReportMetric(float64(heap)/n, "heap-B/alert")
				b.ReportMetric(float64(held)/n, "held-B/alert")
				b.ReportMetric(float64(b.Elapsed())/n, "ns/alert")
			})
		}
	}
}
