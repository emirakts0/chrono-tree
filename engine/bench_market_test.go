package engine

import (
	"fmt"
	"math"
	"math/bits"
	"math/rand/v2"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// market describes a synthetic trading session: who rests alerts where, and
// how the tape runs through them. The benchmarks share this one model so
// their numbers are comparable.
//
//   - Prices are base units at 8–18 decimals (spots from 1e10 to 2e18), so
//     two alerts almost never share a target.
//   - Each symbol's last price is a random walk: it goes up and down, and an
//     alert fires only on a new session high or low.
//   - Targets crowd around the spot — GTE above it, LTE below, exponentially
//     denser the closer — on all four quote fields, mostly last.
//   - The tape is one stream with the symbols mixed, each tick carrying bid,
//     ask, mid and last.
type market struct {
	name    string
	symbols int
	alerts  int
	ticks   int
	dims    bool    // two match dims, nine combinations (venue × tier)
	zipf    float64 // symbol popularity ∝ 1/rank^zipf; 0 = every symbol alike
	hot     float64 // share of alerts and ticks on symbol 0; 0 = none singled out
}

const (
	sessionMove = 0.01   // σ of a symbol's net move over the whole tape, as a fraction of spot
	alertReach  = 0.02   // mean distance from the price to an alert's target
	quoteSpread = 0.0001 // bid and ask sit this fraction of spot either side of last
	dimCombos   = 9

	// sessionTicks is the tape length. A popular symbol ticks more often in
	// smaller steps, so every symbol covers the same ground per session.
	sessionTicks = 2_000_000
)

// newMarket builds one of the named books over 500 symbols: uniform, dims
// (uniform with match dims), skewed (a few popular symbols carry most alerts
// and ticks), hot (one symbol carries 90% of both).
func newMarket(kind string, alerts int) market {
	m := market{name: kind + "/alerts=" + si(alerts), symbols: 500, alerts: alerts, ticks: sessionTicks}
	switch kind {
	case "dims":
		m.dims = true
	case "skewed":
		m.zipf = 1.2
	case "hot":
		m.hot = 0.9
	}
	return m
}

// si formats a count for a benchmark name: 100k, 1M.
func si(n int) string {
	if n >= 1_000_000 {
		return fmt.Sprintf("%dM", n/1_000_000)
	}
	return fmt.Sprintf("%dk", n/1_000)
}

// dimTable holds the nine dim vectors, by combination.
var dimTable = func() (t [dimCombos][dimMax]uint16) {
	for c := range t {
		t[c] = Dims(uint16(c/3), uint16(c%3))
	}
	return t
}()

type benchSymbol struct {
	name string
	spot Price
	half Price   // half the bid-ask spread
	step float64 // σ of one tick's move, base units
}

// scenario is a generated market: the book to load, the tape to replay, and
// the oracle — exactly how many alerts the tape fires on an untouched book.
//
// The tape holds finished Ticks. Building one per tick inside the feed loop
// cost 5–16 ns depending on how the compiler laid the copy out — as much as
// the Match call being measured.
type scenario struct {
	market
	syms      []benchSymbol
	sids      []SymbolID // by symbol; resolved by newEngine, as a feed resolves once
	book      []AlertSpec
	tape      []Tick
	tapeSym   []uint32 // the symbol of each tick on the tape
	wantFires int
}

// alertNear places one alert on symbol s around ref.
func (sc *scenario) alertNear(rng *rand.Rand, id uint32, s int, ref Price) AlertSpec {
	sym := &sc.syms[s]
	dist := Price(min(rng.ExpFloat64()*alertReach, 0.9)*float64(sym.spot)) + 1
	a := AlertSpec{ID: mkID(id), Symbol: sym.name, PriceType: PriceLast, Direction: DirGTE,
		TargetPrice: ref + dist, ValidFrom: 1}
	if rng.IntN(2) == 0 {
		a.Direction, a.TargetPrice = DirLTE, ref-dist
	}
	if rng.IntN(10) < 3 {
		a.PriceType = PriceType(rng.IntN(priceTypeCount))
	}
	if sc.dims {
		a.Dims = dimTable[rng.IntN(dimCombos)]
	}
	return a
}

// generate builds the scenario; the same seed gives the same scenario.
func (m market) generate(seed uint64) *scenario {
	rng := rand.New(rand.NewPCG(seed, 0))
	sc := &scenario{market: m, syms: make([]benchSymbol, m.symbols), sids: make([]SymbolID, m.symbols),
		book: make([]AlertSpec, m.alerts), tape: make([]Tick, m.ticks), tapeSym: make([]uint32, m.ticks)}

	cum := make([]float64, m.symbols) // weights here, cumulative below
	total := 0.0
	for i := range cum {
		cum[i] = 1
		if m.zipf > 0 {
			cum[i] = math.Pow(float64(i+1), -m.zipf)
		}
		total += cum[i]
	}
	if m.hot > 0 {
		rest := total - cum[0]
		cum[0] = rest * m.hot / (1 - m.hot)
		total = rest + cum[0]
	}
	run := 0.0
	for i := range sc.syms {
		// A scale of d decimals with unit prices from 100 up, capped where
		// twice the spot still fits an int64.
		d := float64(8 + i%11)
		lo, hi := min(d+2, 17), min(d+5, 18.3)
		spot := Price(math.Pow(10, lo+rng.Float64()*(hi-lo)))
		sc.syms[i] = benchSymbol{name: fmt.Sprintf("SYM%03d", i), spot: spot,
			half: Price(float64(spot) * quoteSpread),
			step: float64(spot) * sessionMove / math.Sqrt(max(1, cum[i]/total*float64(m.ticks)))}
		run += cum[i]
		cum[i] = run
	}
	pick := func() int { return min(sort.SearchFloat64s(cum, rng.Float64()*total), m.symbols-1) }

	// The tape, and with it each (symbol, dims, quote field)'s session range.
	combos := 1
	if m.dims {
		combos = dimCombos
	}
	hi := make([]Price, m.symbols*combos*priceTypeCount)
	lo := make([]Price, len(hi))
	for i := range hi {
		hi[i], lo[i] = math.MinInt64, math.MaxInt64
	}
	walk := make([]Price, m.symbols)
	for i := range walk {
		walk[i] = sc.syms[i].spot
	}
	for i := range sc.tape {
		s := pick()
		sym := &sc.syms[s]
		walk[s] += Price(rng.NormFloat64() * sym.step)
		c := 0
		if m.dims {
			c = rng.IntN(dimCombos)
		}
		// TS 2: past every alert's ValidFrom of 1.
		t := &sc.tape[i]
		*t = Tick{Bid: walk[s] - sym.half, Ask: walk[s] + sym.half, Mid: walk[s], Last: walk[s],
			Present: TickAllPresent(), TS: 2, Dims: dimTable[c]}
		sc.tapeSym[i] = uint32(s)
		k := (s*combos + c) * priceTypeCount
		for pt := range PriceType(priceTypeCount) {
			p := priceOf(t, pt)
			hi[k+int(pt)], lo[k+int(pt)] = max(hi[k+int(pt)], p), min(lo[k+int(pt)], p)
		}
	}

	// The book, in arrival order. An alert fires iff its quote field's range
	// reached its target.
	for i := range sc.book {
		s := pick()
		a := sc.alertNear(rng, uint32(i), s, sc.syms[s].spot)
		sc.book[i] = a
		c := 0
		if m.dims {
			c = int(a.Dims[0])*3 + int(a.Dims[1])
		}
		k := (s*combos+c)*priceTypeCount + int(a.PriceType)
		if (a.Direction == DirGTE && hi[k] >= a.TargetPrice) || (a.Direction == DirLTE && lo[k] <= a.TargetPrice) {
			sc.wantFires++
		}
	}
	return sc
}

// newEngine loads the book into a fresh engine whose trigger queue holds at
// least queue triggers, and resolves the symbols.
func (sc *scenario) newEngine(tb testing.TB, queue int) *Engine {
	cfg := DefaultConfig()
	cfg.TriggerQueueSize = max(cfg.TriggerQueueSize, queue)
	if sc.dims {
		cfg.DimCount = 2
	}
	e := New(cfg)
	sc.populate(tb, e)
	return e
}

func (sc *scenario) populate(tb testing.TB, e *Engine) {
	for i := range sc.book {
		if err := e.Upsert(sc.book[i]); err != nil {
			tb.Fatal(err)
		}
	}
	e.Sync()
	for i := range sc.syms {
		sid, ok := e.Symbol(sc.syms[i].name)
		if !ok {
			sid = math.MaxUint32 // no alerts on it: Match returns at once
		}
		sc.sids[i] = sid
	}
}

// tapeChunk is how many ticks a feed goroutine claims at a time: one shared
// write per chunk, so claiming does not show up in the per-tick cost.
const tapeChunk = 256

// replay feeds the tape to match (an engine's Match) from workers goroutines
// and returns when it is exhausted. Goroutines claim chunks from a shared
// cursor, so the load is balanced and a hot symbol is matched from several
// cores at once; a symbol's ticks are then not strictly ordered across
// goroutines, which changes when an alert fires but not whether it does.
func (sc *scenario) replay(match func(SymbolID, *Tick), workers int, cursor *atomic.Int64) {
	tape, tapeSym, sids := sc.tape, sc.tapeSym, sc.sids
	n := int64(len(tape))
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for {
				end := cursor.Add(tapeChunk)
				for i := end - tapeChunk; i < min(end, n); i++ {
					match(sids[tapeSym[i]], &tape[i])
				}
				if end >= n {
					return
				}
			}
		})
	}
	wg.Wait()
}

// readTick stands in for Match to measure the feed loop alone: it reads the
// tick, as any Match must, and does nothing else.
//
//go:noinline
func readTick(_ SymbolID, t *Tick) {
	if t.Present == 0 {
		panic("empty tick on the tape")
	}
}

// feedFloor is the feed loop's own cost per tick from workers goroutines:
// the best of three replays into readTick. On the machine this was written
// on a bare call is 2.4 ns and the loop about 5, mostly reading the tape.
func (sc *scenario) feedFloor(workers int) float64 {
	best := time.Duration(math.MaxInt64)
	for range 3 {
		var cursor atomic.Int64
		start := time.Now()
		sc.replay(readTick, workers, &cursor)
		best = min(best, time.Since(start))
	}
	return float64(best) / float64(len(sc.tape))
}

// stamp is the benchmark clock: nanoseconds since epoch, offset so that a
// tick stamped with it is never before an alert's ValidFrom of 1.
func stamp(epoch time.Time) int64 { return int64(time.Since(epoch)) + 1 }

// replayTimed feeds the tape from the calling goroutine, timing every Match
// into h. Ticks are stamped with the benchmark clock, so a trigger's TS says
// when its tick arrived. It returns the fires and the time spent in the
// ticks that fired.
func (sc *scenario) replayTimed(e *Engine, epoch time.Time, h *latHist, cursor *atomic.Int64) (fires, firingNs int64) {
	tail := &e.triggers.tail // only this goroutine fires, so its movement is this tick's fires
	for i := range sc.tape {
		cursor.Store(int64(i))
		t, sid := &sc.tape[i], sc.sids[sc.tapeSym[i]]
		before := tail.Load()
		t0 := time.Now()
		t.TS = int64(t0.Sub(epoch)) + 1
		e.Match(sid, t)
		d := time.Since(t0)
		h.record(d)
		if n := int64(tail.Load() - before); n > 0 {
			fires += n
			firingNs += int64(d)
		}
	}
	cursor.Store(int64(len(sc.tape)))
	return fires, firingNs
}

// consumer drains a trigger queue the documented way: park on Ready, then
// PopBatch until empty.
type consumer struct {
	stop  chan struct{}
	done  chan struct{}
	fired int64
}

// consume starts the consumer; onBatch, if set, sees every batch popped.
func consume(q *TriggerQueue, onBatch func([]Trigger)) *consumer {
	c := &consumer{stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(c.done)
		buf := make([]Trigger, 1024)
		drain := func() {
			for n := q.PopBatch(buf); n > 0; n = q.PopBatch(buf) {
				c.fired += int64(n)
				if onBatch != nil {
					onBatch(buf[:n])
				}
			}
		}
		for {
			select {
			case <-q.Ready():
				drain()
			case <-c.stop:
				drain() // every push has returned: empty means finished
				return
			}
		}
	}()
	return c
}

// finish stops the consumer once the producers are done and returns how many
// triggers it saw.
func (c *consumer) finish() int64 {
	close(c.stop)
	<-c.done
	return c.fired
}

// churner is the control-plane load running beside a replay: at a fixed rate
// it adds a new alert around the tape's current price and cancels one from
// the resting book.
type churner struct {
	stop    chan struct{}
	done    chan struct{}
	upserts int64
	cancels int64 // cancels that won; the rest lost to a fire
	ops     int64
	ran     time.Duration
	err     error
}

// churn starts rate mutations per second, half upserts and half cancels. It
// wakes every millisecond and issues whatever the rate says is due by then,
// so a churner that was kept off the CPU catches up instead of falling
// short of the rate.
func (sc *scenario) churn(e *Engine, rate int, cursor *atomic.Int64) *churner {
	c := &churner{stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(c.done)
		start := time.Now()
		defer func() { c.ran = time.Since(start) }()
		rng := rand.New(rand.NewPCG(2, 0))
		every := time.NewTicker(time.Millisecond)
		defer every.Stop()
		last := int64(len(sc.tape) - 1)
		for {
			select {
			case <-c.stop:
				return
			case <-every.C:
			}
			for due := int64(time.Since(start).Seconds() * float64(rate) / 2); c.upserts < due; {
				at := min(cursor.Load(), last)
				a := sc.alertNear(rng, uint32(len(sc.book))+uint32(c.upserts), int(sc.tapeSym[at]), sc.tape[at].Last)
				if c.err = e.Upsert(a); c.err != nil {
					return
				}
				c.upserts++
				if v := int(c.upserts - 1); v < len(sc.book) && e.Cancel(sc.book[v].ID) == nil {
					c.cancels++
				}
				c.ops += 2
			}
		}
	}()
	return c
}

func (c *churner) finish() {
	close(c.stop)
	<-c.done
}

// latHist is a log-linear latency histogram: exact below 64 ns, then 32
// buckets per power of two, so a quantile is within 3.2% of the truth.
// Fixed size; record does not allocate.
type latHist struct {
	counts   [59 * 32]uint64
	n        uint64
	min, max int64
}

func histIndex(v uint64) int {
	shift := max(bits.Len64(v)-6, 0)
	return shift*32 + int(v>>shift)
}

// histUpper is the largest value that lands in bucket i.
func histUpper(i int) int64 {
	if i < 64 {
		return int64(i)
	}
	shift := i/32 - 1
	return int64(i%32+33)<<shift - 1
}

func (h *latHist) record(d time.Duration) {
	v := max(int64(d), 0)
	if h.n == 0 || v < h.min {
		h.min = v
	}
	h.max = max(h.max, v)
	h.n++
	h.counts[histIndex(uint64(v))]++
}

// quantile returns the value at or below which a fraction q of the samples
// fall, rounded up to its bucket's top.
func (h *latHist) quantile(q float64) int64 {
	rank := max(uint64(math.Ceil(q*float64(h.n))), 1)
	var seen uint64
	for i, c := range h.counts {
		if seen += c; seen >= rank {
			return min(histUpper(i), h.max)
		}
	}
	return h.max
}

// report adds the distribution to the benchmark line as <prefix>p50-ns etc.
func (h *latHist) report(b *testing.B, prefix string) {
	if h.n == 0 {
		return
	}
	b.ReportMetric(float64(h.min), prefix+"min-ns")
	b.ReportMetric(float64(h.quantile(0.50)), prefix+"p50-ns")
	b.ReportMetric(float64(h.quantile(0.99)), prefix+"p99-ns")
	b.ReportMetric(float64(h.quantile(0.999)), prefix+"p99.9-ns")
	b.ReportMetric(float64(h.max), prefix+"max-ns")
}

// clockFloor is what a zero-length interval measures on this machine: the
// median of back-to-back clock reads. Every timed latency includes it.
func clockFloor() int64 {
	h := new(latHist)
	for range 10_000 {
		t := time.Now()
		h.record(time.Since(t))
	}
	return h.quantile(0.5)
}

// meanStddev returns the mean and the sample standard deviation.
func meanStddev(xs []float64) (mean, sd float64) {
	for _, x := range xs {
		mean += x
	}
	mean /= float64(len(xs))
	if len(xs) < 2 {
		return mean, 0
	}
	for _, x := range xs {
		sd += (x - mean) * (x - mean)
	}
	return mean, math.Sqrt(sd / float64(len(xs)-1))
}

// testMarkets are the benchmark books at test size.
func testMarkets() []market {
	var ms []market
	for _, kind := range []string{"uniform", "dims", "skewed", "hot"} {
		m := newMarket(kind, 20_000)
		m.symbols, m.ticks = 50, 100_000
		ms = append(ms, m)
	}
	return ms
}

// TestMarketDeterministic: the same seed must give the same book, tape and
// oracle, or two benchmark runs are not measuring the same thing.
func TestMarketDeterministic(t *testing.T) {
	for _, m := range testMarkets() {
		a, b := m.generate(1), m.generate(1)
		if a.wantFires != b.wantFires || !slices.Equal(a.book, b.book) || !slices.Equal(a.tape, b.tape) ||
			!slices.Equal(a.tapeSym, b.tapeSym) {
			t.Errorf("%s: two generations with one seed differ", m.name)
		}
	}
}

// TestMarketShape pins what the model promises: targets that do not pile up
// on shared prices, prices that move both ways, a book that neither empties
// nor sits idle, and the popularity each market is named for.
func TestMarketShape(t *testing.T) {
	for _, m := range testMarkets() {
		sc := m.generate(1)
		type level struct {
			sym   string
			price Price
		}
		levels := make(map[level]struct{}, len(sc.book))
		onFirst := 0
		for _, a := range sc.book {
			levels[level{a.Symbol, a.TargetPrice}] = struct{}{}
			if a.Symbol == sc.syms[0].name {
				onFirst++
			}
		}
		if distinct := float64(len(levels)) / float64(len(sc.book)); distinct < 0.99 {
			t.Errorf("%s: only %.1f%% of targets are distinct prices", m.name, 100*distinct)
		}
		if frac := float64(sc.wantFires) / float64(len(sc.book)); frac < 0.10 || frac > 0.60 {
			t.Errorf("%s: the tape fires %.0f%% of the book, want 10–60%%", m.name, 100*frac)
		}
		up, down := 0, 0
		prev := make(map[uint32]Price)
		for i, tk := range sc.tape {
			sym := sc.tapeSym[i]
			if p, ok := prev[sym]; ok && tk.Last > p {
				up++
			} else if ok && tk.Last < p {
				down++
			}
			prev[sym] = tk.Last
		}
		if ratio := float64(up) / float64(up+down); ratio < 0.45 || ratio > 0.55 {
			t.Errorf("%s: %.0f%% of moves are up, want a two-way walk", m.name, 100*ratio)
		}
		share := float64(onFirst) / float64(len(sc.book))
		switch {
		case m.hot > 0 && math.Abs(share-m.hot) > 0.02:
			t.Errorf("%s: hot symbol holds %.0f%% of the book, want %.0f%%", m.name, 100*share, 100*m.hot)
		case m.zipf > 0 && share < 0.15:
			t.Errorf("%s: top symbol holds %.0f%% of the book, want a skew", m.name, 100*share)
		case m.hot == 0 && m.zipf == 0 && share > 0.05:
			t.Errorf("%s: one symbol holds %.0f%% of a uniform book", m.name, 100*share)
		}
	}
}

// TestMarketOracleMatchesEngine is the ground truth behind every replay
// benchmark: fed through the harness's own feed loops, the engine must fire
// exactly the alerts the oracle predicts and drop none.
func TestMarketOracleMatchesEngine(t *testing.T) {
	for _, m := range testMarkets() {
		sc := m.generate(1)
		for _, mode := range []string{"one goroutine", "four goroutines", "timed"} {
			e := sc.newEngine(t, sc.wantFires)
			c := consume(e.Triggers(), nil)
			var cursor atomic.Int64
			switch mode {
			case "one goroutine":
				sc.replay(e.Match, 1, &cursor)
			case "four goroutines":
				sc.replay(e.Match, 4, &cursor)
			default:
				if fires, _ := sc.replayTimed(e, time.Now(), new(latHist), &cursor); fires != int64(sc.wantFires) {
					t.Errorf("%s, %s: feed loop counted %d fires, oracle predicted %d", m.name, mode, fires, sc.wantFires)
				}
			}
			if got := c.finish(); got != int64(sc.wantFires) {
				t.Errorf("%s, %s: engine fired %d, oracle predicted %d", m.name, mode, got, sc.wantFires)
			}
			if d := e.Triggers().Dropped(); d != 0 {
				t.Errorf("%s, %s: %d triggers dropped", m.name, mode, d)
			}
			e.Close()
		}
	}
}

// TestChurnAccounting checks the books of a replay under churn, where no
// oracle exists: every alert loaded or added is still live, fired, or
// cancelled — nothing else.
func TestChurnAccounting(t *testing.T) {
	sc := testMarkets()[0].generate(1)
	e := sc.newEngine(t, len(sc.book)+1<<20)
	defer e.Close()
	c := consume(e.Triggers(), nil)
	var cursor atomic.Int64
	ch := sc.churn(e, 200_000, &cursor)
	for range 20 { // long enough for the churner's millisecond batches to land
		cursor.Store(0)
		sc.replay(e.Match, 2, &cursor)
	}
	ch.finish()
	fired := c.finish()
	e.Sync()
	if ch.err != nil {
		t.Fatal(ch.err)
	}
	if ch.upserts == 0 || ch.cancels == 0 {
		t.Fatalf("churn did nothing: %d upserts, %d cancels", ch.upserts, ch.cancels)
	}
	want := int64(len(sc.book)) + ch.upserts - ch.cancels - fired
	if live := int64(e.Stats().Live); live != want {
		t.Fatalf("live = %d, want %d (%d loaded + %d added - %d cancelled - %d fired)",
			live, want, len(sc.book), ch.upserts, ch.cancels, fired)
	}
}

// TestLatHist checks the histogram against exact quantiles of a known set.
func TestLatHist(t *testing.T) {
	for v := range uint64(1 << 16) { // every bucket boundary in range
		if i := histIndex(v); int64(v) > histUpper(i) || (i > 0 && int64(v) <= histUpper(i-1)) {
			t.Fatalf("value %d landed in bucket %d (top %d)", v, i, histUpper(i))
		}
	}
	h := new(latHist)
	const n = 100_000
	for i := 1; i <= n; i++ {
		h.record(time.Duration(i * 37)) // 37 ns … 3.7 ms
	}
	if h.min != 37 || h.max != n*37 {
		t.Fatalf("min, max = %d, %d; want 37, %d", h.min, h.max, n*37)
	}
	for _, q := range []float64{0.5, 0.99, 0.999, 1} {
		exact := math.Ceil(q*n) * 37
		if got := float64(h.quantile(q)); got < exact || got > exact*1.032 {
			t.Errorf("quantile(%v) = %.0f, want %.0f to +3.2%%", q, got, exact)
		}
	}
}
