# Benchmarks

AMD Ryzen 5 5600H (6 cores / 12 threads; 12 procs is SMT), Linux/amd64,
go1.27.4, a laptop with other programs running. Every figure is the median of
three runs (`-count=3`). For the session benchmarks each run averages five
sessions, and **±** is how much those sessions differed from one another
within a run (`stddev-%`).

```
go test ./engine -run '^$' -bench 'Replay|Churn|TickLatency' -benchtime=5x -count=3 -timeout 90m
go test ./engine -run '^$' -bench 'Burst'      -benchtime=50x    -count=3
go test ./engine -run '^$' -bench 'Activation' -benchtime=50000x -count=3
go test ./engine -run '^$' -bench 'Memory'     -benchtime=3x     -count=3
go test ./engine -run '^$' -bench 'Upsert|Cancel|SyncLatency|MatchIdle|FiredSpanRemoval' -benchmem -count=3
```

`-short` skips books over 200k alerts. Do not pass `-cpu`: with `b.Loop`,
go1.27's `testing` measures the first entry of a `-cpu` list at the GOMAXPROCS
left over from before and prints it under that entry's name. `Replay` and
`Churn` pin GOMAXPROCS themselves, as `procs=N` sub-benchmarks.

## The market the sessions replay

One model, in `engine/bench_market_test.go`, behind every session benchmark:

- **Prices** are base units at 8–18 decimals: spots from 1e10 to 2e18, so two
  alerts almost never share a target (over 99% distinct, pinned by
  `TestMarketShape`).
- **Each symbol's price is a random walk** — up and down, σ of 1% over the
  session. An alert can only fire on a new session high or low.
- **Targets crowd around the spot**: GTE above it, LTE below, exponentially
  denser the closer (mean distance 2%). 70% watch last; the rest are spread
  over bid, ask, mid and last.
- **The tape is one stream with the symbols mixed**, 2M ticks over 500
  symbols, every tick carrying bid, ask, mid and last.
- **Books**: `uniform` (every symbol alike), `dims` (uniform, two match dims
  in nine combinations), `skewed` (popularity ∝ 1/rank^1.2: the top symbol
  holds about a quarter of the alerts and ticks), `hot` (one symbol holds 90%
  of both).

One benchmark iteration is one whole session on a freshly loaded engine, so
`-benchtime=Nx` is the number of sessions. A session only counts once it is
verified: on a static book the engine must fire exactly what an oracle
computed from the tape; under churn every alert must be accounted for as
live, fired or cancelled; and no trigger may be dropped. The figures to read
are the custom metrics. `ns/op` is the length of a session.

## Replay — tick throughput

`ns/tick` is wall time per tick with as many feed goroutines as procs. The
cores are the engine's whole budget: on one, the feed shares it with the
flusher and the trigger consumer.

| Book | fires/tick | 1 proc | 4 procs | 12 procs |
|---|---:|---:|---:|---:|
| uniform, 100k alerts | 0.015 | 86 ±4% | 26 ±10% | 13 ±12% |
| uniform, 1M | 0.148 | 206 ±9% | 38 ±4% | 21 ±8% |
| dims, 100k | 0.015 | 177 ±1% | 46 ±2% | 23 ±2% |
| dims, 1M | 0.144 | 617 ±7% | 113 ±7% | 52 ±10% |
| skewed, 1M | 0.139 | 113 ±8% | 31 ±15% | 15 ±12% |
| hot, 1M | 0.154 | 95 ±7% | 21 ±2% | 12 ±10% |

`feed-ns/tick`, printed beside each result, is the benchmark's own share: the
same loop with `Match` replaced by a function that only reads the tick. It is
4–6 ns on one proc and 2–3 ns on four or twelve.

What a tick costs depends on what it does. On the uniform 100k book, fed from
one goroutine: 96.5% of ticks cross nothing (about 25 ns, see `MatchIdle`),
2.4% set a new session high or low and scan without finding a live target
(about 0.6 µs — one scan per quote field), and 1.1% fire (about 1.2 µs). The
rest of the one-proc figure is the flusher unindexing each fire on the same
core.

The 5M uniform book (`Replay/uniform/alerts=5M`) was not run: it needs more
free memory than this machine had.

## Churn — ticks while alerts are added and cancelled

The uniform 1M book, with a control-plane goroutine adding alerts around the
tape's current price and cancelling resting ones at a fixed rate (half
upserts, half cancels).

| Target rate | reached, 1 / 4 / 12 procs | 1 proc | 4 procs | 12 procs |
|---|---:|---:|---:|---:|
| none (Replay) | — | 206 ±9% | 38 ±4% | 21 ±8% |
| 100k mutations/s | 100k / 98k / 99k | 170 ±6% | 35 ±5% | 19 ±13% |
| 1M mutations/s | 974k / 757k / 744k | 195 ±11% | 35 ±5% | 19 ±5% |

Churn at these rates does not show in `ns/tick`: the differences from the
static book are inside the run-to-run spread.

## TickLatency — one tick, timed

Every `Match` of a session, timed from one feed goroutine: service time, not
queueing — the tape is replayed back to back. Each figure includes one clock
read, 30 ns here (`clock-ns`), and the clock moves in 10 ns steps.

| Book | min | p50 | p99 | p99.9 | max | ns/fire |
|---|---:|---:|---:|---:|---:|---:|
| uniform, 100k | 40 ns | 50 ns | 0.70 µs | 2.2 µs | 69 µs | 715 |
| uniform, 1M | 40 ns | 50 ns | 2.2 µs | 5.1 µs | 0.48 ms | 432 |
| skewed, 1M | 40 ns | 50 ns | 1.6 µs | 5.8 µs | 0.20 ms | 289 |
| hot, 1M | 40 ns | 50 ns | 0.78 µs | 6.4 µs | 0.13 ms | 179 |
| uniform, 1M, 100k mutations/s | 40 ns | 60 ns | 2.4 µs | 5.6 µs | 0.46 ms | 478 |

`ns/fire` is the time spent in the ticks that fired, per alert fired — the
scan, the CAS and the trigger push. It falls as a tick fires more alerts at
once.

From a tick's arrival to its trigger in the hands of a consumer parked on
`Ready` (`trig-*`):

| Book | min | p50 | p99 | p99.9 | max |
|---|---:|---:|---:|---:|---:|
| uniform, 100k | 0.36 µs | 38 µs | 119 µs | 129 µs | 0.84 ms |
| uniform, 1M | 0.37 µs | 36 µs | 123 µs | 1.9 ms | 3.4 ms |
| skewed, 1M | 0.35 µs | 38 µs | 107 µs | 0.52 ms | 1.1 ms |
| hot, 1M | 0.35 µs | 43 µs | 102 µs | 0.15 ms | 0.82 ms |
| uniform, 1M, 100k mutations/s | 0.40 µs | 35 µs | 107 µs | 2.2 ms | 3.6 ms |

The median is the Go scheduler waking a parked goroutine on another core,
not the queue: a consumer that is already draining sees the minimum.

## Burst — one tick fires many

A sudden move on one symbol: a single tick jumps over the nearest alerts of a
1M-alert book and fires them all.

| Alerts fired | the `Match` call | fire, per alert | delivered, per alert | unindexed, per alert |
|---|---:|---:|---:|---:|
| 1k | 30 µs | 30 ns | 74 ns | 202 ns |
| 10k | 0.30 ms | 30 ns | 34 ns | 166 ns |
| 100k | 3.3 ms | 33 ns | 34 ns | 221 ns |

Fire is the `Match` call divided by the alerts it fired. Delivered runs from
the tick's arrival to the consumer popping the last trigger. Unindexed runs
from `Match` returning to a `Sync` barrier: the flusher cutting the span out
of the tree.

## Activation — how soon a new alert can fire

From the `Upsert` call to the flusher publishing a snapshot that holds the
alert, on a 1M-alert book. `load` adds four feed goroutines replaying the
tape and 100k mutations per second ahead of the new alert in the queue.

| | min | p50 | p99 | p99.9 | max |
|---|---:|---:|---:|---:|---:|
| idle | 2.8 µs | 5.4 µs | 16 µs | 38 µs | 0.35 ms |
| load | 3.6 µs | 18 µs | 0.42 ms | 1.3 ms | 128 ms |

## Memory — what a resting alert costs

Growth from an empty engine to a loaded, settled one, per alert, on the
uniform book. `heap` is live heap after a collection; `held` is what the
process keeps from the OS after returning what it can, which adds allocator
fragmentation, GC metadata and the mutation queue's recycled chunks (up to
23 MB, whatever the book size).

| Book | heap B/alert | held B/alert | bulk load |
|---|---:|---:|---:|
| 100k alerts | 446 | 599 | 2.0 µs/alert |
| 100k, every alert expiring | 482 | 617 | 2.1 µs/alert |
| 1M alerts | 261 | 337 | 3.1 µs/alert |
| 1M, every alert expiring | 299 | 377 | 3.2 µs/alert |

The 100k book costs more per alert because it is spread thin: 500 symbols
with eight trees each leaves about 25 alerts per tree.

## Tick overhead (a tick that crosses nothing; 100k alerts, 500 symbols)

| Benchmark | ns/op | |
|---|---:|---|
| MatchIdle/quotes=last | 16 | one goroutine, rotating over the symbols, last only |
| MatchIdle/quotes=all | 21 | the same, carrying bid, ask, mid and last |
| MatchIdleSameSymbol | 4 | 12 goroutines ticking one symbol |

A tick loads the snapshot pointer and nothing else, takes a resolved symbol
id instead of hashing a string, and never calls into a scan when it crosses
neither edge of a tree. One shared write per tick would cost a hot symbol
about 4× here.

## Fired-span removal (flusher; 1M alerts in one tree)

One tick fires `k` alerts at the low end of the tree; timed from the tick's
return to a `Sync` barrier, so it is the flusher unindexing the span (tree
delete, slot retire, ledger cleanup). `holes` pauses every 100th alert in the
span: the fired entries form runs of 99 instead of one.

| Span | per span | ns/alert | B/op |
|---|---:|---:|---:|
| k=1 | 11 µs | — | 21 KB |
| k=16 | 13 µs | — | 22 KB |
| k=1000 | 161 µs | 161 | 77 KB |
| k=100000 | 21.9 ms | 219 | 6.8 MB |
| k=1000/holes | 186 µs | 188 | 157 KB |
| k=100000/holes | 24.2 ms | 244 | 14.1 MB |

Each run of consecutive fired entries leaves in one range delete, which drops
whole nodes instead of copying and emptying them, and retired slots are
16-byte pointer-free records parked once per batch. Deleting the entries one
by one took about 2.6× as long on the 100k span when the two were measured
side by side. Small spans are the fixed cost of a flusher round; runs shorter
than four entries are still deleted one by one, which is as fast at that
length.

## Control plane

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| Upsert | 566 | 1429 | 1 |
| UpsertReplace | 493 | 1453 | 1 |
| UpsertParallel | 647 | 1516 | 1 |
| Cancel | 295 | 700 | 0 |
| SyncLatency | 4882 | 8339 | 8 |

UpsertParallel serializes on the single engine mutex: 12 goroutines reach
about 1.5M inserts/s together, one reaches about 1.8M. `B/op` is mostly the
flusher's copy-on-write garbage, which the benchmark's window catches.

## Mutation queue

Not re-run with the rest; figures from the previous measurement.

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| MutQMutex | 18 | 0 | 0 |
| MutQMutexContended | 36 | 0 | 0 |
| MutQChan | 61 | 0 | 0 |
| MutQChanContended | 72 | 0 | 0 |
| MutQUMPSC | 73 | 0 | 0 |
| MutQUMPSCContended | 84 | 62 | 0 |
