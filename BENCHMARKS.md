# Benchmarks

AMD Ryzen 5 5600H (6 cores / 12 threads; 12 procs is SMT), Linux/amd64,
go1.27.4, a laptop with other programs running. Every figure is the median of
three runs (`-count=3`). For the session benchmarks each run averages five
sessions, and **±** is how much those sessions differed from one another
within a run (`stddev-%`).

```
go test ./engine -run '^$' -bench 'Replay|Churn|TickLatency' -benchtime=5x -count=3 -timeout 240m
go test ./engine -run '^$' -bench 'Burst'      -benchtime=50x    -count=3
go test ./engine -run '^$' -bench 'Activation' -benchtime=50000x -count=3
go test ./engine -run '^$' -bench 'Memory'     -benchtime=3x     -count=3
go test ./engine -run '^$' -bench 'Upsert|Cancel|SyncLatency|MatchIdle|FiredSpanRemoval|MutQ' -benchmem -count=3
```

`-short` skips books over 200k alerts; the 5M book peaks at about 5 GB
resident. Do not pass `-cpu`: with `b.Loop`,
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
| uniform, 100k alerts | 0.015 | 46 ±7% | 11 ±4% | 5.9 ±1% |
| uniform, 1M | 0.148 | 119 ±1% | 27 ±1% | 16 ±5% |
| uniform, 5M | 0.741 | 317 ±2% | 69 ±1% | 37 ±1% |
| dims, 100k | 0.015 | 99 ±1% | 24 ±3% | 11 ±1% |
| dims, 1M | 0.144 | 306 ±2% | 55 ±1% | 29 ±4% |
| skewed, 1M | 0.139 | 93 ±6% | 20 ±1% | 11 ±1% |
| hot, 1M | 0.154 | 75 ±6% | 17 ±2% | 11 ±1% |

`feed-ns/tick`, printed beside each result, is the benchmark's own share: the
same loop with `Match` replaced by a function that only reads the tick. It is
about 4 ns on one proc and 2 ns on four or twelve.

What a tick costs depends on what it does. On the uniform 100k book, fed from
one goroutine, 98.9% of ticks reach no target and end at the edge check
(15–21 ns, see `MatchIdle`), and 1.1% fire, at about 0.8 µs each. A scan
that fires nothing is under 0.02% of ticks: the edge sits on the nearest
unfired target, so a new session high or low that reaches none walks no
tree. The rest of the one-proc figure is the flusher unindexing each fire on
the same core.

On the 5M book a tick fires 0.74 alerts on average, five times the 1M book:
most of its cost is firing and unindexing, not finding.

## Churn — ticks while alerts are added and cancelled

The uniform 1M book, with a control-plane goroutine adding alerts around the
tape's current price and cancelling resting ones at a fixed rate (half
upserts, half cancels).

| Target rate | reached, 1 / 4 / 12 procs | 1 proc | 4 procs | 12 procs |
|---|---:|---:|---:|---:|
| none (Replay) | — | 119 ±1% | 27 ±1% | 16 ±5% |
| 100k mutations/s | 100k / 99k / 98k | 129 ±5% | 28 ±1% | 16 ±5% |
| 1M mutations/s | 925k / 765k / 691k | 152 ±9% | 29 ±3% | 18 ±4% |

On one proc the flusher applies the mutations on the feed's own core: +9% at
100k mutations per second, +28% at 0.9M. On four or twelve the difference
from the static book is 2 ns or less.

## TickLatency — one tick, timed

Every `Match` of a session, timed from one feed goroutine: service time, not
queueing — the tape is replayed back to back. Each figure includes one clock
read, 30 ns here (`clock-ns`), and the clock moves in 10 ns steps.

| Book | min | p50 | p99 | p99.9 | max | ns/fire |
|---|---:|---:|---:|---:|---:|---:|
| uniform, 100k | 40 ns | 50 ns | 0.42 µs | 1.6 µs | 0.10 ms | 599 |
| uniform, 1M | 40 ns | 50 ns | 2.0 µs | 4.9 µs | 0.82 ms | 379 |
| skewed, 1M | 40 ns | 50 ns | 1.2 µs | 5.8 µs | 0.13 ms | 264 |
| hot, 1M | 40 ns | 50 ns | 0.16 µs | 6.3 µs | 0.12 ms | 159 |
| uniform, 1M, 100k mutations/s | 40 ns | 50 ns | 2.0 µs | 5.2 µs | 0.80 ms | 413 |

`ns/fire` is the time spent in the ticks that fired, per alert fired — the
scan, the CAS and the trigger push. It falls as a tick fires more alerts at
once.

From a tick's arrival to its trigger in the hands of a consumer parked on
`Ready` (`trig-*`):

| Book | min | p50 | p99 | p99.9 | max |
|---|---:|---:|---:|---:|---:|
| uniform, 100k | 0.34 µs | 37 µs | 117 µs | 123 µs | 0.17 ms |
| uniform, 1M | 0.42 µs | 35 µs | 88 µs | 2.1 ms | 4.6 ms |
| skewed, 1M | 0.40 µs | 38 µs | 100 µs | 0.18 ms | 0.67 ms |
| hot, 1M | 0.42 µs | 43 µs | 111 µs | 0.88 ms | 2.0 ms |
| uniform, 1M, 100k mutations/s | 0.39 µs | 34 µs | 104 µs | 1.5 ms | 2.8 ms |

The median is the Go scheduler waking a parked goroutine on another core,
not the queue: a consumer that is already draining sees the minimum.

## Burst — one tick fires many

A sudden move on one symbol: a single tick jumps over the nearest alerts of a
1M-alert book and fires them all.

| Alerts fired | the `Match` call | fire, per alert | delivered, per alert | unindexed, per alert |
|---|---:|---:|---:|---:|
| 1k | 31 µs | 31 ns | 74 ns | 207 ns |
| 10k | 0.29 ms | 29 ns | 33 ns | 163 ns |
| 100k | 3.3 ms | 33 ns | 33 ns | 217 ns |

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
| idle | 3.1 µs | 5.4 µs | 15 µs | 29 µs | 0.40 ms |
| load | 3.8 µs | 17 µs | 0.41 ms | 1.1 ms | 131 ms |

## Memory — what a resting alert costs

Growth from an empty engine to a loaded, settled one, per alert, on the
uniform book. `heap` is live heap after a collection; `held` is what the
process keeps from the OS after returning what it can, which adds allocator
fragmentation, GC metadata and the mutation queue's recycled chunks (up to
23 MB, whatever the book size).

| Book | heap B/alert | held B/alert | bulk load |
|---|---:|---:|---:|
| 100k alerts | 446 | 600 | 2.0 µs/alert |
| 100k, every alert expiring | 482 | 616 | 2.1 µs/alert |
| 1M alerts | 261 | 335 | 2.9 µs/alert |
| 1M, every alert expiring | 299 | 378 | 3.0 µs/alert |
| 5M alerts | 215 | 269 | 4.6 µs/alert |
| 5M, every alert expiring | 254 | 307 | 4.6 µs/alert |

The smaller books cost more per alert because they are spread thin: 500
symbols with eight trees each leaves about 25 alerts per tree at 100k, 250
at 1M and 1250 at 5M, and a tree's fixed cost is shared by fewer alerts.

## Tick overhead (a tick that crosses nothing; 100k alerts, 500 symbols)

| Benchmark | ns/op | |
|---|---:|---|
| MatchIdle/quotes=last | 15 | one goroutine, rotating over the symbols, last only |
| MatchIdle/quotes=all | 21 | the same, carrying bid, ask, mid and last |
| MatchIdleSameSymbol | 3 | 12 goroutines ticking one symbol |

`quotes=all` came out between 21 and 27 ns across builds with identical
`Match` machine code: at this size the figure moves with where the linker
places the loop.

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
| k=1000 | 155 µs | 155 | 86 KB |
| k=100000 | 21.5 ms | 215 | 7.4 MB |
| k=1000/holes | 192 µs | 194 | 165 KB |
| k=100000/holes | 24.6 ms | 249 | 14.6 MB |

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
| Upsert | 512 | 1450 | 1 |
| UpsertReplace | 464 | 1476 | 1 |
| UpsertParallel | 624 | 1553 | 1 |
| Cancel | 289 | 799 | 0 |
| SyncLatency | 4491 | 8458 | 8 |

UpsertParallel serializes on the single engine mutex: 12 goroutines reach
about 1.6M inserts/s together, one reaches about 2.0M. `B/op` is mostly the
flusher's copy-on-write garbage, which the benchmark's window catches.

## Mutation queue

The engine's queue (a mutex over recycled chunks) against a channel and an
unbounded lock-free MPSC queue, one producer or four contending.

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| MutQMutex | 17 | 0 | 0 |
| MutQMutexContended | 32 | 0 | 0 |
| MutQChan | 59 | 0 | 0 |
| MutQChanContended | 70 | 0 | 0 |
| MutQUMPSC | 76 | 0 | 0 |
| MutQUMPSCContended | 86 | 65 | 0 |
