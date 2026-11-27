# Benchmarks

AMD Ryzen 5 5600H (6 cores / 12 threads; g12 is SMT), Linux/amd64, go1.27.0.
Medians of `count=3`. The hot path allocates nothing; Upsert is 1 alloc/op.

```
go test ./engine -run '^$' -bench='SweepHold(100k|1M|5M)(Dims)?$' -benchtime=1x -benchmem -count=3
go test ./engine -run '^$' -bench='Sweep(100k|1M|5M)(Dims)?$'    -benchtime=1x -benchmem -count=3
go test ./engine -run '^$' -bench='Upsert|Cancel|FireRemoval|SyncLatency|MutQ' -benchmem -count=3
```

## SweepHold (fires pinned at 50k, population scales 100k → 5M)

| Benchmark | g1 ns/op | g4 ns/op | g12 ns/op |
|---|---:|---:|---:|
| SweepHold100k | 34 | 12 | 6 |
| SweepHold1M | 50 | 11 | 8 |
| SweepHold5M | 33 | 11 | 6 |
| SweepHold100kDims | 121 | 34 | 16 |
| SweepHold1MDims | 163 | 41 | 17 |
| SweepHold5MDims | 188 | 48 | 20 |

## Sweep (fires proportional to population, 50–70%)

| Benchmark | g1 ns/op | g4 ns/op | g12 ns/op |
|---|---:|---:|---:|
| Sweep100k | 29 | 10 | 7 |
| Sweep1M | 84 | 20 | 11 |
| Sweep5M | 225 | 64 | 45 |
| Sweep100kDims | 121 | 35 | 18 |
| Sweep1MDims | 271 | 70 | 50 |
| Sweep5MDims | 590 | 113 | 64 |

## Tick overhead (a tick that crosses nothing; 100k alerts, 500 symbols)

```
go test ./engine -run '^$' -bench='MatchIdle' -count=3
```

| Benchmark | ns/op | |
|---|---:|---|
| MatchIdle | 13 | one goroutine, rotating over the symbols |
| MatchIdleSameSymbol | 3 | 12 goroutines ticking one symbol |

Interleaved against the build before these three changes, same machine
state: MatchIdle 54 → 15, MatchIdleSameSymbol 39 → 4.

- a tick loads the snapshot pointer and nothing else — reader pinning wrote
  one shared counter per tick, so a hot symbol ran no faster on twelve cores
  than on one;
- `Match` takes a resolved symbol id instead of hashing a string per tick;
- a tick that crosses neither edge of a tree never calls into its scan.

## Fired-span removal (flusher; 1M alerts in one tree)

```
go test ./engine -run '^$' -bench='FiredSpanRemoval' -benchtime=20x -benchmem
```

One tick fires `k` alerts at the low end of the tree; timed from the tick's
return to a `Sync` barrier, so it is the flusher unindexing the span (tree
delete, slot retire, ledger cleanup). `holes` pauses every 100th alert in the
span: the fired entries form runs of 99 instead of one.

| Span | per span | ns/alert | B/op | before: per span | B/op |
|---|---:|---:|---:|---:|---:|
| k1 | ~21 µs | — | 22 KB | ~21 µs | 22 KB |
| k16 | ~21 µs | — | 19 KB | ~25 µs | 21 KB |
| k1000 | 209 µs | 209 | 110 KB | 653 µs | 327 KB |
| k100000 | 23.8 ms | 238 | 10.0 MB | 63.2 ms | 32.6 MB |
| k1000/holes | 285 µs | 288 | 191 KB | 624 µs | 323 KB |
| k100000/holes | 27.2 ms | 274 | 16.6 MB | 62.0 ms | 32.4 MB |

"Before" is the build that deleted fired entries one by one, interleaved on
the same machine state. Two changes, measured separately on the 100k span:

- the flusher cuts each run of consecutive fired entries with one range
  delete (63 → 30 ms): the tree's share went from ~36 ms to ~0.1 ms, because
  whole nodes are dropped instead of copied and emptied;
- a retired slot is a 16-byte pointer-free record parked once per batch
  (30 → 24 ms): the list of slots awaiting recycle holds every removal of the
  last two reaper intervals, and at 32 bytes with a pointer each its growth
  and its GC scan were the next largest cost. One lock per batch instead of
  one per slot is ~4% of that on its own.

What remains per alert is mostly the ledger lookup. Small spans are the fixed
cost of a flusher round (wake-up, copying the path to the leaf) and move with
the noise; runs shorter than four entries are still deleted one by one, which
is as fast at that length.

## Control plane

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| Upsert | 545 | 1393 | 1 |
| UpsertReplace | 472 | 1250 | 1 |
| UpsertParallel | 661 | 1593 | 1 |
| Cancel | 352 | 628 | 0 |
| FireRemoval | 30 | 0 | 0 |
| SyncLatency | 8064 | 18575 | 10 |

UpsertParallel serializes on the single engine mutex, so 12 goroutines yield ~1.5M ops/s aggregate vs ~1.8M single-goroutine.

## Mutation queue

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| MutQMutex | 18 | 0 | 0 |
| MutQMutexContended | 36 | 0 | 0 |
| MutQChan | 61 | 0 | 0 |
| MutQChanContended | 72 | 0 | 0 |
| MutQUMPSC | 73 | 0 | 0 |
| MutQUMPSCContended | 84 | 62 | 0 |
