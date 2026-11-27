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
| SweepHold100k | 33.57 | 12.37 | 6.109 |
| SweepHold1M | 50.42 | 11.40 | 8.068 |
| SweepHold5M | 32.80 | 10.64 | 6.066 |
| SweepHold100kDims | 120.9 | 33.93 | 15.59 |
| SweepHold1MDims | 163.0 | 40.62 | 17.20 |
| SweepHold5MDims | 188.3 | 48.11 | 19.92 |

## Sweep (fires proportional to population, 50–70%)

| Benchmark | g1 ns/op | g4 ns/op | g12 ns/op |
|---|---:|---:|---:|
| Sweep100k | 29.19 | 10.09 | 6.805 |
| Sweep1M | 83.62 | 20.13 | 11.45 |
| Sweep5M | 225.2 | 63.51 | 45.49 |
| Sweep100kDims | 120.7 | 34.96 | 17.58 |
| Sweep1MDims | 270.9 | 70.04 | 50.37 |
| Sweep5MDims | 590.2 | 113.3 | 63.97 |

## Tick overhead (a tick that crosses nothing; 100k alerts, 500 symbols)

```
go test ./engine -run '^$' -bench='MatchIdle' -count=3
```

| Benchmark | ns/op | |
|---|---:|---|
| MatchIdle | 12.76 | one goroutine, rotating over the symbols |
| MatchIdleSameSymbol | 2.972 | 12 goroutines ticking one symbol |

Interleaved against the build before these three changes, same machine
state: MatchIdle 54 → 15, MatchIdleSameSymbol 39 → 3.5.

- a tick loads the snapshot pointer and nothing else — reader pinning wrote
  one shared counter per tick, so a hot symbol ran no faster on twelve cores
  than on one;
- `Match` takes a resolved symbol id instead of hashing a string per tick;
- a tick that crosses neither edge of a tree never calls into its scan.

## Control plane

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| Upsert | 545.2 | 1393 | 1 |
| UpsertReplace | 472.1 | 1250 | 1 |
| UpsertParallel | 661.4 | 1593 | 1 |
| Cancel | 351.7 | 628 | 0 |
| FireRemoval | 29.50 | 0 | 0 |
| SyncLatency | 8064 | 18575 | 10 |

UpsertParallel serializes on the single engine mutex, so 12 goroutines yield ~1.5M ops/s aggregate vs ~1.8M single-goroutine.

## Mutation queue

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| MutQMutex | 17.87 | 0 | 0 |
| MutQMutexContended | 36.12 | 0 | 0 |
| MutQChan | 60.57 | 0 | 0 |
| MutQChanContended | 71.59 | 0 | 0 |
| MutQUMPSC | 73.10 | 0 | 0 |
| MutQUMPSCContended | 84.03 | 62 | 0 |
