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
| SweepHold100k | 68.58 | 20.92 | 18.95 |
| SweepHold1M | 78.88 | 21.39 | 16.52 |
| SweepHold5M | 89.63 | 22.99 | 15.07 |
| SweepHold100kDims | 134.0 | 44.22 | 20.76 |
| SweepHold1MDims | 193.8 | 40.92 | 23.68 |
| SweepHold5MDims | 225.2 | 45.33 | 24.30 |

## Sweep (fires proportional to population, 50–70%)

| Benchmark | g1 ns/op | g4 ns/op | g12 ns/op |
|---|---:|---:|---:|
| Sweep100k | 78.38 | 22.91 | 20.47 |
| Sweep1M | 161.5 | 73.82 | 77.73 |
| Sweep5M | 493.8 | 296.5 | 314.4 |
| Sweep100kDims | 146.6 | 41.96 | 28.05 |
| Sweep1MDims | 292.3 | 136.9 | 113.8 |
| Sweep5MDims | 853.2 | 391.0 | 416.5 |

## Control plane

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| Upsert | 544.3 | 1401 | 1 |
| UpsertReplace | 482.8 | 1339 | 1 |
| UpsertParallel | 680.5 | 1602 | 1 |
| Cancel | 336.2 | 494 | 0 |
| FireRemoval | 33.29 | 0 | 0 |
| SyncLatency | 9302 | 18245 | 10 |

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
