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
| SweepHold100k | 74.12 | 21.69 | 11.17 |
| SweepHold1M | 91.55 | 20.51 | 10.67 |
| SweepHold5M | 96.29 | 24.08 | 9.782 |
| SweepHold100kDims | 139.7 | 45.96 | 17.70 |
| SweepHold1MDims | 162.7 | 44.04 | 27.59 |
| SweepHold5MDims | 253.2 | 44.51 | 19.93 |

## Sweep (fires proportional to population, 50–70%)

| Benchmark | g1 ns/op | g4 ns/op | g12 ns/op |
|---|---:|---:|---:|
| Sweep100k | 89.72 | 23.33 | 9.474 |
| Sweep1M | 126.0 | 27.66 | 13.71 |
| Sweep5M | 261.6 | 65.43 | 41.15 |
| Sweep100kDims | 142.3 | 44.87 | 20.60 |
| Sweep1MDims | 281.7 | 71.84 | 48.63 |
| Sweep5MDims | 578.1 | 115.3 | 65.13 |

## Control plane

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| Upsert | 524.0 | 1378 | 1 |
| UpsertReplace | 475.5 | 1336 | 1 |
| UpsertParallel | 626.7 | 1546 | 1 |
| Cancel | 319.9 | 500 | 0 |
| FireRemoval | 28.97 | 0 | 0 |
| SyncLatency | 8632 | 18346 | 10 |

UpsertParallel serializes on the single engine mutex, so 12 goroutines yield ~1.6M ops/s aggregate vs ~1.9M single-goroutine.

## Mutation queue

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| MutQMutex | 17.87 | 0 | 0 |
| MutQMutexContended | 36.12 | 0 | 0 |
| MutQChan | 60.57 | 0 | 0 |
| MutQChanContended | 71.59 | 0 | 0 |
| MutQUMPSC | 73.10 | 0 | 0 |
| MutQUMPSCContended | 84.03 | 62 | 0 |
