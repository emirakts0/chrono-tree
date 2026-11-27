<h1 align="center">chrono-tree</h1>

<p align="center">
  An in-memory price-alert engine for markets. Register "BTCUSDT ask ≥ 65000",
  feed it ticks, and matching alerts fire exactly once — allocation-free,
  at millions of concurrent alerts.
</p>

<p align="center">
  Built for crypto-style markets: high tick rates, sub-cent precision
  (8–18 decimals), venues and book tiers as match dimensions.
</p>

<div align="center">

[![Go](https://img.shields.io/badge/Go-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![btype](https://img.shields.io/badge/B--Tree-tidwall%2Fbtype-CA2159)](https://github.com/tidwall/btype)

</div>

## Overview

> chrono-tree is a pure Go engine library that holds millions live price alerts
> and evaluates them against a continuous tick stream. The hot path never
> allocates and never blocks: a tick descends two B-trees for its symbol,
> touches only entries in range, and fires winners through a single CAS.
> Alerts are terminal once triggered — one alert, one trigger.

## Features

- **Zero-Allocation Matching** — a tick touches only its own symbol's trees, so per-tick cost stays nearly flat into the millions of alerts; the hot path allocates nothing, pinned by tests.
- **Exact Integer Prices** — no floats: prices are `int64` base units (`"12.34"` = `1234`); conversion accepts only exactly representable values.
- **Partitioned B-Tree Index** — trees are partitioned per symbol, price type, and direction: every entry a scan visits qualifies by construction.
- **Copy-on-Write Snapshots** — mutations apply to tree copies and publish with a single atomic store; ticks never block writers, writers never block ticks.
- **Exactly-Once Firing** — the ACTIVE → TRIGGERED transition is one CAS on a per-alert slot; concurrent ticks and stale snapshots cannot double-fire.
- **Up to 8 Match Dimensions** — caller-owned values (venue, book tier) fold into the tree key; a fire requires exact equality across all of them.

## Architecture

```mermaid
flowchart LR
    T["Market Tick"]

    subgraph DP["DATA PLANE · non-blocking hot path"]
        direction TB
        IN["Symbol id<br/>resolved once · Symbol()"]
        SNAP["Snapshot Load<br/>atomic.Pointer · read-only"]
        TREES["8 B-Trees per symbol<br/>4 price types × 2 directions<br/>key: (dims, price, id, idx)<br/>GTE descends · LTE ascends"]
        CAS["Exactly-Once Gate<br/>validity window → CAS<br/>ACTIVE → TRIGGERED"]
        RING["Trigger Queue<br/>bounded · drop-and-count"]
        IN --> SNAP --> TREES --> CAS --> RING
    end

    subgraph CP["CONTROL PLANE · single writer"]
        direction TB
        API["Upsert / Cancel /<br/>Pause / Sync"]
        MQ["Mutation Queue<br/>lossless · unbounded<br/>chunked MPSC<br/>chunk pool ≤ 64"]
        FL["Flusher<br/>COW clone · atomic publish"]
        API --> MQ --> FL
    end

    subgraph HK["HOUSEKEEPING"]
        direction TB
        EXQ["Expiry Commands<br/>lossless · unbounded"]
        RP["Reaper<br/>expiry sweep · slot recycle"]
        EXQ --> RP
    end

    OUT["Consumer<br/>Pop / PopBatch / C"]

    T -- "Match(sid, tick)" --> IN
    RING --> OUT
    FL -. "atomic publish" .-> SNAP
    CAS -. "removal (applied by flusher)" .-> MQ
    RP -. "expiry removals" .-> MQ
    API -. "register / dereg (expQ)" .-> EXQ
    FL -. "deregs (expQ)" .-> EXQ

    classDef input fill:#FFDE17,stroke:#111,stroke-width:2px,color:#111
    classDef data fill:#69D2E7,stroke:#111,stroke-width:2px,color:#111
    classDef control fill:#FF6B6B,stroke:#111,stroke-width:2px,color:#111
    classDef house fill:#BDE399,stroke:#111,stroke-width:2px,color:#111
    classDef comp fill:#ffffff,stroke:#111,stroke-width:1px,color:#111

    class T input
    class IN,SNAP,TREES,CAS,RING data
    class API,MQ,FL control
    class EXQ,RP house
    class OUT comp

    style DP fill:#E8F7FB,stroke:#111,stroke-width:2px,color:#111
    style CP fill:#FFE9E7,stroke:#111,stroke-width:2px,color:#111
    style HK fill:#F0FAE9,stroke:#111,stroke-width:2px,color:#111
```

One package, no network, no I/O — everything follows one decision:
**readers never mutate the index.**

- **Index** — each alert is a ~64-byte, pointer-free record stored *by value*
  in a [`tidwall/btype`](https://github.com/tidwall/btype) table keyed by
  `(dims, price, id)`, with the slot handout (`idx`) as identity tie-break:
  a delayed removal of a fired handout can never delete a same-key
  replacement's record. 8 tables per symbol (4 price types × 2 directions),
  so every visited entry qualifies by construction.
- **Publication** — upserts and cancels batch through the unbounded, lossless
  mutation queue to a single flusher, which applies them to tree copies and
  publishes with one atomic store (RCU). A tick only loads that pointer: no
  reader count, no teardown — a superseded snapshot is the GC's once the
  scans holding it return, so ticks on one symbol scale across cores and
  `Close` never waits on `Match`. Firing cannot mutate a snapshot: the
  CAS flips a status slot, and one queued removal per scan hands the fired
  span to the flusher. Until it lands, a per-snapshot edge marks how far each
  tree is already consumed, so later ticks skip the fired backlog instead of
  re-walking it. The flusher cuts each run of consecutive fired entries out
  of the tree with one range delete — a burst's cleanup drops whole nodes
  instead of copying and emptying them. Upserts gate, intern, enqueue, and publish under one lock —
  a removal never overtakes the insert it targets.
- **Delivery** — winners land on a bounded lock-free ring (`Pop` / `PopBatch`,
  parking on `Ready`); a scan hands over its fires a batch at a time, so a
  burst costs one shared write per batch instead of one per fire. A slow
  consumer means counted drops, never backpressure into `Match`.

## Usage

```
go get github.com/emir/chrono-tree/engine
```

Working examples — full cycle, control plane, match contract, trigger
delivery, match dims — live in **[examples.md](examples.md)**.

## Benchmarks

```
go test ./engine -run '^$' -bench='SweepHold(100k|1M|5M)(Dims)?$' -benchtime=1x -benchmem -count=3
go test ./engine -run '^$' -bench='Sweep(100k|1M|5M)(Dims)?$' -benchtime=1x -benchmem -count=3
go test ./engine -run '^$' -bench='Upsert' -benchmem -count=3
```

AMD Ryzen 5 5600H (6 cores / 12 threads; g12 is SMT), Linux/amd64, go1.27.0.

> `Match` never allocates — pinned by `TestMatchZeroAllocs`/`TestMatchDimsZeroAllocs`.
> Nonzero `B/op` is flusher/reaper churn that scales with fire rate, amortized
> to under one allocation per tick.

Fires pinned at 50k across all `SweepHold*` runs; population scales 100k → 5M.

| benchmark | ns/op | B/op | allocs/op | |
|---|---:|---:|---:|---|
| SweepHold100k-g1 | 34 | 8 | 0 | 100k alerts, 50k fires, no match dims |
| SweepHold100k-g4 | 12 | 8 | 0 | |
| **SweepHold100k-g12** | **6** | **5** | **0** | |
| SweepHold1M-g1 | 50 | 12 | 0 | 1M alerts, 50k fires |
| SweepHold1M-g4 | 11 | 6 | 0 | |
| **SweepHold1M-g12** | **8** | **3** | **0** | |
| SweepHold5M-g1 | 33 | 6 | 0 | 5M alerts, 50k fires |
| SweepHold5M-g4 | 11 | 9 | 0 | |
| **SweepHold5M-g12** | **6** | **2** | **0** | |
| SweepHold100kDims-g1 | 121 | 23 | 0 | SweepHold100k with 2 match dims |
| SweepHold100kDims-g4 | 34 | 26 | 0 | |
| **SweepHold100kDims-g12** | **16** | **14** | **0** | |
| SweepHold1MDims-g1 | 163 | 75 | 0 | SweepHold1M with 2 match dims |
| SweepHold1MDims-g4 | 41 | 31 | 0 | |
| **SweepHold1MDims-g12** | **17** | **11** | **0** | |
| SweepHold5MDims-g1 | 188 | 72 | 0 | SweepHold5M with 2 match dims |
| SweepHold5MDims-g4 | 48 | 30 | 0 | |
| **SweepHold5MDims-g12** | **20** | **11** | **0** | |

Sustained-load sweep (`Sweep*`): the same timeframe with fires proportional to
population (50–70%).

| benchmark | ns/op | B/op | allocs/op | |
|---|---:|---:|---:|---|
| Sweep100k-g1 | 29 | 7 | 0 | 100k alerts across 500 symbols, no match dims |
| Sweep100k-g4 | 10 | 9 | 0 | |
| **Sweep100k-g12** | **7** | **5** | **0** | |
| Sweep1M-g1 | 84 | 29 | 0 | 1M alerts across the same 500 symbols |
| Sweep1M-g4 | 20 | 9 | 0 | |
| **Sweep1M-g12** | **11** | **5** | **0** | |
| Sweep5M-g1 | 225 | 44 | 0 | 5M alerts across the same 500 symbols |
| Sweep5M-g4 | 64 | 23 | 0 | |
| **Sweep5M-g12** | **45** | **10** | **0** | |
| Sweep100kDims-g1 | 121 | 22 | 0 | Sweep100k with 2 match dims |
| Sweep100kDims-g4 | 35 | 17 | 0 | |
| **Sweep100kDims-g12** | **18** | **11** | **0** | |
| Sweep1MDims-g1 | 271 | 74 | 0 | Sweep1M with 2 match dims |
| Sweep1MDims-g4 | 70 | 58 | 0 | |
| **Sweep1MDims-g12** | **50** | **29** | **0** | |
| Sweep5MDims-g1 | 590 | 62 | 0 | Sweep5M with 2 match dims |
| Sweep5MDims-g4 | 113 | 40 | 0 | |
| **Sweep5MDims-g12** | **64** | **27** | **0** | |

Sustained-load sweep, both families: 500 symbols, 1.2M ticks per scenario,
price-band frontiers advancing.

---

<p align="center">
  <a href="mailto:emirakts00@gmail.com">emirakts00@gmail.com</a>
</p>
