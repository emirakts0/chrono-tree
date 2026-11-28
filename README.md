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
[![btree](https://img.shields.io/badge/B--Tree-tidwall%2Fbtree%20v2-CA2159)](https://github.com/tidwall/btree)

</div>

## Overview

> chrono-tree is a pure Go engine library that holds millions of live price
> alerts and evaluates them against a continuous tick stream. The hot path
> never allocates and never blocks: a tick compares its prices to the nearest
> unfired targets of its symbol, walks a B-tree only when it reaches one,
> and fires winners through a single CAS. Alerts are terminal once triggered —
> one alert, one trigger.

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
        EDGE["Edge Check<br/>nearest unfired target per tree<br/>2 compares per quote field<br/>most ticks end here"]
        TREES["8 B-Trees per symbol<br/>4 price types × 2 directions<br/>key: (dims, price, id, handout)<br/>scan: tick price → edge"]
        CAS["Exactly-Once Gate<br/>validity window → CAS<br/>ACTIVE → TRIGGERED"]
        RING["Trigger Ring<br/>lock-free · bounded<br/>batched push · drop-and-count"]
        IN --> SNAP --> EDGE --> TREES --> CAS --> RING
    end

    subgraph CP["CONTROL PLANE · single writer"]
        direction TB
        API["Upsert / Cancel /<br/>SetStatus / Sync"]
        MQ["Mutation Queue<br/>lossless · unbounded<br/>chunked MPSC<br/>chunk pool ≤ 64"]
        FL["Flusher<br/>COW clone · range delete<br/>atomic publish"]
        API --> MQ --> FL
    end

    subgraph HK["HOUSEKEEPING"]
        direction TB
        EXQ["Expiry Commands<br/>lossless · unbounded"]
        RP["Reaper<br/>expiry sweep · slot recycle"]
        EXQ --> RP
    end

    OUT["Consumer<br/>Pop / PopBatch / Ready"]

    T -- "Match(sid, tick)" --> IN
    RING --> OUT
    FL -. "atomic publish" .-> SNAP
    CAS -. "fired span (one removal per scan)" .-> MQ
    RP -. "expiry removals" .-> MQ
    API -. "register / dereg (expQ)" .-> EXQ
    FL -. "deregs (expQ)" .-> EXQ

    classDef input fill:#FFDE17,stroke:#111,stroke-width:2px,color:#111
    classDef data fill:#69D2E7,stroke:#111,stroke-width:2px,color:#111
    classDef control fill:#FF6B6B,stroke:#111,stroke-width:2px,color:#111
    classDef house fill:#BDE399,stroke:#111,stroke-width:2px,color:#111
    classDef comp fill:#ffffff,stroke:#111,stroke-width:1px,color:#111

    class T input
    class IN,SNAP,EDGE,TREES,CAS,RING data
    class API,MQ,FL control
    class EXQ,RP house
    class OUT comp

    style DP fill:#E8F7FB,stroke:#111,stroke-width:2px,color:#111
    style CP fill:#FFE9E7,stroke:#111,stroke-width:2px,color:#111
    style HK fill:#F0FAE9,stroke:#111,stroke-width:2px,color:#111
```

One package, no network, no I/O — everything follows one decision:
**readers never mutate the index.**

- **Index** — each alert is a 64-byte, pointer-free record stored *by value*
  in a [`tidwall/btree`](https://github.com/tidwall/btree) v2 table keyed by
  `(dims, price, id)`, with the slot handout as identity tie-break:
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
  span to the flusher. The flusher cuts each run of consecutive fired entries
  out of the tree with one range delete — a burst's cleanup drops whole nodes
  instead of copying and emptying them. Upserts gate, intern, enqueue, and
  publish under one lock — a removal never overtakes the insert it targets.
- **Edges** — every tree carries an edge: the nearest target no tick has
  consumed yet. A tick that has not reached it touches no tree — two compares
  per quote field. One that has finds its price in the tree with a single
  keyed descent, walks back to the edge by position firing what is live, and
  moves the edge to the first target it did not reach, so neither the fired
  backlog still awaiting the flusher nor the empty stretch up to the next
  target is ever walked again. Scans run from the tick's price towards the
  edge, so concurrent scans of one tree start apart instead of contending
  for the same alerts in step. An insert pulls the edge back over the new
  target.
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
go test ./engine -run '^$' -bench 'Replay|Churn|TickLatency' -benchtime=5x -count=3 -timeout 240m
go test ./engine -run '^$' -bench 'Burst' -benchtime=50x -count=3
go test ./engine -run '^$' -bench 'Activation' -benchtime=50000x -count=3
go test ./engine -run '^$' -bench 'Memory' -benchtime=3x -count=3
go test ./engine -run '^$' -bench 'Upsert|Cancel|SyncLatency|MatchIdle|FiredSpanRemoval|MutQ' -benchmem -count=3
```

AMD Ryzen 5 5600H (6 cores / 12 threads; 12 procs is SMT), Linux/amd64,
go1.27.4. Medians of three runs; the full tables, the method and the spread
are in **[BENCHMARKS.md](BENCHMARKS.md)**.

Every session replays the same market: prices in base units at 8–18 decimals,
each symbol on a random walk, 500 symbols mixed on one 2M-tick tape, bid, ask,
mid and last on every tick, alert targets crowding around the spot. A session
counts only after it is verified — against an exact oracle on a static book,
against the alert ledger under churn, and for zero dropped triggers.

> `Match` never allocates — pinned by `TestMatchZeroAllocs`/`TestMatchDimsZeroAllocs`.

Tick throughput, wall-clock ns per tick with the whole engine on 1, 4 or 12
cores (± is the session-to-session deviation):

| book | 1 proc | 4 procs | 12 procs |
|---|---:|---:|---:|
| 100k alerts | 46 ±7% | 11 ±4% | **5.9 ±1%** |
| 1M alerts | 119 ±1% | 27 ±1% | **16 ±5%** |
| 5M alerts | 317 ±2% | 69 ±1% | **37 ±1%** |
| 1M, two match dims | 306 ±2% | 55 ±1% | **29 ±4%** |
| 1M, a few popular symbols | 93 ±6% | 20 ±1% | **11 ±1%** |
| 1M, 90% on one symbol | 75 ±6% | 17 ±2% | **11 ±1%** |
| 1M, 0.7–0.9M adds and cancels per second | 152 ±9% | 29 ±3% | **18 ±4%** |

One tick and what follows it, on the 1M book:

| | p50 | p99 | p99.9 | worst |
|---|---:|---:|---:|---:|
| a `Match` call (includes a 30 ns clock read) | 50 ns | 2.0 µs | 4.9 µs | 0.82 ms |
| tick to trigger, consumer parked on `Ready` | 35 µs | 88 µs | 2.1 ms | 4.6 ms |
| `Upsert` to matchable, quiet engine | 5.4 µs | 15 µs | 29 µs | 0.40 ms |
| `Upsert` to matchable, under tick and churn load | 17 µs | 0.41 ms | 1.1 ms | 131 ms |

- **A tick that reaches no target** costs 15 ns (21 ns carrying all four
  quote fields) — 98.9% of the ticks on the 100k book.
- **A fire** costs 29–33 ns per alert when one tick fires 1k–100k of them, and
  163–217 ns more for the flusher to unindex it.
- **A resting alert** costs 261 bytes of heap on the 1M book (299 with a
  deadline), 215 on the 5M book.

---

<p align="center">
  <a href="mailto:emirakts00@gmail.com">emirakts00@gmail.com</a>
</p>
