# End-to-End Automated Market Making (AMM) & Backtest-to-Live Trading System

> **Key Results (Windows, MSYS2 GCC 14.2 `-std=c++23 -O3`, Invariant TSC `2.611 GHz`):**
> **976 k msg/s** deterministic replay · **454 k msg/s** live loopback UDP record · **0 heap allocations** on the hot path (enforced via global `operator new` override → `std::abort()`) · **Bit-for-bit replay match** (`0xbcfe3a8a4a488bf3 == 0xbcfe3a8a4a488bf3`) across 50,000 ITCH messages / 58,656 LOB commands · **4 existing low-latency repos** wired into one cohesive stack with a real execution feedback loop.

A unified, zero-allocation C++23 automated market making trading stack integrating four standalone systems repositories in `third_party/`:

1. **`custom-memory-allocator` (`myalloc`)** — 64-byte cache-line-aligned startup arenas, packet recorder/replayer buffers, and heap integrity verification (`my_alloc_verify_heap()`).
2. **`Lock-free-ring-buffer` (`lfq`)** — Cache-line co-located `SpscSeqRingBuffer<T, 16384>` ingress/egress/feedback queues (zero CAS, acquire/release only), L1-resident `HdrHistogram<6, 36>` (`18.5 KiB`/stage), core pinning, and serialized `rdtsc`/`rdtscp` timing.
3. **`limit-order-book-engine` (`lob`)** — `FlatTickOrderBook<65536, lob::SwissOrderMap>` (SSE2 16-wide SIMD order index, 3-level `HierarchicalBitset`, intrusive FIFO `PriceLevel` doubly-linked lists, `validate_invariants()`).
4. **`udp-binary-feed-handler` (`feed`)** — MoldUDP64 + ITCH 5.0 big-endian binary protocol, `FeedHandler` framing/sequence validation, `ItchToLobAdapter`, `ConsistentTickGenerator` (`CrossingMatch`), and RAII `UdpSocket`.

---

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Market Data Source"]
        UDP["Live Loopback UDP<br/>(MoldUDP64 + ITCH 5.0)"]
        LOG["PacketRecorder / PacketReplayer<br/>(.pktlog flat binary, myalloc)"]
    end

    subgraph FEED["1-2. Binary Feed Handler"]
        FH["FeedHandler<br/>(framing + seq + ITCH decode)"]
        AD["ItchToLobAdapter<br/>(64B ITCH -> 40B LOB)"]
        FH --> AD
    end

    subgraph CORE["3-6. Strategy & Risk Engine"]
        R1["SpscSeqRingBuffer<br/>(MarketRing, 64B slot)"]
        LOB["FlatTickOrderBook<br/>(65536 ticks, SwissOrderMap)"]
        AS["Avellaneda-Stoikov<br/>(EWMA sigma, skew, imbalance)"]
        RG["RiskGateway<br/>(pos, size, collar, rate, kill)"]
        R1 --> LOB --> AS --> RG
    end

    subgraph EX["7. Simulated Exchange"]
        R2["SpscSeqRingBuffer<br/>(OrderRing, 64B slot)"]
        SIM["ExchangeSimulator<br/>(FIFO LOB + latency wheels<br/>+ queue pos + markouts)"]
        R3["SpscSeqRingBuffer<br/>(ExecRing feedback)"]
        R2 --> SIM --> R3
    end

    UDP --> FH
    UDP -.->|"record"| LOG
    LOG -.->|"bit-for-bit replay"| FH
    AD --> R1
    RG --> R2
    R3 -.->|"fills / cancels / pos"| AS
    R3 -.->|"realized + MTM PnL"| RG
```

---

## Wire-to-Wire Latency Breakdown (Nanoseconds)

Measured with serialized `lfq::rdtsc_start()` / `lfq::rdtsc_end()` and L1-resident `lfq::HdrHistogram<6, 36>` (`2.611 GHz` invariant TSC, 5,000 MoldUDP64 packets / 50,000 ITCH messages / 58,656 LOB commands, `AllocPolicy::Abort` active throughout).

```mermaid
flowchart LR
    S1["1. Socket Read<br/>P50: 753 ns<br/>P99: 1,715 ns<br/>P99.9: 38,039 ns"]
    S2["2. Parse + Seq<br/>(10-msg pkt)<br/>P50: 471 ns<br/>P99: 858 ns<br/>P99.9: 1,593 ns"]
    S3["3. SPSC Ring 1<br/>P50: 47 ns<br/>P99: 188 ns<br/>P99.9: 398 ns"]
    S4["4. LOB Update<br/>(FlatTick)<br/>P50: 115 ns<br/>P99: 441 ns<br/>P99.9: 1,715 ns"]
    S5["5. A-S Strategy<br/>P50: 73 ns<br/>P99: 134 ns<br/>P99.9: 190 ns"]
    S6["6. Risk Gateway<br/>P50: 33 ns<br/>P99: 89 ns<br/>P99.9: 125 ns"]
    S7["7. Order Send<br/>(Ring 2)<br/>P50: 233 ns<br/>P99: 490 ns<br/>P99.9: 757 ns"]

    S1 --> S2 --> S3 --> S4 --> S5 --> S6 --> S7
```

```mermaid
xychart-beta
    title "Hot-Path Stage Latency — Live UDP Record (P50 vs P99, ns)"
    x-axis ["Socket Read", "Parse (10-msg)", "Ring 1", "LOB Update", "A-S Signal", "Risk Check", "Order Send"]
    y-axis "Nanoseconds (ns)" 0 --> 1800
    bar [753.3, 471.4, 46.7, 114.5, 73.1, 32.9, 232.5]
    line [1715.3, 857.5, 188.0, 440.8, 134.4, 89.2, 489.8]
```

### Live UDP Record (`--mode record`, `110.16 ms`, `453,881 msg/s`)

| Stage | Samples | P50 (ns) | P99 (ns) | P99.9 (ns) | Mean (ns) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `1. Socket / Packet Read` | 5,000 | **753.3** | 1,715.3 | 38,039.0 | 1,129.3 |
| `2. Parse + Arbitrate` *(10-msg pkt)* | 5,000 | **471.4** | 857.5 | 1,592.8 | 515.6 |
| `3. SPSC Ring Handoff` | 58,656 | **46.7** | 188.0 | 397.9 | 57.4 |
| `4. LOB Update (FlatTick)` | 58,656 | **114.5** | 440.8 | 1,715.3 | 142.7 |
| `5. Strategy (A-S Signal)` | 58,656 | **73.1** | 134.4 | 189.6 | 92.9 |
| `6. Risk Gateway` | 27,828 | **32.9** | 89.2 | 125.2 | 42.0 |
| `7. Order Send (Ring 2)` | 806 | **232.5** | 489.8 | 756.7 | 237.5 |
| **`TOTAL Wire-to-Wire`** *(pkt read → cmd send)* | 58,656 | **5,440.8** | 22,352.6 | 225,882.8 | 6,719.6 |

### Deterministic Flat-File Replay (`--mode replay`, `51.22 ms`, `976,227 msg/s`)

| Stage | Samples | P50 (ns) | P99 (ns) | P99.9 (ns) | Mean (ns) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `1. Socket / Packet Read` *(memory fetch)* | 5,000 | **33.7** | 78.5 | 272.3 | 37.8 |
| `2. Parse + Arbitrate` *(10-msg pkt)* | 5,000 | **489.8** | 1,176.1 | 18,235.0 | 815.1 |
| `3. SPSC Ring Handoff` | 58,656 | **45.2** | 86.2 | 125.2 | 49.8 |
| `4. LOB Update (FlatTick)` | 58,656 | **99.2** | 373.4 | 1,984.9 | 148.2 |
| `5. Strategy (A-S Signal)` | 58,656 | **72.4** | 136.0 | 177.3 | 82.4 |
| `6. Risk Gateway` | 27,828 | **33.7** | 93.8 | 126.8 | 37.5 |
| `7. Order Send (Ring 2)` | 806 | **180.4** | 312.1 | 664.1 | 194.2 |
| **`TOTAL Wire-to-Wire`** *(pkt fetch → cmd send)* | 58,656 | **4,313.4** | 20,391.9 | 263,530.2 | 5,770.9 |

*(Note: `TOTAL Wire-to-Wire` spans from the start of reading the 10-message packet through processing each decoded command in that packet, so later messages in the same packet include the earlier messages' processing time plus Windows non-isolated scheduling jitter in P99.9.)*

---

## What Makes It Serious

### 1. Zero-Allocation Hot Path (`operator new` → `std::abort()`)
- [alloc_guard.hpp](include/amm/alloc_guard.hpp) and [alloc_guard.cpp](src/alloc_guard.cpp) override global `operator new`, `operator new[]`, `operator delete`, and `operator delete[]` (including C++17/20/23 aligned and sized overloads).
- Once startup initializes `myalloc` arenas, `FlatTickOrderBook`, `SwissOrderMap`, `SpscSeqRingBuffer`, `HdrHistogram`, `PacketRecorder`, and delay wheels, `ScopedAllocGuard(AllocPolicy::Abort)` arms the guard.
- Any accidental `new` during live trading or replay writes an allocation-free diagnostic directly to `stderr` (`_write`/`write`) and calls `std::abort()`.
- **Verified:** `policy=ABORT | alloc_calls=0 | bytes=0` and `myalloc Heap: verify=[PASS]` in both `record` and `replay` modes.

### 2. Bit-for-Bit Deterministic Replay
- [packet_recorder.hpp](include/amm/packet_recorder.hpp) captures every raw UDP packet with monotonic timestamp, TSC cycle stamp, feed leg, and payload into a pre-allocated `myalloc` arena (zero syscalls / zero allocations on the hot path) and flushes to a flat binary `.pktlog` file (`APKT` magic + header + length-prefixed records).
- Replaying the exact same capture through the identical strategy, risk gateway, and exchange simulator produces **identical state down to the last bit**:

| Metric | Live UDP Record | Flat-File Replay | Match |
| :--- | :---: | :---: | :---: |
| Packets / ITCH Msgs / LOB Cmds | `5,000 / 50,000 / 58,656` | `5,000 / 50,000 / 58,656` | EXACT |
| Strategy Signals / Quote Updates | `58,650 / 27,828` | `58,650 / 27,828` | EXACT |
| Risk Checks (`checked / approved / max_pos / cross`) | `28,484 / 1,406 / 26,993 / 85` | `28,484 / 1,406 / 26,993 / 85` | EXACT |
| Exchange Fills (`maker / taker / qty`) | `485 (123 / 362 / 48,500)` | `485 (123 / 362 / 48,500)` | EXACT |
| Avg Queue Ahead | `65.7 sh` | `65.7 sh` | EXACT |
| Adverse Selection Markouts (`+1 / +5 / +20`) | `-0.926 / -0.712 / -0.610 t` | `-0.926 / -0.712 / -0.610 t` | EXACT |
| Total PnL / Max Drawdown | `-391,714.00 t / -570,948.00 t` | `-391,714.00 t / -570,948.00 t` | EXACT |
| **Canonical FNV-1a 64 Digest** | **`0xbcfe3a8a4a488bf3`** | **`0xbcfe3a8a4a488bf3`** | **EXACT** |

### 3. Microstructure Realism
[exchange_sim.hpp](include/amm/exchange_sim.hpp) runs a dedicated `FlatTickOrderBook<65536, lob::SwissOrderMap>` with:
- **Synthetic Wire Latency**: Fixed-capacity circular delay wheels (`FixedDelayRing`) modeling `15 µs` outbound + `15 µs` inbound latency with deterministic `±5 µs` jitter (`SplitMix64`).
- **True FIFO Queue Position**: Strategy quotes rest behind real resting orders inside the doubly-linked `PriceLevel` queue; the simulator logs average queue-ahead volume (`65.7 sh` across the 50k run).
- **Adverse Selection & Markouts**: Signed post-fill mid-price markout ring at `+1`, `+5`, and `+20` market events (`-0.926 t`, `-0.712 t`, `-0.610 t` — capturing realistic informed-flow adverse selection under `15 µs` latency!).
- **Realistic Race Effects**:
  - `taker=362` fills occur when the market moves across a quote during its `15 µs` in-flight window.
  - `rejected=481` captures cancel-after-fill races when a cancel arrives after the resting order has already executed.
  - `max_|pos|=2900` reflects in-flight fills arriving before the strategy's local risk check observes them (a real-world OMS exposure-reservation lesson).

---

## Project Layout

```text
include/amm/
  alloc_guard.hpp                  # ScopedAllocGuard & AllocPolicy {Allow, Count, Abort}
  latency_metrics.hpp              # Per-stage L1-resident HdrHistogram<6, 36> collector
  packet_recorder.hpp              # Zero-alloc flat binary .pktlog recorder & replayer
  strategy_avellaneda_stoikov.hpp  # Avellaneda-Stoikov quoting engine + EWMA vol + imbalance
  risk_gateway.hpp                 # Max pos, order size, collar, rate limit, self-cross, kill-switch
  exchange_sim.hpp                 # Latency wheels, FIFO queue position, markouts, PnL accounting
src/
  alloc_guard.cpp                  # Global operator new / delete overrides + raw stderr abort
  amm_system.cpp                   # End-to-end live / record / replay trading stack & CLI
tests/
  test_amm.cpp                     # 5 unit tests (alloc guard, recorder, A-S skew, risk, FIFO/lat)
third_party/
  custom-memory-allocator/         # myalloc (C11 segregated free lists + tcache + heap verifier)
  Lock-free-ring-buffer/           # lfq (SpscSeqRingBuffer, HdrHistogram, rdtsc, pinning)
  limit-order-book-engine/         # lob (FlatTickOrderBook, SwissOrderMap, HierarchicalBitset)
  udp-binary-feed-handler/         # feed (MoldUDP64, ITCH 5.0, FeedHandler, ItchToLobAdapter)
Makefile                           # Cross-platform GNU Make build (Windows MSYS2 & Linux)
```

---

## Build & Run

Requires a C++23 compiler (`g++` 14+ / `clang++` 17+) and C11 `gcc`.

```bash
# Build (Windows MSYS2: mingw32-make | Linux: make)
mingw32-make -j4 all

# Run unit tests (5/5 pass with AllocPolicy::Abort enforced)
./build/test_amm

# Record a 50,000-message live loopback UDP session
./build/amm_system --mode record --capture capture.pktlog --messages 50000

# Replay bit-for-bit deterministically (verify identical Run Digest FNV1a)
./build/amm_system --mode replay --capture capture.pktlog

# Optional tuning flags
./build/amm_system --help
```

### Verification Summary (`./build/test_amm`)

```text
[PASS] test_alloc_guard_counts
[PASS] test_packet_recorder_roundtrip
[PASS] test_avellaneda_stoikov_skew
[PASS] test_risk_gateway_checks
[PASS] test_exchange_sim_fifo_and_latency

All 5 AMM unit tests PASSED (0 hot-path heap allocations).
```
