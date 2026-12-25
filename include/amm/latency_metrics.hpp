#pragma once

#include <cinttypes>
#include <cstddef>
#include <cstdint>
#include <cstdio>

#include "hdr_histogram.hpp"

namespace amm {

struct StageRow {
    const char* name;
    uint64_t count;
    double p50_ns;
    double p99_ns;
    double p999_ns;
    double max_ns;
    double mean_ns;
};

// L1-resident zero-allocation latency breakdown across the entire trading stack.
// Records raw TSC cycle deltas and converts to nanoseconds post-run.
struct PipelineLatency {
    lfq::HdrHistogram<6, 36> read_cyc;       // Socket/packet read (or replay fetch)
    lfq::HdrHistogram<6, 36> parse_cyc;      // MoldUDP64 + ITCH decode + sequence check
    lfq::HdrHistogram<6, 36> ring_handoff;   // SPSC Ring 1 transit (Feed -> Strategy/LOB)
    lfq::HdrHistogram<6, 36> lob_cyc;        // FlatTickOrderBook::process()
    lfq::HdrHistogram<6, 36> strategy_cyc;   // Avellaneda-Stoikov quote signal
    lfq::HdrHistogram<6, 36> risk_cyc;       // Pre-trade risk gateway checks
    lfq::HdrHistogram<6, 36> order_send_cyc; // Outbound Ring 2 enqueue / order send
    lfq::HdrHistogram<6, 36> wire_to_wire;   // End-to-end: packet read -> order send

    void reset() noexcept {
        read_cyc.reset();
        parse_cyc.reset();
        ring_handoff.reset();
        lob_cyc.reset();
        strategy_cyc.reset();
        risk_cyc.reset();
        order_send_cyc.reset();
        wire_to_wire.reset();
    }

    static double cyc_to_ns(double cyc, double tsc_ghz) noexcept {
        return (tsc_ghz > 0.0) ? (cyc / tsc_ghz) : cyc;
    }

    static StageRow summarize(const char* name,
                              const lfq::HdrHistogram<6, 36>& h,
                              double tsc_ghz) noexcept {
        return StageRow{
            name,
            h.count(),
            cyc_to_ns(static_cast<double>(h.percentile(0.50)), tsc_ghz),
            cyc_to_ns(static_cast<double>(h.percentile(0.99)), tsc_ghz),
            cyc_to_ns(static_cast<double>(h.percentile(0.999)), tsc_ghz),
            cyc_to_ns(static_cast<double>(h.max()), tsc_ghz),
            cyc_to_ns(h.mean(), tsc_ghz),
        };
    }

    void print_table(double tsc_ghz) const noexcept {
        const StageRow rows[] = {
            summarize("1. Socket / Packet Read", read_cyc, tsc_ghz),
            summarize("2. Parse + Arbitrate", parse_cyc, tsc_ghz),
            summarize("3. SPSC Ring Handoff", ring_handoff, tsc_ghz),
            summarize("4. LOB Update (FlatTick)", lob_cyc, tsc_ghz),
            summarize("5. Strategy (A-S Signal)", strategy_cyc, tsc_ghz),
            summarize("6. Risk Gateway", risk_cyc, tsc_ghz),
            summarize("7. Order Send (Ring 2)", order_send_cyc, tsc_ghz),
            summarize("TOTAL Wire-to-Wire", wire_to_wire, tsc_ghz),
        };

        std::printf("\n=== Latency Breakdown (ns, TSC=%.3f GHz, HdrHistogram 18.5 KiB/stage) ===\n",
                    tsc_ghz);
        std::printf("%-26s %10s %10s %10s %10s %10s\n",
                    "Stage", "Samples", "P50 (ns)", "P99 (ns)", "P99.9 (ns)", "Mean (ns)");
        std::printf("--------------------------------------------------------------------------------\n");
        for (const auto& r : rows) {
            std::printf("%-26s %10" PRIu64 " %10.1f %10.1f %10.1f %10.1f\n",
                        r.name, r.count, r.p50_ns, r.p99_ns, r.p999_ns, r.mean_ns);
        }
        std::printf("--------------------------------------------------------------------------------\n");
    }
};

}  // namespace amm
