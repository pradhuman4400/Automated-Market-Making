#include <array>
#include <atomic>
#include <chrono>
#include <cinttypes>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <string_view>
#include <thread>

#include "amm/alloc_guard.hpp"
#include "amm/exchange_sim.hpp"
#include "amm/latency_metrics.hpp"
#include "amm/packet_recorder.hpp"
#include "amm/risk_gateway.hpp"
#include "amm/strategy_avellaneda_stoikov.hpp"
#include "consistent_tick_generator.hpp"
#include "feed/checksum.hpp"
#include "feed/feed_handler.hpp"
#include "feed/lob_adapter.hpp"
#include "feed/myalloc_memory.hpp"
#include "feed/protocol.hpp"
#include "feed/socket.hpp"
#include "lob/flat_tick_book.hpp"
#include "platform.hpp"
#include "spsc_seq_ring_buffer.hpp"

namespace {

enum class RunMode : uint8_t {
    Live = 0,
    Record = 1,
    Replay = 2,
};

struct CliConfig {
    RunMode mode = RunMode::Live;
    uint64_t messages = 40000;
    uint16_t msgs_per_packet = 10;
    uint64_t seed = 0xA11A5EED2026ULL;
    std::string capture_path = "capture.pktlog";
    uint64_t order_lat_ns = 15000;
    uint64_t exec_lat_ns = 15000;
    uint64_t jitter_ns = 5000;
    double gamma = 0.05;
    double kappa = 1.5;
    int64_t max_pos = 1500;
    std::size_t max_live_orders = 32768;
    std::string session = "AMMDEMO001";
    bool verify_alloc_abort = true;
};

const char* mode_name(RunMode m) noexcept {
    switch (m) {
        case RunMode::Live: return "live";
        case RunMode::Record: return "record";
        case RunMode::Replay: return "replay";
    }
    return "unknown";
}

bool parse_u64(const char* s, uint64_t& out) noexcept {
    if (!s || *s == '\0') return false;
    char* end = nullptr;
    const unsigned long long v = std::strtoull(s, &end, 0);
    if (end == s || *end != '\0') return false;
    out = static_cast<uint64_t>(v);
    return true;
}

bool parse_f64(const char* s, double& out) noexcept {
    if (!s || *s == '\0') return false;
    char* end = nullptr;
    const double v = std::strtod(s, &end);
    if (end == s || *end != '\0' || !std::isfinite(v)) return false;
    out = v;
    return true;
}

void print_usage(const char* prog) {
    std::printf(
        "Usage: %s [options]\n"
        "  --mode M             live | record | replay (default: live)\n"
        "  --capture PATH       Packet log file for record/replay (default: capture.pktlog)\n"
        "  --messages N         Market messages to generate in live/record (default: 40000)\n"
        "  --msgs-per-packet K  ITCH messages per MoldUDP64 packet (default: 10)\n"
        "  --order-lat-ns N     Simulated outbound order latency ns (default: 15000)\n"
        "  --exec-lat-ns N      Simulated inbound fill/ack latency ns (default: 15000)\n"
        "  --jitter-ns N        Deterministic latency jitter +/- ns (default: 5000)\n"
        "  --gamma G            Avellaneda-Stoikov risk aversion (default: 0.05)\n"
        "  --kappa K            Avellaneda-Stoikov liquidity param (default: 1.5)\n"
        "  --max-pos P          Risk gateway hard inventory cap (default: 1500)\n"
        "  --seed S             Deterministic RNG seed (default: 0xA11A5EED2026)\n"
        "  --help               Show this help\n",
        prog);
}

bool parse_cli(int argc, char** argv, CliConfig& cfg) {
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg(argv[i]);
        auto need_val = [&](const char* name) -> const char* {
            if (i + 1 >= argc) {
                std::fprintf(stderr, "Missing value for %s\n", name);
                return nullptr;
            }
            return argv[++i];
        };

        if (arg == "--help" || arg == "-h") {
            print_usage(argv[0]);
            std::exit(0);
        } else if (arg == "--mode") {
            const char* v = need_val("--mode");
            if (!v) return false;
            const std::string_view m(v);
            if (m == "live") cfg.mode = RunMode::Live;
            else if (m == "record") cfg.mode = RunMode::Record;
            else if (m == "replay") cfg.mode = RunMode::Replay;
            else {
                std::fprintf(stderr, "Invalid --mode: %s\n", v);
                return false;
            }
        } else if (arg == "--capture") {
            const char* v = need_val("--capture");
            if (!v) return false;
            cfg.capture_path = v;
        } else if (arg == "--messages") {
            const char* v = need_val("--messages");
            if (!v || !parse_u64(v, cfg.messages)) return false;
        } else if (arg == "--msgs-per-packet") {
            const char* v = need_val("--msgs-per-packet");
            uint64_t tmp = 0;
            if (!v || !parse_u64(v, tmp) || tmp == 0 || tmp > 30) return false;
            cfg.msgs_per_packet = static_cast<uint16_t>(tmp);
        } else if (arg == "--order-lat-ns") {
            const char* v = need_val("--order-lat-ns");
            if (!v || !parse_u64(v, cfg.order_lat_ns)) return false;
        } else if (arg == "--exec-lat-ns") {
            const char* v = need_val("--exec-lat-ns");
            if (!v || !parse_u64(v, cfg.exec_lat_ns)) return false;
        } else if (arg == "--jitter-ns") {
            const char* v = need_val("--jitter-ns");
            if (!v || !parse_u64(v, cfg.jitter_ns)) return false;
        } else if (arg == "--gamma") {
            const char* v = need_val("--gamma");
            if (!v || !parse_f64(v, cfg.gamma)) return false;
        } else if (arg == "--kappa") {
            const char* v = need_val("--kappa");
            if (!v || !parse_f64(v, cfg.kappa)) return false;
        } else if (arg == "--max-pos") {
            const char* v = need_val("--max-pos");
            uint64_t tmp = 0;
            if (!v || !parse_u64(v, tmp)) return false;
            cfg.max_pos = static_cast<int64_t>(tmp);
        } else if (arg == "--seed") {
            const char* v = need_val("--seed");
            if (!v || !parse_u64(v, cfg.seed)) return false;
        } else {
            std::fprintf(stderr, "Unknown option: %s\n", argv[i]);
            return false;
        }
    }
    return true;
}

// Tracks the strategy's own resting bid/ask order state from exchange ExecReports.
struct ActiveOrderTracker {
    lob::OrderId bid_id{0};
    lob::Price bid_px{0};
    uint32_t bid_leaves{0};
    bool bid_active{false};

    lob::OrderId ask_id{0};
    lob::Price ask_px{0};
    uint32_t ask_leaves{0};
    bool ask_active{false};

    int64_t position{0};
    lob::OrderId next_id{1'000'000'000'000ULL};

    lob::OrderId alloc_id() noexcept { return next_id++; }

    void on_exec(const lob::ExecReport& r) noexcept {
        switch (r.exec_type) {
            case lob::ExecType::Accepted:
                if (r.side == lob::Side::Buy && r.order_id == bid_id) {
                    bid_leaves = r.qty;
                    bid_active = true;
                } else if (r.side == lob::Side::Sell && r.order_id == ask_id) {
                    ask_leaves = r.qty;
                    ask_active = true;
                }
                break;

            case lob::ExecType::Cancelled:
            case lob::ExecType::Expired:
            case lob::ExecType::Rejected:
                if (r.order_id == bid_id) {
                    bid_active = false;
                    bid_leaves = 0;
                } else if (r.order_id == ask_id) {
                    ask_active = false;
                    ask_leaves = 0;
                }
                break;

            case lob::ExecType::Trade:
                if (r.side == lob::Side::Buy) {
                    position += static_cast<int64_t>(r.qty);
                    if (r.order_id == bid_id) {
                        if (r.qty >= bid_leaves) {
                            bid_leaves = 0;
                            bid_active = false;
                        } else {
                            bid_leaves -= r.qty;
                        }
                    }
                } else {
                    position -= static_cast<int64_t>(r.qty);
                    if (r.order_id == ask_id) {
                        if (r.qty >= ask_leaves) {
                            ask_leaves = 0;
                            ask_active = false;
                        } else {
                            ask_leaves -= r.qty;
                        }
                    }
                }
                break;

            case lob::ExecType::Modified:
                break;
        }
    }
};

// Lightweight canonical digest of all trading outputs for bit-for-bit replay proof.
struct RunDigest {
    feed::Fnv1a64 hash;
    void mix_u64(uint64_t v) noexcept { hash.update_u64(v); }
    void mix_i64(int64_t v) noexcept { hash.update_u64(static_cast<uint64_t>(v)); }
    uint64_t value() const noexcept { return hash.value(); }
};

using MarketRing = lfq::SpscSeqRingBuffer<lob::WireOrderMsg, 16384>;
using OrderRing  = lfq::SpscSeqRingBuffer<lob::WireOrderMsg, 16384>;
using ExecRing   = lfq::SpscSeqRingBuffer<lob::WireExecMsg, 16384>;
using LocalBook  = lob::FlatTickOrderBook<65536, lob::SwissOrderMap>;

struct PipelineContext {
    LocalBook local_book;
    amm::AvellanedaStoikovStrategy strategy;
    amm::RiskGateway risk;
    amm::ExchangeSimulator exchange;
    ActiveOrderTracker tracker;
    MarketRing mkt_ring;
    OrderRing ord_ring;
    ExecRing exec_ring;
    amm::PipelineLatency latency;
    RunDigest digest;
    uint64_t market_seq{0};
    uint64_t order_seq{0};
    uint64_t exec_seq{0};

    PipelineContext(const CliConfig& cfg,
                    const amm::StrategyConfig& scfg,
                    const amm::RiskConfig& rcfg,
                    const amm::ExchangeSimConfig& ecfg)
        : local_book(0, cfg.max_live_orders),
          strategy(scfg),
          risk(rcfg),
          exchange(0, cfg.max_live_orders, ecfg) {
        local_book.prefault();
    }
};

inline uint64_t tsc_start() noexcept {
    return lfq::rdtsc_start();
}

inline uint64_t tsc_end() noexcept {
    return lfq::rdtsc_end();
}

void process_one_market_cmd(PipelineContext& ctx,
                            const lob::OrderCommand& cmd,
                            uint64_t pkt_read_cyc,
                            uint64_t parse_cyc,
                            uint64_t t_pkt_start) noexcept {
    // Stage 3: SPSC Ring 1 handoff (Feed -> Strategy/LOB).
    lob::WireOrderMsg in_msg{};
    in_msg.cmd = cmd;
    in_msg.seq = ++ctx.market_seq;
    in_msg.enqueue_tsc = tsc_start();
    while (!ctx.mkt_ring.try_push(in_msg)) {
        lfq::cpu_relax();
    }

    lob::WireOrderMsg popped{};
    while (!ctx.mkt_ring.try_pop(popped)) {
        lfq::cpu_relax();
    }
    const uint64_t t_pop = tsc_end();
    const uint64_t ring_cyc = (t_pop >= popped.enqueue_tsc) ? (t_pop - popped.enqueue_tsc) : 0;

    // Drain any returned exchange execution reports first (real feedback loop!).
    lob::WireExecMsg exec_msg{};
    while (ctx.exec_ring.try_pop(exec_msg)) {
        ctx.tracker.on_exec(exec_msg.report);
        ctx.digest.mix_u64(static_cast<uint64_t>(exec_msg.report.exec_type));
        ctx.digest.mix_u64(exec_msg.report.order_id);
        ctx.digest.mix_i64(exec_msg.report.price);
        ctx.digest.mix_u64(exec_msg.report.qty);
    }

    // Stage 4: Local Limit Order Book update (FlatTickOrderBook<SwissOrderMap>).
    const uint64_t t_lob0 = tsc_start();
    ctx.local_book.process(popped.cmd, lob::NullSink{});
    const uint64_t t_lob1 = tsc_end();
    const uint64_t lob_cyc = (t_lob1 >= t_lob0) ? (t_lob1 - t_lob0) : 0;

    const lob::TopOfBook tob = ctx.local_book.top_of_book();

    // Update risk gateway kill-switch from latest simulated exchange PnL.
    ctx.risk.update_pnl(ctx.exchange.stats().realized_plus_unrealized_pnl);

    // Stage 5: Avellaneda-Stoikov strategy signal.
    const uint64_t t_strat0 = tsc_start();
    const amm::QuoteIntent intent = ctx.strategy.on_book_update(tob, ctx.tracker.position);
    const uint64_t t_strat1 = tsc_end();
    const uint64_t strat_cyc = (t_strat1 >= t_strat0) ? (t_strat1 - t_strat0) : 0;

    // Stage 6 & 7: Risk Gateway + Order Send via Ring 2 (SPSC).
    uint64_t risk_cyc = 0;
    uint64_t send_cyc = 0;
    bool sent_any = false;

    const lob::Price mid_px = (tob.has_bid && tob.has_ask)
                                  ? ((tob.best_bid + tob.best_ask) / 2)
                                  : 0;
    const uint64_t now_ns = popped.cmd.timestamp;

    auto try_submit_quote = [&](lob::Side side,
                                bool changed,
                                lob::Price px,
                                lob::Quantity qty,
                                lob::OrderId& active_id,
                                lob::Price& active_px,
                                uint32_t& active_leaves,
                                bool& is_active,
                                lob::Price opp_px,
                                bool has_opp) noexcept {
        if (!changed) {
            return;
        }
        const uint64_t tr0 = tsc_start();
        const amm::RiskReject rej = ctx.risk.check(
            side, px, qty, mid_px, ctx.tracker.position, opp_px, has_opp, now_ns);
        const uint64_t tr1 = tsc_end();
        risk_cyc += (tr1 >= tr0) ? (tr1 - tr0) : 0;

        if (rej != amm::RiskReject::None) {
            return;
        }

        const uint64_t ts0 = tsc_start();
        // Cancel existing resting order on this side before quoting new level.
        if (is_active) {
            lob::WireOrderMsg cxl{};
            cxl.cmd.order_id = active_id;
            cxl.cmd.price = active_px;
            cxl.cmd.timestamp = now_ns;
            cxl.cmd.qty = active_leaves;
            cxl.cmd.trader_id = amm::kStrategyTraderId;
            cxl.cmd.cmd_type = lob::CmdType::Cancel;
            cxl.cmd.side = side;
            cxl.seq = ++ctx.order_seq;
            cxl.enqueue_tsc = ts0;
            while (!ctx.ord_ring.try_push(cxl)) {
                lfq::cpu_relax();
            }
            ctx.digest.mix_u64(0xC1ULL);
            ctx.digest.mix_u64(active_id);
        }

        const lob::OrderId new_id = ctx.tracker.alloc_id();
        active_id = new_id;
        active_px = px;
        active_leaves = qty;
        is_active = true;

        lob::WireOrderMsg add{};
        add.cmd.order_id = new_id;
        add.cmd.price = px;
        add.cmd.timestamp = now_ns;
        add.cmd.qty = qty;
        add.cmd.trader_id = amm::kStrategyTraderId;
        add.cmd.cmd_type = lob::CmdType::Add;
        add.cmd.side = side;
        add.cmd.order_type = lob::OrderType::Limit;
        add.cmd.tif = lob::TimeInForce::GTC;
        add.cmd.stp = lob::StpPolicy::CancelResting;
        add.seq = ++ctx.order_seq;
        add.enqueue_tsc = ts0;
        while (!ctx.ord_ring.try_push(add)) {
            lfq::cpu_relax();
        }
        const uint64_t ts1 = tsc_end();
        send_cyc += (ts1 >= ts0) ? (ts1 - ts0) : 0;
        sent_any = true;

        ctx.digest.mix_u64(static_cast<uint64_t>(side) + 1);
        ctx.digest.mix_u64(new_id);
        ctx.digest.mix_i64(px);
        ctx.digest.mix_u64(qty);
    };

    try_submit_quote(lob::Side::Buy, intent.bid_changed, intent.bid_price, intent.bid_qty,
                     ctx.tracker.bid_id, ctx.tracker.bid_px, ctx.tracker.bid_leaves,
                     ctx.tracker.bid_active,
                     ctx.tracker.ask_px, ctx.tracker.ask_active);

    try_submit_quote(lob::Side::Sell, intent.ask_changed, intent.ask_price, intent.ask_qty,
                     ctx.tracker.ask_id, ctx.tracker.ask_px, ctx.tracker.ask_leaves,
                     ctx.tracker.ask_active,
                     ctx.tracker.bid_px, ctx.tracker.bid_active);

    const uint64_t t_end = tsc_end();

    // Forward strategy orders from Ring 2 into Simulated Exchange Matching Engine.
    lob::WireOrderMsg out_ord{};
    while (ctx.ord_ring.try_pop(out_ord)) {
        ctx.exchange.submit_strategy_order(out_ord.cmd, now_ns);
    }

    // Advance Simulated Exchange with this market event & emit delayed ExecReports.
    ctx.exchange.process_market_cmd(popped.cmd, now_ns, [&](const lob::ExecReport& rep) {
        lob::WireExecMsg em{};
        em.report = rep;
        em.seq = ++ctx.exec_seq;
        em.engine_tsc = t_end;
        if (!ctx.exec_ring.try_push(em)) {
            lob::WireExecMsg drained{};
            while (ctx.exec_ring.try_pop(drained)) {
                ctx.tracker.on_exec(drained.report);
                ctx.digest.mix_u64(static_cast<uint64_t>(drained.report.exec_type));
                ctx.digest.mix_u64(drained.report.order_id);
                ctx.digest.mix_i64(drained.report.price);
                ctx.digest.mix_u64(drained.report.qty);
            }
            (void)ctx.exec_ring.try_push(em);
        }
    });

    // Record per-stage latencies (read_cyc and parse_cyc are recorded once per packet by caller).
    if (pkt_read_cyc > 0) {
        ctx.latency.read_cyc.record(pkt_read_cyc);
    }
    if (parse_cyc > 0) {
        ctx.latency.parse_cyc.record(parse_cyc);
    }
    ctx.latency.ring_handoff.record(ring_cyc);
    ctx.latency.lob_cyc.record(lob_cyc);
    ctx.latency.strategy_cyc.record(strat_cyc);
    if (risk_cyc > 0) {
        ctx.latency.risk_cyc.record(risk_cyc);
    }
    if (sent_any) {
        ctx.latency.order_send_cyc.record(send_cyc);
    }
    ctx.latency.wire_to_wire.record((t_end >= t_pkt_start) ? (t_end - t_pkt_start) : 0);
}

void print_summary(const CliConfig& cfg,
                   const PipelineContext& ctx,
                   uint64_t messages_delivered,
                   uint64_t parse_errors,
                   const feed::integration::AdapterStats& astats,
                   double tsc_ghz,
                   double elapsed_ms,
                   uint64_t packets_processed) noexcept {
    const auto& ex = ctx.exchange.stats();
    const auto& rk = ctx.risk.stats();
    const auto top = ctx.local_book.top_of_book();
    const int heap_ok = my_alloc_verify_heap();
    const auto mstats = feed::mem::query_myalloc_stats();

    std::printf("\n================================================================================\n");
    std::printf("End-to-End Automated Market Making (AMM) Trading Stack\n");
    std::printf("================================================================================\n");
    std::printf("Mode:              %s\n", mode_name(cfg.mode));
    std::printf("Elapsed:           %.2f ms (%.0f pkt/s, %.0f msg/s)\n",
                elapsed_ms,
                (elapsed_ms > 0.0) ? (static_cast<double>(packets_processed) * 1000.0 / elapsed_ms) : 0.0,
                (elapsed_ms > 0.0) ? (static_cast<double>(messages_delivered) * 1000.0 / elapsed_ms) : 0.0);
    std::printf("Packets / Msgs:    %" PRIu64 " pkts | %" PRIu64 " ITCH msgs | %" PRIu64 " LOB cmds | parse_err=%" PRIu64 "\n",
                packets_processed, messages_delivered, ctx.market_seq, parse_errors);
    std::printf("Adapter:           adds=%" PRIu64 " cancels=%" PRIu64 " replaces=%" PRIu64 " untracked=%" PRIu64 "\n",
                astats.adds_emitted, astats.cancels_emitted, astats.replaces_emitted, astats.untracked_refs);
    std::printf("Final TOB:         bid=%" PRId64 " (%" PRIu64 ") | ask=%" PRId64 " (%" PRIu64 ")\n",
                top.has_bid ? top.best_bid : 0, top.bid_qty,
                top.has_ask ? top.best_ask : 0, top.ask_qty);
    std::printf("Book Invariants:   local=[%s] exchange=[%s]\n",
                ctx.local_book.validate_invariants().ok ? "PASS" : "FAIL",
                ctx.exchange.validate_invariants() ? "PASS" : "FAIL");
    std::printf("\n--- Strategy (Avellaneda-Stoikov) & Risk Gateway ---\n");
    std::printf("Signals / Updates: %" PRIu64 " signals | %" PRIu64 " quote updates\n",
                ctx.strategy.signals_computed(), ctx.strategy.quotes_updated());
    std::printf("Risk Checks:       checked=%" PRIu64 " approved=%" PRIu64 " max_pos=%" PRIu64 " collar=%" PRIu64 " rate=%" PRIu64 " cross=%" PRIu64 " kill=[%s]\n",
                rk.checked, rk.approved, rk.rejected_max_position,
                rk.rejected_fat_finger, rk.rejected_rate_limit, rk.rejected_self_cross,
                ctx.risk.is_killed() ? "TRIPPED" : "OK");
    std::printf("\n--- Microstructure-Realistic Exchange Simulation ---\n");
    std::printf("Latency Model:     order=%" PRIu64 " ns | exec=%" PRIu64 " ns | jitter=+/-%" PRIu64 " ns\n",
                cfg.order_lat_ns, cfg.exec_lat_ns, cfg.jitter_ns);
    std::printf("Strategy Orders:   recv=%" PRIu64 " exec=%" PRIu64 " accepted=%" PRIu64 " cancelled=%" PRIu64 " rejected=%" PRIu64 "\n",
                ex.strat_cmds_received, ex.strat_cmds_executed,
                ex.strat_accepted, ex.strat_cancelled, ex.strat_rejected);
    std::printf("Fills & Queue:     fills=%" PRIu64 " (maker=%" PRIu64 ", taker=%" PRIu64 ") qty=%" PRIu64 " avg_queue_ahead=%.1f sh\n",
                ex.strat_fills, ex.strat_maker_fills, ex.strat_taker_fills,
                ex.strat_filled_qty, ex.avg_queue_ahead());
    std::printf("Adverse Selection: markout(+1)=%+.3f t | markout(+5)=%+.3f t | markout(+20)=%+.3f t\n",
                ex.avg_markout_1(), ex.avg_markout_5(), ex.avg_markout_20());
    std::printf("Inventory & PnL:   final_pos=%" PRId64 " max_|pos|=%" PRId64 " fees/rebates=%+.2f t | total_pnl=%+.2f t | max_dd=%.2f t\n",
                ex.position, ex.max_abs_position, ex.fees_rebates_ticks,
                ex.realized_plus_unrealized_pnl, ex.max_drawdown);
    std::printf("\n--- Memory & Determinism Verification ---\n");
    std::printf("Hot-Path Alloc:    policy=%s | alloc_calls=%" PRIu64 " | bytes=%" PRIu64 "\n",
                cfg.verify_alloc_abort ? "ABORT" : "COUNT",
                amm::get_alloc_stats().alloc_calls,
                amm::get_alloc_stats().alloc_bytes);
    std::printf("myalloc Heap:      verify=[%s] | os_mapped=%" PRIu64 " B | live=%" PRIu64 " B\n",
                heap_ok == 0 ? "PASS" : "FAIL",
                static_cast<uint64_t>(mstats.os_mapped_bytes),
                static_cast<uint64_t>(mstats.allocated_bytes_live));
    std::printf("Run Digest FNV1a:  0x%016" PRIx64 "\n", ctx.digest.value());

    ctx.latency.print_table(tsc_ghz);
}

}  // namespace

int main(int argc, char** argv) {
    CliConfig cfg;
    if (!parse_cli(argc, argv, cfg)) {
        return 1;
    }

    // Calibrate serialized RDTSC timer.
    const bool invariant_tsc = lfq::has_invariant_tsc();
    const double tsc_ghz = lfq::calibrate_tsc_ghz(50);
    const uint64_t tsc_hz = static_cast<uint64_t>(tsc_ghz * 1e9);
    if (!invariant_tsc) {
        std::fprintf(stderr, "[WARN] CPU does not advertise invariant TSC\n");
    }

    // Pre-allocate all strategy, risk, exchange, ring, and myalloc structures BEFORE hot path.
    amm::StrategyConfig scfg{};
    scfg.gamma = cfg.gamma;
    scfg.kappa = cfg.kappa;
    scfg.inventory_soft_limit = (cfg.max_pos > 200) ? (cfg.max_pos - 200) : cfg.max_pos;

    amm::RiskConfig rcfg{};
    rcfg.max_position = cfg.max_pos;

    amm::ExchangeSimConfig ecfg{};
    ecfg.order_latency_ns = cfg.order_lat_ns;
    ecfg.exec_latency_ns = cfg.exec_lat_ns;
    ecfg.latency_jitter_ns = cfg.jitter_ns;
    ecfg.rng_seed = cfg.seed ^ 0xDEADBEEF12345678ULL;

    auto ctx_ptr = feed::mem::make_myalloc_unique<PipelineContext>(cfg, scfg, rcfg, ecfg);
    PipelineContext& ctx = *ctx_ptr;

    // Pre-allocate feed handler & ITCH->LOB adapter.
    feed::FeedHandler feed_handler;
    feed::integration::ItchToLobAdapter adapter(cfg.max_live_orders, /*target_stock_locate=*/1);

    // Pre-allocate packet recorder / replayer buffers.
    amm::PacketRecorder recorder(cfg.mode == RunMode::Record ? (64ULL * 1024ULL * 1024ULL) : 4096ULL);
    amm::PacketReplayer replayer;

    if (cfg.mode == RunMode::Replay) {
        if (!replayer.load_from_file(cfg.capture_path)) {
            std::fprintf(stderr, "Failed to load capture file: %s\n", cfg.capture_path.c_str());
            return 1;
        }
        std::printf("Loaded %s (%" PRIu64 " packets, %" PRIu64 " bytes)\n",
                    cfg.capture_path.c_str(),
                    replayer.header().packet_count,
                    replayer.header().total_bytes);
    } else {
        recorder.reset(tsc_hz, cfg.seed);
    }

    // Pre-build raw packets in Live/Record mode using real ConsistentTickGenerator (CrossingMatch).
    // Sending via loopback UDP socket exercises the full network -> parse -> LOB -> AMM path.
    struct WirePacket {
        std::array<uint8_t, 1500> bytes{};
        std::size_t len{0};
    };
    feed::mem::MyAllocBuffer<WirePacket> tx_packets;
    std::size_t num_tx_packets = 0;

    feed::net::SocketRuntime sock_rt;
    if (!sock_rt.ok()) {
        std::fprintf(stderr, "SocketRuntime init failed (err=%d)\n", sock_rt.error_code());
        return 1;
    }

    feed::net::UdpSocket tx_sock;
    feed::net::UdpSocket rx_sock;
    uint16_t rx_port = 0;

    if (cfg.mode != RunMode::Replay) {
        const std::size_t est_pkts = static_cast<std::size_t>(
            (cfg.messages + cfg.msgs_per_packet - 1) / cfg.msgs_per_packet) + 8;
        tx_packets.reset(est_pkts);

        feed::sim::ConsistentTickGenerator gen(cfg.messages,
                                               feed::sim::ConsistentMode::CrossingMatch,
                                               cfg.seed,
                                               /*stock_locate=*/1,
                                               "AAPL");
        const auto session_arr = feed::wire::make_session(cfg.session);
        feed::wire::PacketBuilder builder(session_arr);
        uint64_t next_seq = 1;

        while (gen.has_next() && num_tx_packets < est_pkts) {
            builder.reset(next_seq);
            uint16_t in_pkt = 0;
            while (in_pkt < cfg.msgs_per_packet && gen.has_next()) {
                const feed::OrderCommand msg = gen.next();
                if (!builder.append(msg)) {
                    break;
                }
                ++in_pkt;
                ++next_seq;
            }
            if (in_pkt == 0) {
                std::fprintf(stderr, "Failed to pack message into PacketBuilder (next_seq=%" PRIu64 ")\n", next_seq);
                return 1;
            }
            const std::size_t plen = builder.finalize();
            tx_packets[num_tx_packets].len = plen;
            std::memcpy(tx_packets[num_tx_packets].bytes.data(), builder.data(), plen);
            ++num_tx_packets;
        }

        if (!rx_sock.open_receiver("127.0.0.1", 0, true, true, 8 * 1024 * 1024) ||
            !tx_sock.open_sender(false, 8 * 1024 * 1024)) {
            std::fprintf(stderr, "Socket init failed (rx_err=%d tx_err=%d)\n",
                         rx_sock.last_error(), tx_sock.last_error());
            return 1;
        }
        rx_port = rx_sock.bound_port();
        if (!tx_sock.connect_peer("127.0.0.1", rx_port)) {
            std::fprintf(stderr, "Socket connect_peer failed (err=%d)\n", tx_sock.last_error());
            return 1;
        }
    }

    // Pre-allocate RX buffer and decoded batch array before enabling zero-alloc guard.
    std::array<std::byte, 2048> rx_buf{};
    std::array<feed::OrderCommand, 64> decoded_batch{};
    uint64_t packets_processed = 0;
    uint64_t messages_delivered = 0;

    // Warm up timer & pin to P-core if available.
    (void)lfq::pin_current_thread(0);

    uint64_t fail_stage = 0;
    std::size_t fail_pkt = 0;
    unsigned fail_status = 0;
    int fail_err = 0;
    uint64_t fail_spins = 0;

    // ========================================================================
    // HOT PATH: ZERO HEAP ALLOCATIONS ENFORCED (global operator new -> abort)
    // ========================================================================
    amm::reset_alloc_stats();
    const auto wall_start = std::chrono::steady_clock::now();

    {
        amm::ScopedAllocGuard guard(cfg.verify_alloc_abort ? amm::AllocPolicy::Abort
                                                           : amm::AllocPolicy::Count);

        if (cfg.mode == RunMode::Replay) {
            amm::RecordedPacketView view{};
            while (true) {
                const uint64_t t_pkt_start = tsc_start();
                if (!replayer.next(view)) {
                    break;
                }
                const uint64_t t_after_read = tsc_end();
                const uint64_t read_cyc = (t_after_read >= t_pkt_start) ? (t_after_read - t_pkt_start) : 0;

                // Stage 2: MoldUDP64 framing validation + ITCH decode + sequence check (isolated!).
                std::size_t batch_count = 0;
                const uint64_t t_parse0 = tsc_start();
                const auto* raw_bytes = reinterpret_cast<const std::byte*>(view.payload);
                const auto res = feed_handler.process_datagram(
                    raw_bytes, view.length,
                    [&](const feed::OrderCommand& cmd) {
                        if (batch_count < decoded_batch.size()) {
                            decoded_batch[batch_count++] = cmd;
                        }
                    });
                const uint64_t t_parse1 = tsc_end();
                const uint64_t parse_cyc = (t_parse1 >= t_parse0) ? (t_parse1 - t_parse0) : 0;
                ctx.latency.read_cyc.record(read_cyc);
                ctx.latency.parse_cyc.record(parse_cyc);
                (void)res;

                ++packets_processed;
                for (std::size_t i = 0; i < batch_count; ++i) {
                    ++messages_delivered;
                    adapter.translate(decoded_batch[i], [&](const lob::OrderCommand& lcmd) {
                        process_one_market_cmd(ctx, lcmd, 0, 0, t_pkt_start);
                    });
                }
            }
        } else {
            for (std::size_t p = 0; p < num_tx_packets; ++p) {
                const auto& pkt = tx_packets[p];
                const auto sr = tx_sock.send(reinterpret_cast<const std::byte*>(pkt.bytes.data()), pkt.len);
                if (sr.status != feed::net::IoStatus::Ok || sr.bytes != pkt.len) {
                    fail_stage = 1;
                    fail_pkt = p;
                    fail_status = static_cast<unsigned>(sr.status);
                    fail_err = sr.error_code;
                    break;
                }

                // Stage 1: Socket read.
                const uint64_t t_pkt_start = tsc_start();
                std::size_t n = 0;
                uint64_t spins = 0;
                bool got_pkt = false;
                for (;;) {
                    const auto rr = rx_sock.recv(rx_buf.data(), rx_buf.size());
                    if (rr.status == feed::net::IoStatus::Ok && rr.bytes > 0) {
                        n = rr.bytes;
                        got_pkt = true;
                        break;
                    }
                    if (rr.status == feed::net::IoStatus::Error) {
                        fail_stage = 2;
                        fail_pkt = p;
                        fail_status = static_cast<unsigned>(rr.status);
                        fail_err = rr.error_code;
                        break;
                    }
                    if (++spins > 200'000ULL) {
                        fail_stage = 3;
                        fail_pkt = p;
                        fail_status = static_cast<unsigned>(rr.status);
                        fail_err = rr.error_code;
                        fail_spins = spins;
                        break;
                    }
                    lfq::cpu_relax();
                }
                if (!got_pkt) {
                    break;
                }
                const uint64_t t_after_read = tsc_end();
                const uint64_t read_cyc = (t_after_read >= t_pkt_start) ? (t_after_read - t_pkt_start) : 0;

                if (cfg.mode == RunMode::Record) {
                    (void)recorder.record(static_cast<uint64_t>(p + 1), t_after_read, 0,
                                          reinterpret_cast<const uint8_t*>(rx_buf.data()), n);
                }

                // Stage 2: MoldUDP64 framing validation + ITCH decode + sequence check (isolated!).
                std::size_t batch_count = 0;
                const uint64_t t_parse0 = tsc_start();
                const auto res = feed_handler.process_datagram(
                    rx_buf.data(), n,
                    [&](const feed::OrderCommand& cmd) {
                        if (batch_count < decoded_batch.size()) {
                            decoded_batch[batch_count++] = cmd;
                        }
                    });
                const uint64_t t_parse1 = tsc_end();
                const uint64_t parse_cyc = (t_parse1 >= t_parse0) ? (t_parse1 - t_parse0) : 0;
                ctx.latency.read_cyc.record(read_cyc);
                ctx.latency.parse_cyc.record(parse_cyc);
                (void)res;

                ++packets_processed;
                for (std::size_t i = 0; i < batch_count; ++i) {
                    ++messages_delivered;
                    adapter.translate(decoded_batch[i], [&](const lob::OrderCommand& lcmd) {
                        process_one_market_cmd(ctx, lcmd, 0, 0, t_pkt_start);
                    });
                }
            }
        }

        // Flush remaining delayed exchange events inside the hot path.
        ctx.exchange.flush_all(UINT64_MAX / 2, [&](const lob::ExecReport& rep) {
            lob::WireExecMsg em{};
            em.report = rep;
            em.seq = ++ctx.exec_seq;
            if (!ctx.exec_ring.try_push(em)) {
                lob::WireExecMsg drained{};
                while (ctx.exec_ring.try_pop(drained)) {
                    ctx.tracker.on_exec(drained.report);
                    ctx.digest.mix_u64(static_cast<uint64_t>(drained.report.exec_type));
                    ctx.digest.mix_u64(drained.report.order_id);
                    ctx.digest.mix_i64(drained.report.price);
                    ctx.digest.mix_u64(drained.report.qty);
                }
                (void)ctx.exec_ring.try_push(em);
            }
        });
        lob::WireExecMsg em{};
        while (ctx.exec_ring.try_pop(em)) {
            ctx.tracker.on_exec(em.report);
            ctx.digest.mix_u64(static_cast<uint64_t>(em.report.exec_type));
            ctx.digest.mix_u64(em.report.order_id);
            ctx.digest.mix_i64(em.report.price);
            ctx.digest.mix_u64(em.report.qty);
        }
    }

    const auto wall_end = std::chrono::steady_clock::now();
    const double elapsed_ms = std::chrono::duration<double, std::milli>(wall_end - wall_start).count();

    if (fail_stage != 0) {
        std::fprintf(stderr, "[ERROR] fail_stage=%" PRIu64 " pkt=%zu status=%u err=%d spins=%" PRIu64 "\n",
                     fail_stage, fail_pkt, fail_status, fail_err, fail_spins);
        return 1;
    }

    if (cfg.mode == RunMode::Record) {
        if (!recorder.flush_to_file(cfg.capture_path)) {
            std::fprintf(stderr, "Failed to write capture file: %s\n", cfg.capture_path.c_str());
            return 1;
        }
        std::printf("Recorded %" PRIu64 " raw UDP packets (%" PRIu64 " bytes) -> %s\n",
                    recorder.packet_count(), recorder.bytes_used(), cfg.capture_path.c_str());
    }

    print_summary(cfg, ctx, messages_delivered, feed_handler.parse_errors(), adapter.stats(),
                  tsc_ghz, elapsed_ms, packets_processed);
    return 0;
}
