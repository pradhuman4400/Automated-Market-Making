#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>

#include "feed/myalloc_memory.hpp"
#include "lob/flat_tick_book.hpp"
#include "lob/order_map.hpp"
#include "lob/types.hpp"

namespace amm {

inline constexpr uint32_t kStrategyTraderId = 9001;

struct ExchangeSimConfig {
    uint64_t order_latency_ns = 15000;   // Synthetic outbound one-way latency (15 us)
    uint64_t exec_latency_ns = 15000;    // Synthetic inbound fill/ack latency (15 us)
    uint64_t latency_jitter_ns = 5000;   // Deterministic +/- jitter
    double maker_rebate_ticks = 0.02;    // Maker rebate per filled share (in ticks)
    double taker_fee_ticks = 0.05;       // Taker fee per filled share (in ticks)
    uint64_t rng_seed = 0x51A7BEEFCAFEULL;
};

struct ExchangeStats {
    uint64_t market_cmds{0};
    uint64_t strat_cmds_received{0};
    uint64_t strat_cmds_executed{0};
    uint64_t strat_accepted{0};
    uint64_t strat_cancelled{0};
    uint64_t strat_rejected{0};
    uint64_t strat_fills{0};
    uint64_t strat_filled_qty{0};
    uint64_t strat_maker_fills{0};
    uint64_t strat_taker_fills{0};
    uint64_t delayed_order_drops{0};
    uint64_t delayed_exec_drops{0};

    // Queue position telemetry (FIFO depth ahead of strategy order on entry)
    uint64_t queue_samples{0};
    uint64_t queue_ahead_sum{0};

    // Adverse selection markouts (signed by fill side: positive = favorable move)
    uint64_t markout_1_count{0};
    double markout_1_sum{0.0};
    uint64_t markout_5_count{0};
    double markout_5_sum{0.0};
    uint64_t markout_20_count{0};
    double markout_20_sum{0.0};

    // PnL & inventory (in tick-shares)
    int64_t position{0};
    int64_t max_abs_position{0};
    double cash_ticks{0.0};
    double fees_rebates_ticks{0.0};
    double realized_plus_unrealized_pnl{0.0};
    double peak_pnl{0.0};
    double max_drawdown{0.0};

    [[nodiscard]] double avg_queue_ahead() const noexcept {
        return queue_samples ? (static_cast<double>(queue_ahead_sum) /
                                static_cast<double>(queue_samples))
                             : 0.0;
    }
    [[nodiscard]] double avg_markout_1() const noexcept {
        return markout_1_count ? (markout_1_sum / static_cast<double>(markout_1_count)) : 0.0;
    }
    [[nodiscard]] double avg_markout_5() const noexcept {
        return markout_5_count ? (markout_5_sum / static_cast<double>(markout_5_count)) : 0.0;
    }
    [[nodiscard]] double avg_markout_20() const noexcept {
        return markout_20_count ? (markout_20_sum / static_cast<double>(markout_20_count)) : 0.0;
    }
};

// Fixed-capacity zero-alloc deterministic circular delay queue for latency simulation.
template <typename T, std::size_t Capacity>
class FixedDelayRing {
    static_assert((Capacity & (Capacity - 1)) == 0, "Capacity must be power of two");

public:
    struct Entry {
        uint64_t ready_ns{0};
        T payload{};
    };

    FixedDelayRing() : entries_(Capacity) {}

    void reset() noexcept {
        head_ = 0;
        tail_ = 0;
    }

    [[nodiscard]] bool push(uint64_t ready_ns, const T& item) noexcept {
        if ((head_ - tail_) >= Capacity) {
            return false;
        }
        entries_[head_ & (Capacity - 1)] = Entry{ready_ns, item};
        ++head_;
        return true;
    }

    [[nodiscard]] bool ready(uint64_t now_ns) const noexcept {
        return (tail_ < head_) && (entries_[tail_ & (Capacity - 1)].ready_ns <= now_ns);
    }

    [[nodiscard]] T pop() noexcept {
        const T item = entries_[tail_ & (Capacity - 1)].payload;
        ++tail_;
        return item;
    }

    [[nodiscard]] bool empty() const noexcept { return tail_ == head_; }

private:
    feed::mem::MyAllocBuffer<Entry> entries_;
    std::size_t head_{0};
    std::size_t tail_{0};
};

// Microstructure-realistic simulated exchange matching engine.
// Wraps lob::FlatTickOrderBook<65536, lob::SwissOrderMap> with:
//   - Synthetic outbound/inbound latency + deterministic jitter
//   - True FIFO queue-position placement & queue-ahead tracking
//   - Post-fill adverse selection markouts (+1, +5, +20 market events)
//   - Exact maker/taker fees & realized/unrealized PnL accounting
class ExchangeSimulator {
public:
    using Book = lob::FlatTickOrderBook<65536, lob::SwissOrderMap>;

    explicit ExchangeSimulator(lob::Price base_price = 0,
                               std::size_t max_orders = 65536,
                               const ExchangeSimConfig& cfg = {})
        : cfg_(cfg),
          rng_state_(cfg.rng_seed),
          book_(base_price, max_orders),
          markouts_(4096) {}

    void reset() noexcept {
        book_.clear();
        in_delay_.reset();
        out_delay_.reset();
        rng_state_ = cfg_.rng_seed;
        event_seq_ = 0;
        markout_head_ = 0;
        markout_tail_ = 0;
        last_mid_ = 0.0;
        stats_ = ExchangeStats{};
    }

    // Queue a strategy order with synthetic outbound wire latency.
    void submit_strategy_order(const lob::OrderCommand& cmd, uint64_t now_ns) noexcept {
        ++stats_.strat_cmds_received;
        const uint64_t delay = sample_latency(cfg_.order_latency_ns);
        if (!in_delay_.push(now_ns + delay, cmd)) {
            ++stats_.delayed_order_drops;
        }
    }

    // Process one market-data order command at event time now_ns.
    // First releases any strategy orders whose simulated wire latency has elapsed.
    template <typename ExecCallback>
    void process_market_cmd(const lob::OrderCommand& cmd,
                            uint64_t now_ns,
                            ExecCallback&& on_exec) noexcept {
        ++stats_.market_cmds;
        ++event_seq_;

        drain_inbound(now_ns, on_exec);

        book_.process(cmd, [&](const lob::ExecReport& rep) {
            handle_book_report(rep, now_ns);
        });

        const lob::TopOfBook tob = book_.top_of_book();
        if (tob.has_bid && tob.has_ask && tob.best_ask > tob.best_bid) {
            last_mid_ = 0.5 * (static_cast<double>(tob.best_bid) +
                               static_cast<double>(tob.best_ask));
            evaluate_markouts(last_mid_);
            update_mtm_pnl(last_mid_);
        }

        drain_outbound(now_ns, on_exec);
    }

    // Flush any remaining delayed orders/execs at end of session.
    template <typename ExecCallback>
    void flush_all(uint64_t far_future_ns, ExecCallback&& on_exec) noexcept {
        drain_inbound(far_future_ns, on_exec);
        drain_outbound(far_future_ns, on_exec);
    }

    [[nodiscard]] const ExchangeStats& stats() const noexcept { return stats_; }
    [[nodiscard]] lob::TopOfBook top_of_book() const noexcept { return book_.top_of_book(); }
    [[nodiscard]] bool validate_invariants() const noexcept { return book_.validate_invariants().ok; }

private:
    struct PendingMarkout {
        uint64_t fill_seq{0};
        double fill_price{0.0};
        int8_t side_sign{1};  // +1 for buy, -1 for sell
        uint8_t done_mask{0}; // bit 0: +1, bit 1: +5, bit 2: +20
    };

    uint64_t next_rand() noexcept {
        uint64_t z = (rng_state_ += 0x9E3779B97F4A7C15ULL);
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
        return z ^ (z >> 31);
    }

    uint64_t sample_latency(uint64_t base_ns) noexcept {
        if (cfg_.latency_jitter_ns == 0) {
            return base_ns;
        }
        const uint64_t span = cfg_.latency_jitter_ns * 2 + 1;
        const int64_t delta = static_cast<int64_t>(next_rand() % span) -
                              static_cast<int64_t>(cfg_.latency_jitter_ns);
        const int64_t total = static_cast<int64_t>(base_ns) + delta;
        return (total > 0) ? static_cast<uint64_t>(total) : 0;
    }

    template <typename ExecCallback>
    void drain_inbound(uint64_t now_ns, ExecCallback&& /*on_exec*/) noexcept {
        while (in_delay_.ready(now_ns)) {
            const lob::OrderCommand scmd = in_delay_.pop();
            ++stats_.strat_cmds_executed;

            // Measure queue-ahead depth before resting a new strategy order at TOB.
            if (scmd.cmd_type == lob::CmdType::Add) {
                const lob::TopOfBook tob = book_.top_of_book();
                uint64_t ahead = 0;
                if (scmd.side == lob::Side::Buy && tob.has_bid && scmd.price == tob.best_bid) {
                    ahead = tob.bid_qty;
                } else if (scmd.side == lob::Side::Sell && tob.has_ask && scmd.price == tob.best_ask) {
                    ahead = tob.ask_qty;
                }
                stats_.queue_ahead_sum += ahead;
                ++stats_.queue_samples;
            }

            book_.process(scmd, [&](const lob::ExecReport& rep) {
                handle_book_report(rep, now_ns);
            });
        }
    }

    template <typename ExecCallback>
    void drain_outbound(uint64_t now_ns, ExecCallback&& on_exec) noexcept {
        while (out_delay_.ready(now_ns)) {
            on_exec(out_delay_.pop());
        }
    }

    void handle_book_report(const lob::ExecReport& rep, uint64_t now_ns) noexcept {
        // Strategy orders are tagged with IDs >= 1'000'000'000'000ULL.
        const bool is_aggressor_strat = is_strategy_order_id(rep.order_id);
        const bool is_maker_strat = is_strategy_order_id(rep.maker_order_id);

        if (!is_aggressor_strat && !is_maker_strat) {
            return;
        }

        if (rep.exec_type == lob::ExecType::Trade) {
            // Maker fill (strategy was resting passively in FIFO queue).
            if (is_maker_strat) {
                const lob::Side strat_side = lob::opposite_side(rep.side);
                record_strategy_fill(rep.price, rep.qty, strat_side, true);

                lob::ExecReport srep = rep;
                srep.order_id = rep.maker_order_id;
                srep.side = strat_side;
                enqueue_exec(srep, now_ns);
            }
            // Taker fill (strategy crossed the spread aggressively).
            if (is_aggressor_strat) {
                record_strategy_fill(rep.price, rep.qty, rep.side, false);
                enqueue_exec(rep, now_ns);
            }
            return;
        }

        if (is_aggressor_strat) {
            if (rep.exec_type == lob::ExecType::Accepted) {
                ++stats_.strat_accepted;
            } else if (rep.exec_type == lob::ExecType::Cancelled) {
                ++stats_.strat_cancelled;
            } else if (rep.exec_type == lob::ExecType::Rejected) {
                ++stats_.strat_rejected;
            }
            enqueue_exec(rep, now_ns);
        }
    }

    void record_strategy_fill(lob::Price px,
                              lob::Quantity qty,
                              lob::Side side,
                              bool is_maker) noexcept {
        ++stats_.strat_fills;
        stats_.strat_filled_qty += qty;
        const double notional = static_cast<double>(px) * static_cast<double>(qty);
        if (side == lob::Side::Buy) {
            stats_.position += static_cast<int64_t>(qty);
            stats_.cash_ticks -= notional;
        } else {
            stats_.position -= static_cast<int64_t>(qty);
            stats_.cash_ticks += notional;
        }
        const int64_t abs_pos = (stats_.position >= 0) ? stats_.position : -stats_.position;
        if (abs_pos > stats_.max_abs_position) {
            stats_.max_abs_position = abs_pos;
        }
        if (is_maker) {
            ++stats_.strat_maker_fills;
            stats_.fees_rebates_ticks += cfg_.maker_rebate_ticks * static_cast<double>(qty);
        } else {
            ++stats_.strat_taker_fills;
            stats_.fees_rebates_ticks -= cfg_.taker_fee_ticks * static_cast<double>(qty);
        }

        // Enqueue adverse-selection markout tracking.
        const std::size_t cap = markouts_.size();
        if ((markout_head_ - markout_tail_) < cap) {
            PendingMarkout pm{};
            pm.fill_seq = event_seq_;
            pm.fill_price = static_cast<double>(px);
            pm.side_sign = (side == lob::Side::Buy) ? 1 : -1;
            pm.done_mask = 0;
            markouts_[markout_head_ & (cap - 1)] = pm;
            ++markout_head_;
        }
    }

    void evaluate_markouts(double mid) noexcept {
        const std::size_t cap = markouts_.size();
        while (markout_tail_ < markout_head_) {
            PendingMarkout& head = markouts_[markout_tail_ & (cap - 1)];
            if ((event_seq_ - head.fill_seq) >= 20 && (head.done_mask & 0x04) != 0) {
                ++markout_tail_;
            } else {
                break;
            }
        }
        for (std::size_t i = markout_tail_; i < markout_head_; ++i) {
            PendingMarkout& pm = markouts_[i & (cap - 1)];
            const uint64_t age = event_seq_ - pm.fill_seq;
            const double move = (mid - pm.fill_price) * static_cast<double>(pm.side_sign);
            if (age >= 1 && (pm.done_mask & 0x01) == 0) {
                stats_.markout_1_sum += move;
                ++stats_.markout_1_count;
                pm.done_mask |= 0x01;
            }
            if (age >= 5 && (pm.done_mask & 0x02) == 0) {
                stats_.markout_5_sum += move;
                ++stats_.markout_5_count;
                pm.done_mask |= 0x02;
            }
            if (age >= 20 && (pm.done_mask & 0x04) == 0) {
                stats_.markout_20_sum += move;
                ++stats_.markout_20_count;
                pm.done_mask |= 0x04;
            }
        }
    }

    void update_mtm_pnl(double mid) noexcept {
        const double total = stats_.cash_ticks +
                             static_cast<double>(stats_.position) * mid +
                             stats_.fees_rebates_ticks;
        stats_.realized_plus_unrealized_pnl = total;
        if (total > stats_.peak_pnl) {
            stats_.peak_pnl = total;
        }
        const double dd = total - stats_.peak_pnl;
        if (dd < stats_.max_drawdown) {
            stats_.max_drawdown = dd;
        }
    }

    void enqueue_exec(const lob::ExecReport& rep, uint64_t now_ns) noexcept {
        const uint64_t delay = sample_latency(cfg_.exec_latency_ns);
        if (!out_delay_.push(now_ns + delay, rep)) {
            ++stats_.delayed_exec_drops;
        }
    }

    static constexpr bool is_strategy_order_id(lob::OrderId id) noexcept {
        return id >= 1'000'000'000'000ULL;
    }

    ExchangeSimConfig cfg_;
    uint64_t rng_state_{0};
    Book book_;
    FixedDelayRing<lob::OrderCommand, 16384> in_delay_;
    FixedDelayRing<lob::ExecReport, 16384> out_delay_;
    feed::mem::MyAllocBuffer<PendingMarkout> markouts_;
    std::size_t markout_head_{0};
    std::size_t markout_tail_{0};
    uint64_t event_seq_{0};
    double last_mid_{0.0};
    ExchangeStats stats_{};
};

}  // namespace amm
