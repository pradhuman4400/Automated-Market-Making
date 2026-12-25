#pragma once

#include <cstdint>

#include "lob/types.hpp"

namespace amm {

struct RiskConfig {
    int64_t max_position = 1500;           // Hard inventory limit (|q| <= max_position)
    lob::Quantity max_order_qty = 500;     // Max single-order quantity
    lob::Price max_collar_ticks = 50;      // Fat-finger price collar from mid
    uint64_t max_orders_per_window = 1000; // Rate limit per window
    uint64_t rate_window_ns = 1'000'000;   // 1 ms window (or event-time ns)
    double max_drawdown_ticks = -500000.0; // Kill-switch floor (total PnL in tick-shares)
};

enum class RiskReject : uint8_t {
    None = 0,
    KillSwitch = 1,
    InvalidPrice = 2,
    InvalidQty = 3,
    MaxOrderSize = 4,
    MaxPosition = 5,
    FatFingerCollar = 6,
    RateLimited = 7,
    SelfCross = 8,
};

struct RiskStats {
    uint64_t checked{0};
    uint64_t approved{0};
    uint64_t rejected_kill_switch{0};
    uint64_t rejected_invalid_price{0};
    uint64_t rejected_invalid_qty{0};
    uint64_t rejected_max_order_size{0};
    uint64_t rejected_max_position{0};
    uint64_t rejected_fat_finger{0};
    uint64_t rejected_rate_limit{0};
    uint64_t rejected_self_cross{0};
};

// Zero-allocation deterministic pre-trade risk gateway.
class RiskGateway {
public:
    explicit RiskGateway(const RiskConfig& cfg = {}) noexcept
        : cfg_(cfg) {}

    void reset() noexcept {
        kill_switch_tripped_ = false;
        window_start_ns_ = 0;
        window_count_ = 0;
        stats_ = RiskStats{};
    }

    void update_pnl(double total_pnl_tick_shares) noexcept {
        if (total_pnl_tick_shares < cfg_.max_drawdown_ticks) {
            kill_switch_tripped_ = true;
        }
    }

    [[nodiscard]] RiskReject check(lob::Side side,
                                   lob::Price price,
                                   lob::Quantity qty,
                                   lob::Price mid_price,
                                   int64_t current_position,
                                   lob::Price opp_active_quote,
                                   bool has_opp_quote,
                                   uint64_t now_ns) noexcept {
        ++stats_.checked;

        if (kill_switch_tripped_) {
            ++stats_.rejected_kill_switch;
            return RiskReject::KillSwitch;
        }
        if (price <= 0) {
            ++stats_.rejected_invalid_price;
            return RiskReject::InvalidPrice;
        }
        if (qty == 0) {
            ++stats_.rejected_invalid_qty;
            return RiskReject::InvalidQty;
        }
        if (qty > cfg_.max_order_qty) {
            ++stats_.rejected_max_order_size;
            return RiskReject::MaxOrderSize;
        }

        // Projected inventory check (prevents breaching hard position cap).
        const int64_t projected = (side == lob::Side::Buy)
                                      ? (current_position + static_cast<int64_t>(qty))
                                      : (current_position - static_cast<int64_t>(qty));
        if (projected > cfg_.max_position || projected < -cfg_.max_position) {
            ++stats_.rejected_max_position;
            return RiskReject::MaxPosition;
        }

        // Fat-finger price collar around current mid.
        if (mid_price > 0) {
            const lob::Price dist = (price >= mid_price) ? (price - mid_price) : (mid_price - price);
            if (dist > cfg_.max_collar_ticks) {
                ++stats_.rejected_fat_finger;
                return RiskReject::FatFingerCollar;
            }
        }

        // Self-cross prevention against our own opposite resting quote.
        if (has_opp_quote) {
            if ((side == lob::Side::Buy && price >= opp_active_quote) ||
                (side == lob::Side::Sell && price <= opp_active_quote)) {
                ++stats_.rejected_self_cross;
                return RiskReject::SelfCross;
            }
        }

        // Fixed-window rate limiter.
        if (window_start_ns_ == 0 || now_ns < window_start_ns_ ||
            (now_ns - window_start_ns_) >= cfg_.rate_window_ns) {
            window_start_ns_ = now_ns;
            window_count_ = 0;
        }
        if (window_count_ >= cfg_.max_orders_per_window) {
            ++stats_.rejected_rate_limit;
            return RiskReject::RateLimited;
        }
        ++window_count_;
        ++stats_.approved;
        return RiskReject::None;
    }

    [[nodiscard]] bool is_killed() const noexcept { return kill_switch_tripped_; }
    [[nodiscard]] const RiskStats& stats() const noexcept { return stats_; }
    [[nodiscard]] const RiskConfig& config() const noexcept { return cfg_; }

private:
    RiskConfig cfg_;
    bool kill_switch_tripped_{false};
    uint64_t window_start_ns_{0};
    uint64_t window_count_{0};
    RiskStats stats_{};
};

}  // namespace amm
