#pragma once

#include <algorithm>
#include <cmath>
#include <cstdint>

#include "lob/types.hpp"

namespace amm {

struct StrategyConfig {
    double gamma = 0.05;               // Risk aversion coefficient
    double kappa = 1.5;                // Order-book liquidity / arrival intensity decay
    double horizon_sec = 10.0;         // Remaining time horizon (T - t) in seconds
    double ewma_alpha = 0.05;          // EWMA volatility smoothing factor
    double initial_sigma_ticks = 1.5;  // Initial volatility estimate (ticks / sqrt(event))
    double min_sigma_ticks = 0.5;      // Volatility floor
    double max_sigma_ticks = 20.0;     // Volatility ceiling
    double imbalance_skew = 0.35;      // Micro-price skew weight from LOB imbalance [-1, 1]
    double min_half_spread_ticks = 1.0;
    double max_half_spread_ticks = 25.0;
    lob::Quantity quote_qty = 100;     // Base quote size per side
    lob::Price requote_threshold = 1;  // Min tick move to trigger cancel/replace
    int64_t inventory_soft_limit = 1000;
};

struct QuoteIntent {
    bool should_quote_bid{false};
    bool should_quote_ask{false};
    bool bid_changed{false};
    bool ask_changed{false};
    lob::Price bid_price{0};
    lob::Price ask_price{0};
    lob::Quantity bid_qty{0};
    lob::Quantity ask_qty{0};
    double reservation_price{0.0};
    double half_spread{0.0};
    double sigma_ticks{0.0};
};

// Zero-allocation Avellaneda-Stoikov market making strategy engine.
// Computes:
//   Reservation price: r = s + alpha_imb - q_norm * gamma * sigma^2 * (T - t)
//   Optimal half-spread: delta = 0.5 * gamma * sigma^2 * (T - t) + (1 / gamma) * ln(1 + gamma / kappa)
class AvellanedaStoikovStrategy {
public:
    explicit AvellanedaStoikovStrategy(const StrategyConfig& cfg = {}) noexcept
        : cfg_(cfg),
          sigma_sq_(cfg.initial_sigma_ticks * cfg.initial_sigma_ticks),
          spread_term_(compute_spread_term(cfg.gamma, cfg.kappa)) {}

    void reset() noexcept {
        has_prev_mid_ = false;
        prev_mid_ = 0.0;
        sigma_sq_ = cfg_.initial_sigma_ticks * cfg_.initial_sigma_ticks;
        has_last_quote_ = false;
        last_bid_ = 0;
        last_ask_ = 0;
        signals_computed_ = 0;
        quotes_updated_ = 0;
    }

    [[nodiscard]] QuoteIntent on_book_update(const lob::TopOfBook& tob,
                                             int64_t inventory) noexcept {
        QuoteIntent out{};
        if (!tob.has_bid || !tob.has_ask || tob.best_ask <= tob.best_bid) {
            return out;
        }
        ++signals_computed_;

        const double mid = 0.5 * (static_cast<double>(tob.best_bid) +
                                  static_cast<double>(tob.best_ask));

        // 1. Online EWMA tick variance estimator (zero-alloc, branch-light).
        if (has_prev_mid_) {
            const double diff = mid - prev_mid_;
            const double min_var = cfg_.min_sigma_ticks * cfg_.min_sigma_ticks;
            const double max_var = cfg_.max_sigma_ticks * cfg_.max_sigma_ticks;
            sigma_sq_ = (1.0 - cfg_.ewma_alpha) * sigma_sq_ + cfg_.ewma_alpha * (diff * diff);
            sigma_sq_ = std::clamp(sigma_sq_, min_var, max_var);
        }
        prev_mid_ = mid;
        has_prev_mid_ = true;

        // 2. Order-book imbalance micro-alpha: imb in [-1, 1].
        const double bid_q = static_cast<double>(tob.bid_qty);
        const double ask_q = static_cast<double>(tob.ask_qty);
        const double sum_q = bid_q + ask_q;
        const double imbalance = (sum_q > 0.0) ? ((bid_q - ask_q) / sum_q) : 0.0;

        // 3. Normalized inventory in lot units (prevents huge integer qty skew blow-ups).
        const double lot_size = (cfg_.quote_qty > 0) ? static_cast<double>(cfg_.quote_qty) : 1.0;
        const double q_norm = static_cast<double>(inventory) / lot_size;

        // 4. Avellaneda-Stoikov reservation price & optimal half-spread.
        const double risk_term = cfg_.gamma * sigma_sq_ * cfg_.horizon_sec;
        const double reservation = mid + (cfg_.imbalance_skew * imbalance) - (q_norm * risk_term);
        const double raw_half_spread = 0.5 * risk_term + spread_term_;
        const double half_spread = std::clamp(raw_half_spread,
                                              cfg_.min_half_spread_ticks,
                                              cfg_.max_half_spread_ticks);

        lob::Price bid_px = static_cast<lob::Price>(std::floor(reservation - half_spread));
        lob::Price ask_px = static_cast<lob::Price>(std::ceil(reservation + half_spread));

        // Ensure non-crossed, passive-safe quotes relative to each other.
        if (bid_px >= ask_px) {
            bid_px = static_cast<lob::Price>(std::floor(mid)) - 1;
            ask_px = static_cast<lob::Price>(std::ceil(mid)) + 1;
        }
        if (bid_px < 1) {
            bid_px = 1;
        }
        if (ask_px <= bid_px) {
            ask_px = bid_px + 1;
        }

        const bool allow_bid = (inventory < cfg_.inventory_soft_limit);
        const bool allow_ask = (inventory > -cfg_.inventory_soft_limit);

        out.should_quote_bid = allow_bid;
        out.should_quote_ask = allow_ask;
        out.bid_price = bid_px;
        out.ask_price = ask_px;
        out.bid_qty = cfg_.quote_qty;
        out.ask_qty = cfg_.quote_qty;
        out.reservation_price = reservation;
        out.half_spread = half_spread;
        out.sigma_ticks = std::sqrt(sigma_sq_);

        if (!has_last_quote_) {
            out.bid_changed = allow_bid;
            out.ask_changed = allow_ask;
            last_bid_ = bid_px;
            last_ask_ = ask_px;
            has_last_quote_ = true;
        } else {
            const lob::Price bid_diff = (bid_px >= last_bid_) ? (bid_px - last_bid_) : (last_bid_ - bid_px);
            const lob::Price ask_diff = (ask_px >= last_ask_) ? (ask_px - last_ask_) : (last_ask_ - ask_px);
            out.bid_changed = allow_bid && (bid_diff >= cfg_.requote_threshold);
            out.ask_changed = allow_ask && (ask_diff >= cfg_.requote_threshold);
            if (out.bid_changed) {
                last_bid_ = bid_px;
            }
            if (out.ask_changed) {
                last_ask_ = ask_px;
            }
        }

        if (out.bid_changed || out.ask_changed) {
            ++quotes_updated_;
        }
        return out;
    }

    [[nodiscard]] uint64_t signals_computed() const noexcept { return signals_computed_; }
    [[nodiscard]] uint64_t quotes_updated() const noexcept { return quotes_updated_; }
    [[nodiscard]] const StrategyConfig& config() const noexcept { return cfg_; }

private:
    static double compute_spread_term(double gamma, double kappa) noexcept {
        if (gamma <= 1e-9 || kappa <= 1e-9) {
            return 1.0;
        }
        return (1.0 / gamma) * std::log(1.0 + (gamma / kappa));
    }

    StrategyConfig cfg_;
    double sigma_sq_{2.25};
    double spread_term_{1.0};
    double prev_mid_{0.0};
    bool has_prev_mid_{false};
    bool has_last_quote_{false};
    lob::Price last_bid_{0};
    lob::Price last_ask_{0};
    uint64_t signals_computed_{0};
    uint64_t quotes_updated_{0};
};

}  // namespace amm
