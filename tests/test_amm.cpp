#include <cassert>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>

#include "amm/alloc_guard.hpp"
#include "amm/exchange_sim.hpp"
#include "amm/packet_recorder.hpp"
#include "amm/risk_gateway.hpp"
#include "amm/strategy_avellaneda_stoikov.hpp"
#include "lob/types.hpp"

namespace {

int g_passed = 0;

void check(bool cond, const char* msg) {
    if (!cond) {
        std::fprintf(stderr, "[FAIL] %s\n", msg);
        std::abort();
    }
}

void test_alloc_guard_counts() {
    amm::reset_alloc_stats();
    {
        amm::ScopedAllocGuard guard(amm::AllocPolicy::Count);
        volatile int* p = new int(42);
        check(*p == 42, "new int value");
        delete p;
    }
    const auto st = amm::get_alloc_stats();
    check(st.alloc_calls == 1, "expected exactly 1 allocation call");
    check(st.free_calls == 1, "expected exactly 1 free call");
    std::printf("[PASS] test_alloc_guard_counts\n");
    ++g_passed;
}

void test_packet_recorder_roundtrip() {
    const std::string path = "test_roundtrip.pktlog";
    amm::PacketRecorder rec(64 * 1024);
    rec.reset(2611000000ULL, 12345ULL);

    const uint8_t p1[] = {0x01, 0x02, 0x03, 0x04, 0xAA};
    const uint8_t p2[] = {0xDE, 0xAD, 0xBE, 0xEF};

    {
        amm::ScopedAllocGuard guard(amm::AllocPolicy::Abort);
        check(rec.record(100, 1000, 0, p1, sizeof(p1)), "record pkt 1");
        check(rec.record(250, 2500, 1, p2, sizeof(p2)), "record pkt 2");
    }
    check(rec.packet_count() == 2, "packet count == 2");
    check(rec.flush_to_file(path), "flush_to_file");

    amm::PacketReplayer rep;
    check(rep.load_from_file(path), "load_from_file");
    check(rep.header().packet_count == 2, "header count == 2");
    check(rep.header().seed == 12345ULL, "header seed match");

    amm::RecordedPacketView v{};
    {
        amm::ScopedAllocGuard guard(amm::AllocPolicy::Abort);
        check(rep.next(v), "read pkt 1");
        check(v.timestamp_ns == 100 && v.tsc == 1000 && v.leg == 0 && v.length == sizeof(p1), "pkt 1 header");
        check(std::memcmp(v.payload, p1, sizeof(p1)) == 0, "pkt 1 payload");

        check(rep.next(v), "read pkt 2");
        check(v.timestamp_ns == 250 && v.tsc == 2500 && v.leg == 1 && v.length == sizeof(p2), "pkt 2 header");
        check(std::memcmp(v.payload, p2, sizeof(p2)) == 0, "pkt 2 payload");

        check(!rep.next(v), "EOF");
    }
    std::remove(path.c_str());
    std::printf("[PASS] test_packet_recorder_roundtrip\n");
    ++g_passed;
}

void test_avellaneda_stoikov_skew() {
    amm::StrategyConfig cfg{};
    cfg.gamma = 0.1;
    cfg.kappa = 1.5;
    cfg.horizon_sec = 5.0;
    cfg.quote_qty = 100;
    cfg.requote_threshold = 1;
    cfg.imbalance_skew = 0.0;

    amm::AvellanedaStoikovStrategy strat(cfg);
    lob::TopOfBook tob{};
    tob.has_bid = true;
    tob.has_ask = true;
    tob.best_bid = 1000;
    tob.best_ask = 1002;
    tob.bid_qty = 500;
    tob.ask_qty = 500;

    amm::QuoteIntent flat{}, long_q{}, short_q{};
    {
        amm::ScopedAllocGuard guard(amm::AllocPolicy::Abort);
        flat = strat.on_book_update(tob, 0);
        long_q = strat.on_book_update(tob, 500);
        short_q = strat.on_book_update(tob, -500);
    }
    check(flat.bid_price < flat.ask_price, "flat quote non-crossed");
    check(long_q.reservation_price < flat.reservation_price, "long inventory lowers reservation price");
    check(short_q.reservation_price > flat.reservation_price, "short inventory raises reservation price");
    std::printf("[PASS] test_avellaneda_stoikov_skew\n");
    ++g_passed;
}

void test_risk_gateway_checks() {
    amm::RiskConfig cfg{};
    cfg.max_position = 200;
    cfg.max_order_qty = 100;
    cfg.max_collar_ticks = 10;
    cfg.max_orders_per_window = 2;
    cfg.rate_window_ns = 1000;
    cfg.max_drawdown_ticks = -50.0;

    amm::RiskGateway rg(cfg);
    {
        amm::ScopedAllocGuard guard(amm::AllocPolicy::Abort);
        check(rg.check(lob::Side::Buy, 1000, 100, 1000, 0, 1005, true, 100) == amm::RiskReject::None, "normal buy");
        check(rg.check(lob::Side::Buy, 1000, 150, 1000, 0, 1005, true, 100) == amm::RiskReject::MaxOrderSize, "max order qty");
        check(rg.check(lob::Side::Buy, 1000, 100, 1000, 150, 1005, true, 100) == amm::RiskReject::MaxPosition, "max pos");
        check(rg.check(lob::Side::Buy, 1050, 50, 1000, 0, 1060, true, 100) == amm::RiskReject::FatFingerCollar, "collar");
        check(rg.check(lob::Side::Buy, 1006, 50, 1000, 0, 1005, true, 100) == amm::RiskReject::SelfCross, "self cross");
        check(rg.check(lob::Side::Sell, 1002, 50, 1000, 0, 1000, true, 200) == amm::RiskReject::None, "second allowed");
        check(rg.check(lob::Side::Sell, 1002, 50, 1000, 0, 1000, true, 300) == amm::RiskReject::RateLimited, "rate limited");
        check(rg.check(lob::Side::Sell, 1002, 50, 1000, 0, 1000, true, 2000) == amm::RiskReject::None, "window reset");

        rg.update_pnl(-100.0);
        check(rg.is_killed(), "kill switch tripped");
        check(rg.check(lob::Side::Buy, 1000, 10, 1000, 0, 1005, true, 3000) == amm::RiskReject::KillSwitch, "blocked by kill switch");
    }
    std::printf("[PASS] test_risk_gateway_checks\n");
    ++g_passed;
}

void test_exchange_sim_fifo_and_latency() {
    amm::ExchangeSimConfig cfg{};
    cfg.order_latency_ns = 100;
    cfg.exec_latency_ns = 100;
    cfg.latency_jitter_ns = 0;
    cfg.maker_rebate_ticks = 0.05;
    cfg.taker_fee_ticks = 0.10;

    amm::ExchangeSimulator ex(0, 4096, cfg);
    uint64_t exec_count = 0;
    uint64_t fills = 0;
    auto on_exec = [&](const lob::ExecReport& r) {
        ++exec_count;
        if (r.exec_type == lob::ExecType::Trade) {
            ++fills;
        }
    };

    // Market order rests 100 shares at bid 1000 ahead of strategy.
    lob::OrderCommand m1{1, 1000, 10, 100, 0, lob::CmdType::Add, lob::Side::Buy,
                         lob::OrderType::Limit, lob::TimeInForce::GTC, lob::StpPolicy::None, {}};
    // Market ask at 1004 to establish TOB.
    lob::OrderCommand m2{2, 1004, 20, 100, 0, lob::CmdType::Add, lob::Side::Sell,
                         lob::OrderType::Limit, lob::TimeInForce::GTC, lob::StpPolicy::None, {}};
    // Strategy rests 50 shares at bid 1000 (behind m1!).
    lob::OrderCommand s1{1'000'000'000'000ULL, 1000, 25, 50, amm::kStrategyTraderId,
                         lob::CmdType::Add, lob::Side::Buy,
                         lob::OrderType::Limit, lob::TimeInForce::GTC, lob::StpPolicy::CancelResting, {}};
    // Market sell 120 shares at 1000 -> fills m1 (100) then strategy s1 (20 partial fill)!
    lob::OrderCommand m3{3, 1000, 200, 120, 0, lob::CmdType::Add, lob::Side::Sell,
                         lob::OrderType::Limit, lob::TimeInForce::IOC, lob::StpPolicy::None, {}};

    {
        amm::ScopedAllocGuard guard(amm::AllocPolicy::Abort);
        ex.process_market_cmd(m1, 10, on_exec);
        ex.process_market_cmd(m2, 20, on_exec);
        ex.submit_strategy_order(s1, 25);
        // At t=50, s1 is still in flight due to 100ns latency -> not executed yet.
        ex.process_market_cmd(m3, 200, on_exec);
        ex.flush_all(10000, on_exec);
    }

    check(ex.stats().strat_cmds_executed == 1, "strategy order executed after latency");
    check(ex.stats().queue_ahead_sum == 100, "queue ahead tracked == 100");
    check(ex.stats().strat_fills == 1, "partial FIFO fill == 1");
    check(ex.stats().strat_filled_qty == 20, "partial FIFO filled qty == 20");
    check(ex.stats().position == 20, "position == +20");
    check(fills == 1, "callback saw 1 fill");
    check(exec_count >= 2, "callback saw accept + fill");
    check(ex.validate_invariants(), "exchange book invariants valid");

    std::printf("[PASS] test_exchange_sim_fifo_and_latency\n");
    ++g_passed;
}

}  // namespace

int main() {
    test_alloc_guard_counts();
    test_packet_recorder_roundtrip();
    test_avellaneda_stoikov_skew();
    test_risk_gateway_checks();
    test_exchange_sim_fifo_and_latency();
    std::printf("\nAll %d AMM unit tests PASSED (0 hot-path heap allocations).\n", g_passed);
    return 0;
}
