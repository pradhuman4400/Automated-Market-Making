#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>

namespace amm {

enum class AllocPolicy : uint8_t {
    Allow = 0,  // Normal startup/teardown allocations
    Count = 1,  // Allow but count heap allocations
    Abort = 2,  // Zero-allocation hot path: print diagnostic and abort immediately
};

struct AllocGuardStats {
    uint64_t alloc_calls{0};
    uint64_t alloc_bytes{0};
    uint64_t free_calls{0};
};

void set_alloc_policy(AllocPolicy policy) noexcept;
[[nodiscard]] AllocPolicy get_alloc_policy() noexcept;
void reset_alloc_stats() noexcept;
[[nodiscard]] AllocGuardStats get_alloc_stats() noexcept;

// RAII scope guard that enforces a policy for the duration of a hot-path block
// and restores the previous policy on scope exit.
class ScopedAllocGuard {
public:
    explicit ScopedAllocGuard(AllocPolicy policy) noexcept
        : prev_(get_alloc_policy()) {
        set_alloc_policy(policy);
    }

    ~ScopedAllocGuard() noexcept {
        set_alloc_policy(prev_);
    }

    ScopedAllocGuard(const ScopedAllocGuard&) = delete;
    ScopedAllocGuard& operator=(const ScopedAllocGuard&) = delete;

private:
    AllocPolicy prev_;
};

}  // namespace amm
