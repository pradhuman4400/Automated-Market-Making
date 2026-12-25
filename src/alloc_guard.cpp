#include "amm/alloc_guard.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <new>

#if defined(_WIN32)
#include <io.h>
#else
#include <unistd.h>
#endif

namespace {

std::atomic<uint8_t> g_policy{static_cast<uint8_t>(amm::AllocPolicy::Allow)};
std::atomic<uint64_t> g_alloc_calls{0};
std::atomic<uint64_t> g_alloc_bytes{0};
std::atomic<uint64_t> g_free_calls{0};

// Allocation-free stderr write for abort diagnostics.
void write_stderr_raw(const char* msg, std::size_t len) noexcept {
#if defined(_WIN32)
    (void)_write(2, msg, static_cast<unsigned int>(len));
#else
    (void)::write(2, msg, len);
#endif
}

[[noreturn]] void hot_path_abort(std::size_t size) noexcept {
    static constexpr char kPrefix[] =
        "\n[FATAL] Zero-allocation hot-path violation: operator new called (bytes=";
    write_stderr_raw(kPrefix, sizeof(kPrefix) - 1);

    char num_buf[24];
    std::size_t pos = sizeof(num_buf);
    if (size == 0) {
        num_buf[--pos] = '0';
    } else {
        while (size > 0 && pos > 0) {
            num_buf[--pos] = static_cast<char>('0' + (size % 10));
            size /= 10;
        }
    }
    write_stderr_raw(num_buf + pos, sizeof(num_buf) - pos);

    static constexpr char kSuffix[] = ")\n";
    write_stderr_raw(kSuffix, sizeof(kSuffix) - 1);
    std::abort();
}

void* checked_alloc(std::size_t size) {
    const auto policy = static_cast<amm::AllocPolicy>(
        g_policy.load(std::memory_order_relaxed));
    if (policy == amm::AllocPolicy::Abort) {
        hot_path_abort(size);
    }
    if (policy == amm::AllocPolicy::Count) {
        g_alloc_calls.fetch_add(1, std::memory_order_relaxed);
        g_alloc_bytes.fetch_add(static_cast<uint64_t>(size), std::memory_order_relaxed);
    }
    if (size == 0) {
        size = 1;
    }
    void* p = std::malloc(size);
    if (!p) {
        throw std::bad_alloc{};
    }
    return p;
}

void* checked_alloc_aligned(std::size_t size, std::size_t alignment) {
    const auto policy = static_cast<amm::AllocPolicy>(
        g_policy.load(std::memory_order_relaxed));
    if (policy == amm::AllocPolicy::Abort) {
        hot_path_abort(size);
    }
    if (policy == amm::AllocPolicy::Count) {
        g_alloc_calls.fetch_add(1, std::memory_order_relaxed);
        g_alloc_bytes.fetch_add(static_cast<uint64_t>(size), std::memory_order_relaxed);
    }
    if (size == 0) {
        size = alignment;
    }
#if defined(_WIN32)
    void* p = _aligned_malloc(size, alignment);
#else
    const std::size_t rounded = ((size + alignment - 1) / alignment) * alignment;
    void* p = std::aligned_alloc(alignment, rounded);
#endif
    if (!p) {
        throw std::bad_alloc{};
    }
    return p;
}

void checked_free(void* p) noexcept {
    if (!p) {
        return;
    }
    const auto policy = static_cast<amm::AllocPolicy>(
        g_policy.load(std::memory_order_relaxed));
    if (policy == amm::AllocPolicy::Count) {
        g_free_calls.fetch_add(1, std::memory_order_relaxed);
    }
    std::free(p);
}

void checked_free_aligned(void* p) noexcept {
    if (!p) {
        return;
    }
    const auto policy = static_cast<amm::AllocPolicy>(
        g_policy.load(std::memory_order_relaxed));
    if (policy == amm::AllocPolicy::Count) {
        g_free_calls.fetch_add(1, std::memory_order_relaxed);
    }
#if defined(_WIN32)
    _aligned_free(p);
#else
    std::free(p);
#endif
}

}  // namespace

namespace amm {

void set_alloc_policy(AllocPolicy policy) noexcept {
    g_policy.store(static_cast<uint8_t>(policy), std::memory_order_release);
}

AllocPolicy get_alloc_policy() noexcept {
    return static_cast<AllocPolicy>(g_policy.load(std::memory_order_acquire));
}

void reset_alloc_stats() noexcept {
    g_alloc_calls.store(0, std::memory_order_relaxed);
    g_alloc_bytes.store(0, std::memory_order_relaxed);
    g_free_calls.store(0, std::memory_order_relaxed);
}

AllocGuardStats get_alloc_stats() noexcept {
    return AllocGuardStats{
        g_alloc_calls.load(std::memory_order_relaxed),
        g_alloc_bytes.load(std::memory_order_relaxed),
        g_free_calls.load(std::memory_order_relaxed),
    };
}

}  // namespace amm

// Global operator new / delete overrides (C++17/20/23 aligned + sized forms).
void* operator new(std::size_t size) {
    return checked_alloc(size);
}
void* operator new[](std::size_t size) {
    return checked_alloc(size);
}
void* operator new(std::size_t size, const std::nothrow_t&) noexcept {
    const auto policy = static_cast<amm::AllocPolicy>(
        g_policy.load(std::memory_order_relaxed));
    if (policy == amm::AllocPolicy::Abort) {
        hot_path_abort(size);
    }
    if (policy == amm::AllocPolicy::Count) {
        g_alloc_calls.fetch_add(1, std::memory_order_relaxed);
        g_alloc_bytes.fetch_add(static_cast<uint64_t>(size), std::memory_order_relaxed);
    }
    return std::malloc(size == 0 ? 1 : size);
}
void* operator new[](std::size_t size, const std::nothrow_t&) noexcept {
    return ::operator new(size, std::nothrow);
}

void* operator new(std::size_t size, std::align_val_t al) {
    return checked_alloc_aligned(size, static_cast<std::size_t>(al));
}
void* operator new[](std::size_t size, std::align_val_t al) {
    return checked_alloc_aligned(size, static_cast<std::size_t>(al));
}
void* operator new(std::size_t size, std::align_val_t al, const std::nothrow_t&) noexcept {
    const auto policy = static_cast<amm::AllocPolicy>(
        g_policy.load(std::memory_order_relaxed));
    if (policy == amm::AllocPolicy::Abort) {
        hot_path_abort(size);
    }
    if (policy == amm::AllocPolicy::Count) {
        g_alloc_calls.fetch_add(1, std::memory_order_relaxed);
        g_alloc_bytes.fetch_add(static_cast<uint64_t>(size), std::memory_order_relaxed);
    }
    const std::size_t a = static_cast<std::size_t>(al);
#if defined(_WIN32)
    return _aligned_malloc(size == 0 ? a : size, a);
#else
    const std::size_t rounded = ((size + a - 1) / a) * a;
    return std::aligned_alloc(a, rounded == 0 ? a : rounded);
#endif
}
void* operator new[](std::size_t size, std::align_val_t al, const std::nothrow_t&) noexcept {
    return ::operator new(size, al, std::nothrow);
}

void operator delete(void* p) noexcept { checked_free(p); }
void operator delete[](void* p) noexcept { checked_free(p); }
void operator delete(void* p, std::size_t) noexcept { checked_free(p); }
void operator delete[](void* p, std::size_t) noexcept { checked_free(p); }
void operator delete(void* p, const std::nothrow_t&) noexcept { checked_free(p); }
void operator delete[](void* p, const std::nothrow_t&) noexcept { checked_free(p); }

void operator delete(void* p, std::align_val_t) noexcept { checked_free_aligned(p); }
void operator delete[](void* p, std::align_val_t) noexcept { checked_free_aligned(p); }
void operator delete(void* p, std::size_t, std::align_val_t) noexcept { checked_free_aligned(p); }
void operator delete[](void* p, std::size_t, std::align_val_t) noexcept { checked_free_aligned(p); }
void operator delete(void* p, std::align_val_t, const std::nothrow_t&) noexcept { checked_free_aligned(p); }
void operator delete[](void* p, std::align_val_t, const std::nothrow_t&) noexcept { checked_free_aligned(p); }
