#pragma once

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <type_traits>

#include "feed/myalloc_memory.hpp"

namespace amm {

inline constexpr uint32_t kPktLogMagic = 0x544B5041U;  // "APKT" little-endian
inline constexpr uint32_t kPktLogVersion = 1U;
inline constexpr std::size_t kMaxRecordedPacketBytes = 1500;

#pragma pack(push, 1)
struct PktLogFileHeader {
    uint32_t magic{kPktLogMagic};
    uint32_t version{kPktLogVersion};
    uint64_t packet_count{0};
    uint64_t total_bytes{0};
    uint64_t tsc_hz{0};
    uint64_t seed{0};
};
static_assert(sizeof(PktLogFileHeader) == 40);

struct PktLogRecordHeader {
    uint64_t timestamp_ns{0};
    uint64_t tsc{0};
    uint32_t leg{0};       // 0 = Feed A, 1 = Feed B, 2 = TCP Recovery
    uint16_t length{0};    // Raw UDP payload length in bytes
    uint16_t reserved{0};
};
static_assert(sizeof(PktLogRecordHeader) == 24);
#pragma pack(pop)

// Zero-allocation (post-init) flat binary packet recorder backed by myalloc.
// Records every raw UDP packet + monotonic/TSC timestamp into a pre-allocated
// contiguous memory arena, then flushes deterministically to disk outside the hot path.
class PacketRecorder {
public:
    explicit PacketRecorder(std::size_t capacity_bytes = 64ULL * 1024ULL * 1024ULL)
        : buffer_(capacity_bytes),
          capacity_(capacity_bytes) {}

    void reset(uint64_t tsc_hz = 0, uint64_t seed = 0) noexcept {
        write_pos_ = 0;
        packet_count_ = 0;
        dropped_count_ = 0;
        tsc_hz_ = tsc_hz;
        seed_ = seed;
    }

    // Hot-path safe: zero heap allocations, zero syscalls, single memcpy.
    [[nodiscard]] bool record(uint64_t timestamp_ns,
                              uint64_t tsc,
                              uint32_t leg,
                              const uint8_t* payload,
                              std::size_t len) noexcept {
        if (len > kMaxRecordedPacketBytes) {
            ++dropped_count_;
            return false;
        }
        const std::size_t needed = sizeof(PktLogRecordHeader) + len;
        if (write_pos_ + needed > capacity_) {
            ++dropped_count_;
            return false;
        }
        PktLogRecordHeader hdr{};
        hdr.timestamp_ns = timestamp_ns;
        hdr.tsc = tsc;
        hdr.leg = leg;
        hdr.length = static_cast<uint16_t>(len);
        hdr.reserved = 0;

        uint8_t* dst = buffer_.data() + write_pos_;
        std::memcpy(dst, &hdr, sizeof(hdr));
        if (len > 0 && payload != nullptr) {
            std::memcpy(dst + sizeof(hdr), payload, len);
        }
        write_pos_ += needed;
        ++packet_count_;
        return true;
    }

    // Cold-path flush to binary file.
    [[nodiscard]] bool flush_to_file(const std::string& path) const noexcept {
        std::FILE* f = std::fopen(path.c_str(), "wb");
        if (!f) {
            return false;
        }
        PktLogFileHeader fhdr{};
        fhdr.magic = kPktLogMagic;
        fhdr.version = kPktLogVersion;
        fhdr.packet_count = packet_count_;
        fhdr.total_bytes = write_pos_;
        fhdr.tsc_hz = tsc_hz_;
        fhdr.seed = seed_;

        bool ok = (std::fwrite(&fhdr, sizeof(fhdr), 1, f) == 1);
        if (ok && write_pos_ > 0) {
            ok = (std::fwrite(buffer_.data(), 1, write_pos_, f) == write_pos_);
        }
        if (std::fclose(f) != 0) {
            ok = false;
        }
        return ok;
    }

    [[nodiscard]] uint64_t packet_count() const noexcept { return packet_count_; }
    [[nodiscard]] uint64_t dropped_count() const noexcept { return dropped_count_; }
    [[nodiscard]] std::size_t bytes_used() const noexcept { return write_pos_; }
    [[nodiscard]] std::size_t capacity_bytes() const noexcept { return capacity_; }

private:
    feed::mem::MyAllocBuffer<uint8_t> buffer_;
    std::size_t capacity_{0};
    std::size_t write_pos_{0};
    uint64_t packet_count_{0};
    uint64_t dropped_count_{0};
    uint64_t tsc_hz_{0};
    uint64_t seed_{0};
};

struct RecordedPacketView {
    uint64_t timestamp_ns{0};
    uint64_t tsc{0};
    uint32_t leg{0};
    uint16_t length{0};
    const uint8_t* payload{nullptr};
};

// Zero-allocation (post-load) bit-for-bit deterministic packet replayer.
// Loads the entire capture into a myalloc-backed contiguous buffer so replay
// hot path performs zero heap allocations and zero syscalls.
class PacketReplayer {
public:
    PacketReplayer() noexcept = default;

    [[nodiscard]] bool load_from_file(const std::string& path) {
        std::FILE* f = std::fopen(path.c_str(), "rb");
        if (!f) {
            return false;
        }
        PktLogFileHeader fhdr{};
        if (std::fread(&fhdr, sizeof(fhdr), 1, f) != 1) {
            std::fclose(f);
            return false;
        }
        if (fhdr.magic != kPktLogMagic || fhdr.version != kPktLogVersion) {
            std::fclose(f);
            return false;
        }
        buffer_.reset(static_cast<std::size_t>(fhdr.total_bytes));
        if (fhdr.total_bytes > 0) {
            const std::size_t got = std::fread(buffer_.data(), 1, static_cast<std::size_t>(fhdr.total_bytes), f);
            if (got != static_cast<std::size_t>(fhdr.total_bytes)) {
                std::fclose(f);
                buffer_.release();
                return false;
            }
        }
        std::fclose(f);
        header_ = fhdr;
        read_pos_ = 0;
        read_count_ = 0;
        return true;
    }

    void rewind() noexcept {
        read_pos_ = 0;
        read_count_ = 0;
    }

    [[nodiscard]] bool next(RecordedPacketView& out) noexcept {
        if (read_pos_ + sizeof(PktLogRecordHeader) > header_.total_bytes) {
            return false;
        }
        PktLogRecordHeader rhdr{};
        std::memcpy(&rhdr, buffer_.data() + read_pos_, sizeof(rhdr));
        const std::size_t next_pos = read_pos_ + sizeof(rhdr) + rhdr.length;
        if (next_pos > header_.total_bytes) {
            return false;
        }
        out.timestamp_ns = rhdr.timestamp_ns;
        out.tsc = rhdr.tsc;
        out.leg = rhdr.leg;
        out.length = rhdr.length;
        out.payload = buffer_.data() + read_pos_ + sizeof(rhdr);
        read_pos_ = next_pos;
        ++read_count_;
        return true;
    }

    [[nodiscard]] const PktLogFileHeader& header() const noexcept { return header_; }
    [[nodiscard]] uint64_t read_count() const noexcept { return read_count_; }

private:
    feed::mem::MyAllocBuffer<uint8_t> buffer_;
    PktLogFileHeader header_{};
    std::size_t read_pos_{0};
    uint64_t read_count_{0};
};

}  // namespace amm
