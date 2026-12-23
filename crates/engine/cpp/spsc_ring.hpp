// Bounded lock-free ring for exactly one producer thread and one consumer thread.
//
// - No locks, no CAS and no allocation after construction: each side does one release store.
// - `tail_` is written only by the producer and `head_` only by the consumer. They live on separate
//   cache lines, so the two cores don't fight over one line (false sharing).
// - Each side keeps a private copy of the other side's index and re-reads the shared one only when
//   the ring looks full/empty, which avoids a cache miss on most operations.
// - Slots are written and read in place (claim/publish, front/pop): no extra copy.
#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <stdexcept>

namespace md {

// Fixed rather than std::hardware_destructive_interference_size, whose value can change with
// compiler flags. 128 because x86 prefetches cache lines in pairs.
inline constexpr std::size_t kCacheLine = 128;

template <typename T>
class SpscRing {
public:
    explicit SpscRing(std::size_t capacity) : mask_(capacity - 1) {
        if (capacity < 2 || (capacity & (capacity - 1)) != 0) {
            throw std::invalid_argument("ring capacity must be a power of two >= 2");
        }
        slots_ = std::make_unique<T[]>(capacity);
    }
    SpscRing(const SpscRing&) = delete;
    SpscRing& operator=(const SpscRing&) = delete;

    // ---- producer side ----

    // Next free slot, or nullptr when the ring is full. Fill it, then call publish().
    T* claim() noexcept {
        const auto tail = tail_.load(std::memory_order_relaxed);
        if (tail - cached_head_ > mask_) {
            cached_head_ = head_.load(std::memory_order_acquire);
            if (tail - cached_head_ > mask_) return nullptr;
        }
        return &slots_[tail & mask_];
    }
    void publish() noexcept {
        // release: the slot's contents become visible before the new index does.
        tail_.store(tail_.load(std::memory_order_relaxed) + 1, std::memory_order_release);
    }

    // ---- consumer side ----

    // Oldest unread slot, or nullptr when the ring is empty. Valid until pop().
    const T* front() noexcept {
        const auto head = head_.load(std::memory_order_relaxed);
        if (head == cached_tail_) {
            cached_tail_ = tail_.load(std::memory_order_acquire);
            if (head == cached_tail_) return nullptr;
        }
        return &slots_[head & mask_];
    }
    void pop() noexcept {
        head_.store(head_.load(std::memory_order_relaxed) + 1, std::memory_order_release);
    }

    // Approximate; safe from any thread (metrics).
    std::size_t size() const noexcept {
        const auto head = head_.load(std::memory_order_acquire);
        const auto tail = tail_.load(std::memory_order_acquire);
        const auto n = static_cast<std::size_t>(tail - head);
        return n > capacity() ? capacity() : n;  // the head may have moved between the two loads
    }
    std::size_t capacity() const noexcept { return static_cast<std::size_t>(mask_) + 1; }

private:
    const std::uint64_t mask_;
    std::unique_ptr<T[]> slots_;

    alignas(kCacheLine) std::atomic<std::uint64_t> tail_{0};  // written by the producer
    std::uint64_t cached_head_{0};                            // producer's private copy
    alignas(kCacheLine) std::atomic<std::uint64_t> head_{0};  // written by the consumer
    std::uint64_t cached_tail_{0};                            // consumer's private copy
};

}  // namespace md
