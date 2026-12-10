#ifndef HTTP2_SERVER_ASYNC_RESPONSE_QUEUE_HPP_
#define HTTP2_SERVER_ASYNC_RESPONSE_QUEUE_HPP_

#include "Http2Response.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>

namespace http2::server {

/**
 * @file AsyncResponseQueue.hpp
 * @brief Lock-free bounded Multi-Producer Single-Consumer (MPSC) ring buffer for async 5G SBI replies.
 */

/**
 * @class AsyncResponseQueue
 * @brief Pre-allocated Vyukov lock-free MPSC ring buffer transferring deferred @ref Http2Response
 *        objects from arbitrary 5G NF worker threads onto the single @c epoll reactor thread.
 *
 * @par Zero-Allocation Hot Path:
 * Every ring slot pre-reserves header and body arenas during @ref init, so @ref tryEnqueue copies
 * response headers and payloads without heap allocations on normal SBI message sizes.
 */
class AsyncResponseQueue final {
public:
    AsyncResponseQueue() noexcept = default;
    ~AsyncResponseQueue() noexcept = default;

    AsyncResponseQueue(const AsyncResponseQueue&) = delete;
    AsyncResponseQueue& operator=(const AsyncResponseQueue&) = delete;
    AsyncResponseQueue(AsyncResponseQueue&&) = delete;
    AsyncResponseQueue& operator=(AsyncResponseQueue&&) = delete;

    /**
     * @brief Allocates the ring buffer (rounding @p minCapacity up to a power of two >= 2)
     *        and pre-reserves response buffers in every slot.
     */
    [[nodiscard]] bool init(std::size_t minCapacity,
                            std::size_t headerReserveBytes = 1024,
                            std::size_t bodyReserveBytes = 4096) noexcept {
        std::size_t cap = 2;
        while (cap < minCapacity) {
            cap <<= 1U;
        }

        try {
            m_slots = std::make_unique<Slot[]>(cap);
            for (std::size_t i = 0; i < cap; ++i) {
                m_slots[i].sequence.store(i, std::memory_order_relaxed);
                m_slots[i].response.reserve(headerReserveBytes, bodyReserveBytes);
                m_slots[i].response.reset();
            }
            m_capacity = cap;
            m_mask = cap - 1U;
            m_enqueuePos.store(0, std::memory_order_relaxed);
            m_dequeuePos = 0;
            return true;
        } catch (...) {
            m_slots.reset();
            m_capacity = 0;
            m_mask = 0;
            return false;
        }
    }

    /**
     * @brief Enqueues a deferred HTTP/2 response from any producer thread without locks.
     *
     * @return @c true if enqueued; @c false if the queue is uninitialized, full, or copy failed.
     */
    [[nodiscard]] bool tryEnqueue(std::int32_t connectionId,
                                  std::int32_t streamId,
                                  const Http2Response& response) noexcept {
        if (!m_slots || connectionId <= 0 || streamId <= 0) [[unlikely]] {
            return false;
        }

        Slot* slot = nullptr;
        std::size_t pos = m_enqueuePos.load(std::memory_order_relaxed);

        for (;;) {
            slot = &m_slots[pos & m_mask];
            const std::size_t seq = slot->sequence.load(std::memory_order_acquire);
            const auto diff = static_cast<std::intptr_t>(seq) - static_cast<std::intptr_t>(pos);

            if (diff == 0) [[likely]] {
                if (m_enqueuePos.compare_exchange_weak(
                        pos, pos + 1U, std::memory_order_relaxed, std::memory_order_relaxed)) {
                    break;
                }
            } else if (diff < 0) {
                // Ring buffer is full.
                return false;
            } else {
                pos = m_enqueuePos.load(std::memory_order_relaxed);
            }
        }

        slot->connectionId = connectionId;
        slot->streamId = streamId;
        const bool copied = slot->response.copyFrom(response);
        slot->valid = copied;

        // After this store the consumer owns the slot (it may already be reset or reused),
        // so return the local copy instead of reading slot->valid again.
        slot->sequence.store(pos + 1U, std::memory_order_release);
        return copied;
    }

    /**
     * @brief Dequeues the next ready response on the single consumer (@c epoll reactor) thread.
     *
     * Invokes @p consumer `(connectionId, streamId, response)` in-place before releasing the slot,
     * avoiding an extra copy on the consumer side.
     */
    template <typename ConsumerFn>
    std::size_t drainAll(ConsumerFn&& consumer) noexcept {
        if (!m_slots) [[unlikely]] {
            return 0U;
        }

        std::size_t count = 0;
        for (;;) {
            Slot& slot = m_slots[m_dequeuePos & m_mask];
            const std::size_t seq = slot.sequence.load(std::memory_order_acquire);
            const auto diff =
                static_cast<std::intptr_t>(seq) - static_cast<std::intptr_t>(m_dequeuePos + 1U);

            if (diff < 0) {
                break;
            }

            if (slot.valid) [[likely]] {
                consumer(slot.connectionId, slot.streamId, slot.response);
                ++count;
            }

            slot.response.reset();
            slot.valid = false;
            slot.sequence.store(m_dequeuePos + m_mask + 1U, std::memory_order_release);
            ++m_dequeuePos;
        }
        return count;
    }

private:
    struct alignas(64) Slot {
        std::atomic<std::size_t> sequence {0};
        std::int32_t connectionId {-1};
        std::int32_t streamId {-1};
        bool valid {false};
        Http2Response response {};
    };

    std::unique_ptr<Slot[]> m_slots {};
    std::size_t m_capacity {0};
    std::size_t m_mask {0};

    alignas(64) std::atomic<std::size_t> m_enqueuePos {0};
    alignas(64) std::size_t m_dequeuePos {0};
};

} // namespace http2::server

#endif // HTTP2_SERVER_ASYNC_RESPONSE_QUEUE_HPP_
