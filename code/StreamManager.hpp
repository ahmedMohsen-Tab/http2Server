#ifndef HTTP2_SERVER_STREAM_MANAGER_HPP_
#define HTTP2_SERVER_STREAM_MANAGER_HPP_

#include "Http2Request.hpp"
#include "Http2Response.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace http2::server {

/**
 * @file StreamManager.hpp
 * @brief O(1) server-side HTTP/2 stream demultiplexer, payload guard, and request dispatcher.
 */

/**
 * @class StreamManager
 * @brief Demultiplexes incoming client HTTP/2 streams and dispatches completed requests in O(1).
 */
class StreamManager final : public IHttp2EngineListener {
public:
    /**
     * @brief Direct C-style callback invoked synchronously when a valid HTTP/2 request completes.
     */
    using RequestCallback = void (*)(void* userContext,
                                     const Http2Request& request,
                                     Http2Response& response) noexcept;

    /**
     * @brief Callback invoked when @c StreamManager auto-generates a protocol/guard error (e.g. 413).
     */
    using GuardRejectCallback = void (*)(void* userContext,
                                         std::int32_t streamId,
                                         const Http2Response& errorResponse) noexcept;

    /**
     * @brief Callback invoked when an HTTP/2 @c PING @c ACK frame arrives on this connection.
     */
    using PingAckCallback = void (*)(void* userContext, std::uint64_t opaquePayload) noexcept;

    static constexpr std::size_t kMaxSlots = 256;
    static constexpr std::size_t kInitialHeaderReserveBytes = 1024;
    static constexpr std::size_t kInitialBodyReserveBytes = 4096;
    static constexpr std::size_t kInitialResponseBodyReserveBytes = 16384;

    StreamManager() noexcept = default;
    ~StreamManager() noexcept override = default;

    StreamManager(const StreamManager&) = delete;
    StreamManager& operator=(const StreamManager&) = delete;
    StreamManager(StreamManager&&) = delete;
    StreamManager& operator=(StreamManager&&) = delete;

    /**
     * @brief Pre-allocates request and response buffers across all @ref kMaxSlots slots.
     */
    [[nodiscard]] bool init(RequestCallback callback = nullptr,
                            void* userContext = nullptr,
                            std::size_t headerReserveBytes = kInitialHeaderReserveBytes,
                            std::size_t bodyReserveBytes = kInitialBodyReserveBytes) noexcept;

    void setRequestCallback(RequestCallback callback, void* userContext = nullptr) noexcept {
        m_callback = callback;
        m_userContext = userContext;
    }

    void setGuardCallbacks(GuardRejectCallback onReject,
                           PingAckCallback onPingAck) noexcept {
        m_rejectCallback = onReject;
        m_pingAckCallback = onPingAck;
    }

    void setConnectionContext(std::int32_t connectionId,
                              std::size_t maxBodyBytes) noexcept {
        m_connectionId = connectionId;
        m_maxBodyBytes = maxBodyBytes;
    }

    void onStreamBegin(std::int32_t streamId) noexcept override;

    void onHeader(std::int32_t streamId,
                  std::string_view name,
                  std::string_view value) noexcept override;

    void onDataChunk(std::int32_t streamId,
                     const std::byte* data,
                     std::size_t size) noexcept override;

    void onRequestComplete(std::int32_t streamId) noexcept override;

    void onStreamClose(std::int32_t streamId,
                       std::uint32_t errorCode) noexcept override;

    void onPingAck(std::uint64_t opaquePayload) noexcept override;

    /**
     * @brief Checks in O(1) whether @p streamId is currently open on this connection.
     */
    [[nodiscard]] bool isStreamOpen(std::int32_t streamId) const noexcept;

    /**
     * @brief Checks whether @p streamId exceeded @c 2x the maximum body size mid-stream (for immediate RST).
     */
    [[nodiscard]] bool shouldAbortOversizedStream(std::int32_t streamId) const noexcept;

    /**
     * @brief Marks a dispatched stream as deferred: its reply must arrive before @p deadlineMs
     *        (monotonic milliseconds). Returns false if @p streamId is not open.
     */
    bool markDeferred(std::int32_t streamId, std::uint64_t deadlineMs) noexcept;

    /**
     * @brief Claims the single reply of a deferred stream. Returns false if the stream is closed,
     *        was never deferred, or was already answered (by the app or by its deadline).
     */
    [[nodiscard]] bool claimDeferredReply(std::int32_t streamId) noexcept;

    /**
     * @brief Claims up to @p capacity deferred streams whose deadline is `< nowMs` and writes
     *        their stream IDs to @p out. Returns how many were written.
     */
    [[nodiscard]] std::size_t takeExpiredDeferred(std::uint64_t nowMs,
                                                  std::int32_t* out,
                                                  std::size_t capacity) noexcept;

    [[nodiscard]] std::size_t activeStreamCount() const noexcept {
        return m_activeCount;
    }

    void clear() noexcept;

private:
    struct StreamSlot {
        std::int32_t activeStreamId {-1};
        bool dispatched {false};
        bool payloadTooLarge {false};
        std::size_t receivedBodyBytes {0};
        Http2Request request {};
    };

    /// Returned by findSlotIndex() when the stream has no slot.
    static constexpr std::size_t kNoSlot = kMaxSlots;

    [[nodiscard]] std::size_t findSlotIndex(std::int32_t streamId) const noexcept;
    [[nodiscard]] StreamSlot* findActiveSlot(std::int32_t streamId) noexcept;
    [[nodiscard]] const StreamSlot* findActiveSlot(std::int32_t streamId) const noexcept;

    RequestCallback m_callback {nullptr};
    GuardRejectCallback m_rejectCallback {nullptr};
    PingAckCallback m_pingAckCallback {nullptr};
    void* m_userContext {nullptr};

    std::int32_t m_connectionId {-1};
    std::size_t m_maxBodyBytes {0};

    Http2Response m_scratchResponse {};
    std::array<StreamSlot, kMaxSlots> m_slots {};

    /// Reply deadline per slot in monotonic ms; 0 = no deferred reply pending.
    /// Kept apart from m_slots so the timer tick scans 2 KiB instead of every slot.
    std::array<std::uint64_t, kMaxSlots> m_replyDeadlineMs {};
    std::size_t m_activeCount {0};

    /// Largest distance (in slots) between any open stream and its home slot.
    /// Lookups only need to check this many slots past the home slot.
    std::size_t m_maxProbeDistance {0};
};

} // namespace http2::server

#endif // HTTP2_SERVER_STREAM_MANAGER_HPP_
