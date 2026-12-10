#ifndef HTTP2_SERVER_NGHTTP2_ENGINE_HPP_
#define HTTP2_SERVER_NGHTTP2_ENGINE_HPP_

#include "IHttp2Engine.hpp"

#include <cstddef>
#include <cstdint>

/**
 * @file nghttp2Engine.hpp
 * @brief Concrete HTTP/2 server protocol engine backed by the nghttp2 C library.
 */

/// Forward declaration of the opaque nghttp2 C session handle to avoid leaking C headers.
struct nghttp2_session;

namespace http2::server {

/**
 * @class NgHttp2Engine
 * @brief RAII C++ adapter encapsulating a server @c nghttp2_session behind @ref IHttp2Engine.
 */
class NgHttp2Engine final : public IHttp2Engine {
public:
    /**
     * @brief Internal per-stream response payload buffer node (defined in @c nghttp2Engine.cpp).
     */
    struct StreamBodyBuffer;

    NgHttp2Engine() noexcept = default;
    ~NgHttp2Engine() noexcept override;

    NgHttp2Engine(const NgHttp2Engine&) = delete;
    NgHttp2Engine& operator=(const NgHttp2Engine&) = delete;
    NgHttp2Engine(NgHttp2Engine&&) = delete;
    NgHttp2Engine& operator=(NgHttp2Engine&&) = delete;

    /**
     * @brief Configures local HTTP/2 @c SETTINGS parameters applied on the next @ref init call.
     */
    void configureSettings(std::uint32_t maxConcurrentStreams,
                           std::uint32_t initialWindowSize) noexcept {
        if (maxConcurrentStreams > 0) {
            m_maxConcurrentStreams = maxConcurrentStreams;
        }
        if (initialWindowSize > 0) {
            m_initialWindowSize = initialWindowSize;
        }
    }

    /**
     * @brief Initializes the @c nghttp2 server session, binds callbacks, and queues @c SETTINGS.
     */
    [[nodiscard]] bool init(IHttp2EngineListener* listener) noexcept override;

    /**
     * @brief Submits an HTTP/2 response on @p streamId to @c nghttp2.
     */
    [[nodiscard]] bool submitResponse(std::int32_t streamId,
                                      const Http2HeaderField* headers,
                                      std::size_t headerCount,
                                      const std::byte* body = nullptr,
                                      std::size_t bodySize = 0) noexcept override;

    /**
     * @brief Submits a keepalive/liveness @c PING frame with an 8-byte opaque payload.
     */
    [[nodiscard]] bool submitPing(std::uint64_t opaquePayload = 0) noexcept override;

    /**
     * @brief Submits a preliminary RFC 9113 @c GOAWAY shutdown notice (@c last_stream_id = 2^31 - 1).
     */
    [[nodiscard]] bool submitShutdownNotice() noexcept override;

    /**
     * @brief Submits a @c GOAWAY frame carrying @c nghttp2_session_get_last_proc_stream_id.
     */
    [[nodiscard]] bool submitGoaway(std::uint32_t errorCode = 0) noexcept override;

    /**
     * @brief Submits a @c RST_STREAM frame for @p streamId.
     */
    [[nodiscard]] bool submitRstStream(std::int32_t streamId,
                                       std::uint32_t errorCode = 8) noexcept override;

    /**
     * @brief Feeds raw received client TCP bytes into @c nghttp2_session_mem_recv2.
     */
    [[nodiscard]] bool feedData(const std::byte* data,
                                std::size_t size) noexcept override;

    /**
     * @brief Pulls the next contiguous block of serialized HTTP/2 bytes via @c nghttp2_session_mem_send2.
     */
    [[nodiscard]] std::size_t popOutboundData(const std::byte*& outData) noexcept override;

    /**
     * @brief Checks whether @c nghttp2 still wants to read or write on the session.
     */
    [[nodiscard]] bool isAlive() const noexcept override;

    /**
     * @brief Explicitly destroys the active @c nghttp2_session and resets internal state.
     */
    void reset() noexcept;

    /**
     * @brief Accesses the bound stream event listener (used internally by @c .cpp C callbacks).
     */
    [[nodiscard]] IHttp2EngineListener* listener() const noexcept {
        return m_listener;
    }

    /**
     * @brief Releases any buffered outbound response body associated with a closed stream.
     */
    void releaseStreamBody(std::int32_t streamId) noexcept;

private:
    nghttp2_session* m_session {nullptr};       ///< Opaque nghttp2 server session handle.
    IHttp2EngineListener* m_listener {nullptr}; ///< Observer notified on decoded request events.
    StreamBodyBuffer* m_activeBodies {nullptr}; ///< Singly-linked list of in-flight response bodies.
    std::uint32_t m_maxConcurrentStreams {100}; ///< Local max concurrent streams advertised in SETTINGS.
    std::uint32_t m_initialWindowSize {65535};  ///< Local stream flow-control window size in bytes.
};

} // namespace http2::server

#endif // HTTP2_SERVER_NGHTTP2_ENGINE_HPP_
