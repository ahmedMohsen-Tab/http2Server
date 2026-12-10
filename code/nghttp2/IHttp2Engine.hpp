#ifndef HTTP2_SERVER_I_HTTP2_ENGINE_HPP_
#define HTTP2_SERVER_I_HTTP2_ENGINE_HPP_

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace http2::server {

/**
 * @file IHttp2Engine.hpp
 * @brief Transport-agnostic C++ interface for a server-side HTTP/2 framing and protocol engine.
 */

/**
 * @struct Http2HeaderField
 * @brief Non-owning key-value view representing a single HTTP/2 header or pseudo-header.
 */
struct Http2HeaderField {
    std::string_view name {};  ///< Header field name (e.g. ":status", ":method", "content-type").
    std::string_view value {}; ///< Header field value (e.g. "200", "POST", "application/json").
};

/**
 * @class IHttp2EngineListener
 * @brief Observer interface notified by the server HTTP/2 engine as incoming frames are decoded.
 */
class IHttp2EngineListener {
public:
    virtual ~IHttp2EngineListener() = default;

    /**
     * @brief Invoked when a new client-initiated request stream begins (@c HEADERS frame).
     */
    virtual void onStreamBegin(std::int32_t streamId) noexcept = 0;

    /**
     * @brief Invoked when a single decoded HTTP/2 request header field arrives on a stream.
     */
    virtual void onHeader(std::int32_t streamId,
                          std::string_view name,
                          std::string_view value) noexcept = 0;

    /**
     * @brief Invoked when a chunk of request @c DATA frame payload arrives on a stream.
     */
    virtual void onDataChunk(std::int32_t streamId,
                             const std::byte* data,
                             std::size_t size) noexcept = 0;

    /**
     * @brief Invoked when the client signals @c END_STREAM on a request (@c HEADERS or @c DATA).
     */
    virtual void onRequestComplete(std::int32_t streamId) noexcept = 0;

    /**
     * @brief Invoked when an HTTP/2 stream fully closes (response sent or @c RST_STREAM).
     */
    virtual void onStreamClose(std::int32_t streamId,
                               std::uint32_t errorCode) noexcept = 0;

    /**
     * @brief Invoked when an HTTP/2 @c PING @c ACK frame arrives from the peer.
     * @param[in] opaquePayload 64-bit payload echoed back by the peer.
     */
    virtual void onPingAck(std::uint64_t /*opaquePayload*/) noexcept {
    }
};

/**
 * @class IHttp2Engine
 * @brief Abstract interface isolating server-side HTTP/2 framing logic from raw C library calls.
 */
class IHttp2Engine {
public:
    virtual ~IHttp2Engine() = default;

    /**
     * @brief Initializes a new server-side HTTP/2 session and queues initial @c SETTINGS.
     */
    [[nodiscard]] virtual bool init(IHttp2EngineListener* listener) noexcept = 0;

    /**
     * @brief Queues an HTTP/2 response (@c HEADERS and optional @c DATA frames) on @p streamId.
     */
    [[nodiscard]] virtual bool submitResponse(std::int32_t streamId,
                                              const Http2HeaderField* headers,
                                              std::size_t headerCount,
                                              const std::byte* body = nullptr,
                                              std::size_t bodySize = 0) noexcept = 0;

    /**
     * @brief Queues an HTTP/2 @c PING frame for 5G SBI peer liveness checking.
     * @param[in] opaquePayload 64-bit opaque identifier echoed in the peer's @c PING @c ACK.
     */
    [[nodiscard]] virtual bool submitPing(std::uint64_t opaquePayload = 0) noexcept = 0;

    /**
     * @brief Queues an RFC 9113 preliminary @c GOAWAY (@c 2^31-1) shutdown notice prior to final drain.
     */
    [[nodiscard]] virtual bool submitShutdownNotice() noexcept = 0;

    /**
     * @brief Queues an HTTP/2 @c GOAWAY frame advertising the last processed client stream ID.
     * @param[in] errorCode HTTP/2 error code (@c 0 == @c NO_ERROR for graceful 5G NF drain).
     */
    [[nodiscard]] virtual bool submitGoaway(std::uint32_t errorCode = 0) noexcept = 0;

    /**
     * @brief Queues an HTTP/2 @c RST_STREAM frame to abort a single stream without closing the peer link.
     * @param[in] streamId  Target stream ID.
     * @param[in] errorCode HTTP/2 error code (@c 8 == @c CANCEL, @c 11 == @c ENHANCE_YOUR_CALM).
     */
    [[nodiscard]] virtual bool submitRstStream(std::int32_t streamId,
                                               std::uint32_t errorCode = 8) noexcept = 0;

    /**
     * @brief Feeds raw inbound network bytes from a client into the HTTP/2 decoder.
     */
    [[nodiscard]] virtual bool feedData(const std::byte* data,
                                        std::size_t size) noexcept = 0;

    /**
     * @brief Obtains the next serialized outbound frame buffer ready for socket transmission.
     */
    [[nodiscard]] virtual std::size_t popOutboundData(const std::byte*& outData) noexcept = 0;

    /**
     * @brief Queries whether the HTTP/2 session remains active for reading or writing.
     */
    [[nodiscard]] virtual bool isAlive() const noexcept = 0;
};

} // namespace http2::server

#endif // HTTP2_SERVER_I_HTTP2_ENGINE_HPP_
