#ifndef HTTP2_SERVER_I_HTTP2_SERVER_HPP_
#define HTTP2_SERVER_I_HTTP2_SERVER_HPP_

#include "Http2Request.hpp"
#include "Http2Response.hpp"

#include <cstddef>
#include <cstdint>

namespace http2::server {

/**
 * @file IHttp2Server.hpp
 * @brief Abstract C++ interface for a 5G Core SBI HTTP/2 server.
 */

/**
 * @class IHttp2Server
 * @brief Pure virtual HTTP/2 server contract supporting both synchronous inline replies
 *        and lock-free deferred asynchronous replies for chained 5G NF workflows.
 */
class IHttp2Server {
public:
    /**
     * @brief Direct C-style callback invoked on the RX path when a client request finishes arriving.
     *
     * The handler may either populate @p response inline for immediate zero-queue transmission,
     * or call @c response.defer() and later complete the stream from any NF worker thread via
     * @ref submitResponseAsync.
     */
    using RequestCallback = void (*)(void* userContext,
                                     const Http2Request& request,
                                     Http2Response& response) noexcept;

    virtual ~IHttp2Server() = default;

    /**
     * @brief Binds the listening socket and starts accepting HTTP/2 cleartext (@c h2c) connections.
     */
    [[nodiscard]] virtual bool start(RequestCallback callback,
                                     void* userContext = nullptr) noexcept = 0;

    /**
     * @brief Thread-safe, lock-free submission of a deferred HTTP/2 response from any NF worker thread.
     *
     * @param[in] connectionId Generation-tagged @c Http2Request::connectionId.
     * @param[in] streamId     Client-initiated @c Http2Request::streamId.
     * @param[in] response     Populated HTTP/2 response to transmit.
     * @return @c true if enqueued and reactor signaled; @c false if server stopped or async ring is full.
     */
    [[nodiscard]] virtual bool submitResponseAsync(std::int32_t connectionId,
                                                   std::int32_t streamId,
                                                   const Http2Response& response) noexcept = 0;

    /**
     * @brief Initiates graceful 3GPP TS 29.500 HTTP/2 @c GOAWAY draining across all peer NFs/SCPs.
     *
     * Sends @c GOAWAY (@c NO_ERROR) so peers stop opening new streams on existing connections while
     * allowing in-flight synchronous and deferred streams to finish cleanly.
     */
    virtual void initiateDrain() noexcept = 0;

    /**
     * @brief Initiates @c GOAWAY drain, waits up to @p timeoutMs for active streams to reach 0, then stops.
     */
    virtual bool drainAndStop(std::uint32_t timeoutMs) noexcept = 0;

    /**
     * @brief Queries whether the HTTP/2 server is actively running.
     */
    [[nodiscard]] virtual bool isRunning() const noexcept = 0;

    /**
     * @brief Returns the number of currently active client TCP connections.
     */
    [[nodiscard]] virtual std::size_t activeConnections() const noexcept = 0;

    /**
     * @brief Returns the total number of currently open HTTP/2 streams across all active connections.
     */
    [[nodiscard]] virtual std::size_t activeStreams() const noexcept = 0;

    /**
     * @brief Cleanly stops accepting connections, closes active client sessions, and joins the I/O thread.
     */
    virtual bool stop() noexcept = 0;
};

} // namespace http2::server

#endif // HTTP2_SERVER_I_HTTP2_SERVER_HPP_
