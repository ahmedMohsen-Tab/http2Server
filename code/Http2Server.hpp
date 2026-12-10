#ifndef HTTP2_SERVER_HPP_
#define HTTP2_SERVER_HPP_

#include "AsyncResponseQueue.hpp"
#include "Http2Request.hpp"
#include "Http2Response.hpp"
#include "Http2ServerConfig.hpp"
#include "IHttp2Server.hpp"
#include "StreamManager.hpp"
#include "nghttp2/nghttp2Engine.hpp"
#include "tcpConnection/tcpServer.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

namespace http2::server {

/**
 * @file Http2Server.hpp
 * @brief 5G Core Service-Based Interface (SBI) Ultra-Low-Latency HTTP/2 (h2c) server.
 */

/**
 * @class Http2Server
 * @brief Lock-free HTTP/2 server combining single-thread @c epoll I/O, @c NgHttp2Engine framing,
 *        O(1) @c StreamManager routing, Vyukov MPSC deferred responses, 3GPP SBI overload/payload
 *        protection, graceful @c GOAWAY draining, and periodic @c PING dead-peer detection.
 */
class Http2Server final : public IHttp2Server {
public:
    using RequestCallback = IHttp2Server::RequestCallback;

    explicit Http2Server(Http2ServerConfig config) noexcept;
    ~Http2Server() noexcept override;

    Http2Server(const Http2Server&) = delete;
    Http2Server& operator=(const Http2Server&) = delete;
    Http2Server(Http2Server&&) = delete;
    Http2Server& operator=(Http2Server&&) = delete;

    [[nodiscard]] bool start(RequestCallback callback,
                             void* userContext = nullptr) noexcept override;

    [[nodiscard]] bool submitResponseAsync(std::int32_t connectionId,
                                           std::int32_t streamId,
                                           const Http2Response& response) noexcept override;

    void initiateDrain() noexcept override;

    bool drainAndStop(std::uint32_t timeoutMs) noexcept override;

    [[nodiscard]] bool isRunning() const noexcept override;

    [[nodiscard]] bool isDraining() const noexcept {
        return m_draining.load(std::memory_order_acquire);
    }

    [[nodiscard]] std::uint16_t localPort() const noexcept;

    [[nodiscard]] std::size_t activeConnections() const noexcept override;

    [[nodiscard]] std::size_t activeStreams() const noexcept override {
        return m_totalActiveStreams.load(std::memory_order_acquire);
    }

    bool stop() noexcept override;

private:
    struct ClientSession {
        Http2Server* owner {nullptr};
        TcpServer::ConnectionId connectionId {TcpServer::kInvalidConnectionId};
        bool streamManagerReady {false};
        bool active {false};
        bool shutdownNoticeSent {false};
        bool goawaySent {false};
        bool pingInFlight {false};
        std::uint64_t lastActivityMs {0};
        std::uint64_t lastPingSentMs {0};
        std::uint64_t expectedPingPayload {0};
        std::size_t reportedStreams {0};
        StreamManager streamManager {};
        NgHttp2Engine engine {};
    };

    [[nodiscard]] static std::uint64_t monotonicMillis() noexcept;

    [[nodiscard]] ClientSession* findActiveSession(TcpServer::ConnectionId connectionId) noexcept;
    [[nodiscard]] bool flushOutbound(ClientSession& session) noexcept;
    [[nodiscard]] bool submitSessionResponse(ClientSession& session,
                                             std::int32_t streamId,
                                             const Http2Response& response) noexcept;
    [[nodiscard]] bool isOverloadedForRequest(const ClientSession& session,
                                              const Http2Request& request) const noexcept;
    void syncSessionStreamCount(ClientSession& session) noexcept;

    void handleConnect(TcpServer::ConnectionId connectionId) noexcept;
    void handleRxData(TcpServer::ConnectionId connectionId,
                      const std::byte* data,
                      std::size_t size) noexcept;
    void handleDisconnect(TcpServer::ConnectionId connectionId) noexcept;
    void handleWakeup() noexcept;
    void handleTimerTick() noexcept;
    void expireDeferredStreams(ClientSession& session, std::uint64_t nowMs) noexcept;

    void handleRequestComplete(ClientSession& session,
                               const Http2Request& request,
                               Http2Response& response) noexcept;
    void handleGuardReject(ClientSession& session,
                           std::int32_t streamId,
                           const Http2Response& errorResponse) noexcept;
    void handlePingAck(ClientSession& session,
                       std::uint64_t opaquePayload) noexcept;

    static void onTcpConnected(void* userContext,
                               TcpServer::ConnectionId connectionId) noexcept;
    static void onTcpDataReceived(void* userContext,
                                  TcpServer::ConnectionId connectionId,
                                  const std::byte* data,
                                  std::size_t size) noexcept;
    static void onTcpDisconnected(void* userContext,
                                  TcpServer::ConnectionId connectionId) noexcept;
    static void onTcpWakeup(void* userContext) noexcept;
    static void onTcpTimerTick(void* userContext) noexcept;

    static void onSessionRequestComplete(void* userContext,
                                         const Http2Request& request,
                                         Http2Response& response) noexcept;
    static void onSessionGuardReject(void* userContext,
                                     std::int32_t streamId,
                                     const Http2Response& errorResponse) noexcept;
    static void onSessionPingAck(void* userContext,
                                 std::uint64_t opaquePayload) noexcept;

private:
    Http2ServerConfig m_config {};
    RequestCallback m_requestCallback {nullptr};
    void* m_userContext {nullptr};

    AsyncResponseQueue m_asyncQueue {};
    Http2Response m_timeoutResponse {}; ///< 504 TIMED_OUT_REQUEST, built once in start().
    std::vector<std::unique_ptr<ClientSession>> m_sessions {};
    std::uint64_t m_pingSequence {0};

    std::atomic<std::size_t> m_totalActiveStreams {0};
    std::atomic<bool> m_draining {false};
    std::unique_ptr<TcpServer> m_transport {}; ///< Created last in start(), closed first in stop().
};

} // namespace http2::server

#endif // HTTP2_SERVER_HPP_
