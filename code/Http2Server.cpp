/**
 * @file Http2Server.cpp
 * @brief Implementation of the 5G Core Ultra-Low-Latency Http2Server class.
 */

#include "Http2Server.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <new>
#include <thread>
#include <utility>

namespace {

constexpr std::uint32_t kHttp2InternalError = 0x2U; ///< RFC 9113 section 7 INTERNAL_ERROR.

} // namespace

Http2Server::Http2Server(Http2ServerConfig config) noexcept
    : m_config(std::move(config)) {
}

Http2Server::~Http2Server() noexcept {
    (void)stop();
}

std::uint64_t Http2Server::monotonicMillis() noexcept {
    const auto now = std::chrono::steady_clock::now().time_since_epoch();
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(now).count());
}

bool Http2Server::start(RequestCallback callback, void* userContext) noexcept {
    if (!m_config.isValid() || !callback) {
        return false;
    }

    (void)stop();

    m_requestCallback = callback;
    m_userContext = userContext;
    m_totalActiveStreams.store(0, std::memory_order_relaxed);
    m_draining.store(false, std::memory_order_relaxed);
    m_pingSequence = 0;

    if (!m_asyncQueue.init(m_config.asyncResponseQueueSize,
                           m_config.streamHeaderReserveBytes,
                           m_config.streamBodyReserveBytes)) {
        return false;
    }

    try {
        m_sessions.resize(m_config.tcpConfig.maxConnections);
    } catch (...) {
        return false;
    }

    TcpServerConfig effectiveTcpConfig = m_config.tcpConfig;
    if (effectiveTcpConfig.tickIntervalMs == 0) {
        // The timer tick enforces deferred-response deadlines and, when enabled, PING keepalive.
        std::uint32_t minCheckMs = m_config.deferredResponseTimeoutMs;
        if (m_config.pingIntervalMs > 0) {
            minCheckMs = std::min({minCheckMs, m_config.pingIntervalMs, m_config.pingTimeoutMs});
        }
        effectiveTcpConfig.tickIntervalMs = std::clamp(minCheckMs / 2U, 10U, 250U);
    }

    const TcpServer::Callbacks tcpCallbacks {
        &Http2Server::onTcpConnected,
        &Http2Server::onTcpDataReceived,
        &Http2Server::onTcpDisconnected,
        &Http2Server::onTcpWakeup,
        &Http2Server::onTcpTimerTick
    };

    m_transport.reset(new (std::nothrow) TcpServer(effectiveTcpConfig, tcpCallbacks, this));
    if (!m_transport || !m_transport->isRunning()) {
        (void)stop();
        return false;
    }

    return true;
}

bool Http2Server::submitResponseAsync(std::int32_t connectionId,
                                      std::int32_t streamId,
                                      const Http2Response& response) noexcept {
    if (!isRunning()) [[unlikely]] {
        return false;
    }

    if (!m_asyncQueue.tryEnqueue(connectionId, streamId, response)) [[unlikely]] {
        return false;
    }

    m_transport->notifyWakeup();
    return true;
}

void Http2Server::initiateDrain() noexcept {
    if (!m_draining.exchange(true, std::memory_order_acq_rel)) {
        if (m_transport) {
            m_transport->notifyWakeup();
        }
    }
}

bool Http2Server::drainAndStop(std::uint32_t timeoutMs) noexcept {
    if (isRunning()) {
        initiateDrain();
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);

        while (activeStreams() > 0U && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
    return stop();
}

bool Http2Server::isRunning() const noexcept {
    return m_transport && m_transport->isRunning();
}

std::uint16_t Http2Server::localPort() const noexcept {
    return m_transport ? m_transport->localPort() : 0;
}

std::size_t Http2Server::activeConnections() const noexcept {
    return m_transport ? m_transport->activeConnections() : 0U;
}

bool Http2Server::stop() noexcept {
    bool closedCleanly = true;
    if (m_transport) {
        closedCleanly = m_transport->close();
        m_transport.reset();

        // Drain any remaining queued async items safely now that the reactor thread has joined.
        (void)m_asyncQueue.drainAll([](std::int32_t, std::int32_t, const Http2Response&) noexcept {});

        for (std::unique_ptr<ClientSession>& sessionPtr : m_sessions) {
            if (sessionPtr) {
                sessionPtr->active = false;
                sessionPtr->connectionId = TcpServer::kInvalidConnectionId;
                sessionPtr->shutdownNoticeSent = false;
                sessionPtr->goawaySent = false;
                sessionPtr->pingInFlight = false;
                sessionPtr->reportedStreams = 0;
                sessionPtr->engine.reset();
                sessionPtr->streamManager.clear();
            }
        }
        m_totalActiveStreams.store(0, std::memory_order_release);
        m_draining.store(false, std::memory_order_release);
    }

    return closedCleanly;
}

Http2Server::ClientSession* Http2Server::findActiveSession(
    TcpServer::ConnectionId connectionId) noexcept {
    if (connectionId <= 0) [[unlikely]] {
        return nullptr;
    }

    const std::size_t idx = TcpServer::slotIndex(connectionId);
    if (idx >= m_sessions.size() || !m_sessions[idx]) [[unlikely]] {
        return nullptr;
    }

    ClientSession& session = *m_sessions[idx];
    return (session.active && session.connectionId == connectionId) ? &session : nullptr;
}

bool Http2Server::flushOutbound(ClientSession& session) noexcept {
    if (!m_transport || !session.active) [[unlikely]] {
        return false;
    }

    const std::byte* outBuffer = nullptr;
    while (const std::size_t outBytes = session.engine.popOutboundData(outBuffer)) {
        if (!m_transport->send(session.connectionId, outBuffer, outBytes)) [[unlikely]] {
            return false;
        }
    }
    return true;
}

bool Http2Server::submitSessionResponse(ClientSession& session,
                                        std::int32_t streamId,
                                        const Http2Response& response) noexcept {
    const int status = (response.statusCode >= 100 && response.statusCode <= 999)
                           ? response.statusCode
                           : 500;

    const char statusChars[3] {
        static_cast<char>('0' + ((status / 100) % 10)),
        static_cast<char>('0' + ((status / 10) % 10)),
        static_cast<char>('0' + (status % 10))
    };

    constexpr std::size_t kPseudoCount = 1U;
    constexpr std::size_t kMaxHeaders = kPseudoCount + Http2Response::kMaxCustomHeaders;
    const std::size_t customCount = response.headerCount();
    const std::size_t totalHeaders = kPseudoCount + customCount;

    Http2HeaderField combinedHeaders[kMaxHeaders];
    combinedHeaders[0] = Http2HeaderField {":status", std::string_view(statusChars, 3)};

    for (std::size_t i = 0; i < customCount; ++i) {
        combinedHeaders[kPseudoCount + i] = response.headerAt(i);
    }

    return session.engine.submitResponse(
        streamId, combinedHeaders, totalHeaders, response.bodyData(), response.bodySize());
}

bool Http2Server::isOverloadedForRequest(const ClientSession& session,
                                         const Http2Request& request) const noexcept {
    if (m_config.maxTotalInFlightStreams == 0) {
        return false;
    }

    const std::size_t sessionActive = session.streamManager.activeStreamCount();
    const std::size_t unSyncedDelta =
        (sessionActive > session.reportedStreams) ? (sessionActive - session.reportedStreams) : 0U;
    const std::size_t currentGlobal =
        m_totalActiveStreams.load(std::memory_order_relaxed) + unSyncedDelta;

    if (currentGlobal <= m_config.maxTotalInFlightStreams) [[likely]] {
        return false;
    }

    if (m_config.priorityBypassThreshold >= 0) {
        const int prio = request.sbiMessagePriority();
        if (prio >= 0 && prio <= m_config.priorityBypassThreshold) {
            return false;
        }
    }

    return true;
}

void Http2Server::syncSessionStreamCount(ClientSession& session) noexcept {
    const std::size_t current = session.active ? session.streamManager.activeStreamCount() : 0U;
    if (current > session.reportedStreams) {
        m_totalActiveStreams.fetch_add(current - session.reportedStreams, std::memory_order_release);
    } else if (current < session.reportedStreams) {
        m_totalActiveStreams.fetch_sub(session.reportedStreams - current, std::memory_order_release);
    }
    session.reportedStreams = current;
}

void Http2Server::handleConnect(TcpServer::ConnectionId connectionId) noexcept {
    const std::size_t idx = TcpServer::slotIndex(connectionId);
    if (idx >= m_sessions.size() || !m_transport) [[unlikely]] {
        return;
    }

    if (m_draining.load(std::memory_order_acquire)) {
        // Reject brand-new TCP connections during NF graceful shutdown drain.
        (void)m_transport->closeConnection(connectionId);
        return;
    }

    if (!m_sessions[idx]) {
        m_sessions[idx].reset(new (std::nothrow) ClientSession {});
        if (!m_sessions[idx]) [[unlikely]] {
            (void)m_transport->closeConnection(connectionId);
            return;
        }
    }

    ClientSession& session = *m_sessions[idx];
    session.owner = this;
    session.connectionId = connectionId;

    if (!session.streamManagerReady) {
        if (!session.streamManager.init(&Http2Server::onSessionRequestComplete,
                                        &session,
                                        m_config.streamHeaderReserveBytes,
                                        m_config.streamBodyReserveBytes)) [[unlikely]] {
            (void)m_transport->closeConnection(connectionId);
            return;
        }
        session.streamManagerReady = true;
    } else {
        session.streamManager.clear();
        session.streamManager.setRequestCallback(&Http2Server::onSessionRequestComplete, &session);
    }

    session.streamManager.setGuardCallbacks(
        &Http2Server::onSessionGuardReject, &Http2Server::onSessionPingAck);
    session.streamManager.setConnectionContext(connectionId, m_config.maxRequestBodyBytes);

    session.engine.configureSettings(
        m_config.maxConcurrentStreamsPerConn, m_config.initialWindowSizeBytes);

    if (!session.engine.init(&session.streamManager)) [[unlikely]] {
        (void)m_transport->closeConnection(connectionId);
        return;
    }

    session.active = true;
    session.shutdownNoticeSent = false;
    session.goawaySent = false;
    session.pingInFlight = false;
    session.lastActivityMs = monotonicMillis();
    session.lastPingSentMs = 0;
    session.expectedPingPayload = 0;
    session.reportedStreams = 0;

    if (!flushOutbound(session)) [[unlikely]] {
        (void)m_transport->closeConnection(connectionId);
    }
}

void Http2Server::handleRxData(TcpServer::ConnectionId connectionId,
                               const std::byte* data,
                               std::size_t size) noexcept {
    if (!data || size == 0 || !m_transport) [[unlikely]] {
        return;
    }

    ClientSession* session = findActiveSession(connectionId);
    if (!session) [[unlikely]] {
        return;
    }

    session->lastActivityMs = monotonicMillis();

    bool ok = session->engine.feedData(data, size);

    // If graceful drain started while streams were arriving, update GOAWAY with latest processed streamId.
    if (ok && m_draining.load(std::memory_order_acquire) && !session->goawaySent) {
        (void)session->engine.submitGoaway(0);
        session->goawaySent = true;
    }

    if (ok) {
        ok = flushOutbound(*session);
    }

    syncSessionStreamCount(*session);

    if (!ok || !session->engine.isAlive()) {
        (void)m_transport->closeConnection(connectionId);
    }
}

void Http2Server::handleDisconnect(TcpServer::ConnectionId connectionId) noexcept {
    const std::size_t idx = TcpServer::slotIndex(connectionId);
    if (idx >= m_sessions.size() || !m_sessions[idx]) {
        return;
    }

    ClientSession& session = *m_sessions[idx];
    if (!session.active || session.connectionId != connectionId) {
        return;
    }

    session.active = false;
    session.connectionId = TcpServer::kInvalidConnectionId;
    session.shutdownNoticeSent = false;
    session.goawaySent = false;
    session.pingInFlight = false;
    syncSessionStreamCount(session);

    session.engine.reset();
    session.streamManager.clear();
}

void Http2Server::handleWakeup() noexcept {
    if (!m_transport) {
        return;
    }

    // 1. Emit GOAWAY first if NF drain was requested so GOAWAY precedes any final response frames.
    if (m_draining.load(std::memory_order_acquire)) {
        for (std::unique_ptr<ClientSession>& sessionPtr : m_sessions) {
            if (!sessionPtr || !sessionPtr->active || sessionPtr->goawaySent) {
                continue;
            }
            (void)sessionPtr->engine.submitGoaway(0);
            sessionPtr->goawaySent = true;

            if (!flushOutbound(*sessionPtr)) {
                (void)m_transport->closeConnection(sessionPtr->connectionId);
            }
        }
    }

    // 2. Drain all deferred async responses submitted by NF worker threads.
    (void)m_asyncQueue.drainAll(
        [this](std::int32_t connId, std::int32_t streamId, const Http2Response& resp) noexcept {
            ClientSession* session = findActiveSession(connId);
            // Exactly one reply per deferred stream: drop late replies (after the 504 deadline),
            // duplicates, and replies to closed or never-deferred streams.
            if (!session || !session->streamManager.claimDeferredReply(streamId)) {
                return;
            }

            const bool ok = submitSessionResponse(*session, streamId, resp) && flushOutbound(*session);
            syncSessionStreamCount(*session);

            if (!ok || !session->engine.isAlive()) {
                (void)m_transport->closeConnection(connId);
            }
        });
}

void Http2Server::handleTimerTick() noexcept {
    if (!m_transport) {
        return;
    }

    const std::uint64_t nowMs = monotonicMillis();

    for (std::unique_ptr<ClientSession>& sessionPtr : m_sessions) {
        if (!sessionPtr || !sessionPtr->active) {
            continue;
        }

        ClientSession& session = *sessionPtr;
        expireDeferredStreams(session, nowMs);
        if (!session.active || m_config.pingIntervalMs == 0) {
            continue; // Connection closed while expiring streams, or PING keepalive disabled.
        }

        if (session.pingInFlight) {
            if (nowMs >= session.lastPingSentMs &&
                (nowMs - session.lastPingSentMs) >= m_config.pingTimeoutMs) {
                // Dead/unresponsive peer NF detected: close TCP connection.
                (void)m_transport->closeConnection(session.connectionId);
            }
            continue;
        }

        if (nowMs >= session.lastActivityMs &&
            (nowMs - session.lastActivityMs) >= m_config.pingIntervalMs) {
            const std::uint64_t payload = ++m_pingSequence;
            if (session.engine.submitPing(payload) && flushOutbound(session)) {
                session.pingInFlight = true;
                session.lastPingSentMs = nowMs;
                session.expectedPingPayload = payload;
            } else {
                (void)m_transport->closeConnection(session.connectionId);
            }
        }
    }
}

void Http2Server::expireDeferredStreams(ClientSession& session, std::uint64_t nowMs) noexcept {
    std::array<std::int32_t, StreamManager::kMaxSlots> expired {};
    const std::size_t count =
        session.streamManager.takeExpiredDeferred(nowMs, expired.data(), expired.size());
    if (count == 0) [[likely]] {
        return;
    }

    // If the ProblemDetails body cannot be built (out of memory), the 504 status is still sent.
    Http2Response timeoutResponse {};
    (void)timeoutResponse.setProblemDetails(
        504,
        "TIMED_OUT_REQUEST",
        "Gateway Timeout",
        "5G NF did not produce a response within the maximum response time");

    bool ok = true;
    for (std::size_t i = 0; i < count && ok; ++i) {
        // If the 504 cannot be queued, reset only this stream; if that fails too, close the connection.
        ok = submitSessionResponse(session, expired[i], timeoutResponse) ||
             session.engine.submitRstStream(expired[i], kHttp2InternalError);
    }

    ok = ok && flushOutbound(session);
    syncSessionStreamCount(session);

    if (!ok || !session.engine.isAlive()) {
        (void)m_transport->closeConnection(session.connectionId);
    }
}

void Http2Server::handleRequestComplete(ClientSession& session,
                                        const Http2Request& request,
                                        Http2Response& response) noexcept {
    if (isOverloadedForRequest(session, request)) [[unlikely]] {
        (void)response.setProblemDetails(
            503,
            "CONGESTION",
            "Service Unavailable",
            "5G NF is experiencing overload; retry on alternate NF instance");
        (void)submitSessionResponse(session, request.streamId, response);
        return;
    }

    if (m_requestCallback) [[likely]] {
        m_requestCallback(m_userContext, request, response);
    }

    if (response.isDeferred()) {
        // Keep stream open; NF worker will later invoke submitResponseAsync(connId, streamId, resp).
        // If no reply arrives in time, handleTimerTick() answers 504 TIMED_OUT_REQUEST.
        const std::uint32_t maxRspTimeMs = request.sbiMaxRspTimeMs();
        const std::uint32_t timeoutMs =
            (maxRspTimeMs > 0) ? maxRspTimeMs : m_config.deferredResponseTimeoutMs;
        // Cannot fail: the stream's slot exists while its request callback runs.
        (void)session.streamManager.markDeferred(request.streamId, monotonicMillis() + timeoutMs);
        return;
    }

    (void)submitSessionResponse(session, request.streamId, response);
}

void Http2Server::handleGuardReject(ClientSession& session,
                                    std::int32_t streamId,
                                    const Http2Response& errorResponse) noexcept {
    (void)submitSessionResponse(session, streamId, errorResponse);
}

void Http2Server::handlePingAck(ClientSession& session,
                                std::uint64_t opaquePayload) noexcept {
    if (session.pingInFlight && session.expectedPingPayload == opaquePayload) {
        session.pingInFlight = false;
        session.lastActivityMs = monotonicMillis();
    }
}

void Http2Server::onTcpConnected(void* userContext,
                                 TcpServer::ConnectionId connectionId) noexcept {
    static_cast<Http2Server*>(userContext)->handleConnect(connectionId);
}

void Http2Server::onTcpDataReceived(void* userContext,
                                    TcpServer::ConnectionId connectionId,
                                    const std::byte* data,
                                    std::size_t size) noexcept {
    static_cast<Http2Server*>(userContext)->handleRxData(connectionId, data, size);
}

void Http2Server::onTcpDisconnected(void* userContext,
                                    TcpServer::ConnectionId connectionId) noexcept {
    static_cast<Http2Server*>(userContext)->handleDisconnect(connectionId);
}

void Http2Server::onTcpWakeup(void* userContext) noexcept {
    static_cast<Http2Server*>(userContext)->handleWakeup();
}

void Http2Server::onTcpTimerTick(void* userContext) noexcept {
    static_cast<Http2Server*>(userContext)->handleTimerTick();
}

void Http2Server::onSessionRequestComplete(void* userContext,
                                           const Http2Request& request,
                                           Http2Response& response) noexcept {
    auto* session = static_cast<ClientSession*>(userContext);
    session->owner->handleRequestComplete(*session, request, response);
}

void Http2Server::onSessionGuardReject(void* userContext,
                                      std::int32_t streamId,
                                      const Http2Response& errorResponse) noexcept {
    auto* session = static_cast<ClientSession*>(userContext);
    session->owner->handleGuardReject(*session, streamId, errorResponse);
}

void Http2Server::onSessionPingAck(void* userContext,
                                   std::uint64_t opaquePayload) noexcept {
    auto* session = static_cast<ClientSession*>(userContext);
    session->owner->handlePingAck(*session, opaquePayload);
}
