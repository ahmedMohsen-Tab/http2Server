/**
 * @file tcpServer.cpp
 * @brief Implementation of the Ultra-Low-Latency single-thread epoll TcpServer class.
 */

#include "tcpServer.hpp"

#include <array>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <exception>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sched.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <sys/timerfd.h>

/**
 * @def CPU_PAUSE()
 * @brief Emits architecture-specific pause/yield instruction to avoid pipeline stall in spin-wait loops.
 */
#if defined(__x86_64__) || defined(_M_X64)
#include <immintrin.h>

namespace http2::server {
#define CPU_PAUSE() _mm_pause()
#elif defined(__aarch64__)
#define CPU_PAUSE() asm volatile("yield" ::: "memory")
#else
#define CPU_PAUSE() ((void)0)
#endif

TcpServer::TcpServer(const TcpServerConfig& config,
                     const Callbacks& callbacks,
                     void* userContext) noexcept
    : m_config(config)
    , m_callbacks(callbacks)
    , m_userContext(userContext) {
    initServer(m_config);
}

TcpServer::TcpServer(const TcpServerConfig& config,
                     ReceiveCallback onData,
                     void* userContext) noexcept
    : m_config(config)
    , m_callbacks(Callbacks {nullptr, onData, nullptr, nullptr, nullptr})
    , m_userContext(userContext) {
    initServer(m_config);
}

TcpServer::~TcpServer() {
    (void)close();
}

void TcpServer::initServer(const TcpServerConfig& config) noexcept {
    if (!config.isValid()) {
        return;
    }

    try {
        m_slots.resize(config.maxConnections);
        m_freeSlots.reserve(config.maxConnections);
        for (std::size_t i = config.maxConnections; i > 0; --i) {
            m_freeSlots.push_back(static_cast<std::uint32_t>(i - 1U));
        }
    } catch (...) {
        return;
    }

    if (!bindAndListen(config)) {
        return;
    }

    m_epollFd.reset(::epoll_create1(EPOLL_CLOEXEC));
    if (!m_epollFd) {
        (void)m_listenSocket.close();
        return;
    }

    m_wakeupFd.reset(::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC));
    if (!m_wakeupFd) {
        (void)m_epollFd.close();
        (void)m_listenSocket.close();
        return;
    }

    epoll_event listenEv {};
    listenEv.events = EPOLLIN;
    listenEv.data.u32 = kListenToken;
    if (::epoll_ctl(m_epollFd.get(), EPOLL_CTL_ADD, m_listenSocket.get(), &listenEv) != 0) {
        (void)m_wakeupFd.close();
        (void)m_epollFd.close();
        (void)m_listenSocket.close();
        return;
    }

    epoll_event wakeEv {};
    wakeEv.events = EPOLLIN;
    wakeEv.data.u32 = kWakeupToken;
    if (::epoll_ctl(m_epollFd.get(), EPOLL_CTL_ADD, m_wakeupFd.get(), &wakeEv) != 0) {
        (void)m_wakeupFd.close();
        (void)m_epollFd.close();
        (void)m_listenSocket.close();
        return;
    }

    if (config.tickIntervalMs > 0 && !setupTimerFd(config.tickIntervalMs)) {
        (void)m_wakeupFd.close();
        (void)m_epollFd.close();
        (void)m_listenSocket.close();
        return;
    }

    m_running.store(true, std::memory_order_release);
    m_ready.store(false, std::memory_order_relaxed);

    const int threadError = ::pthread_create(
        &m_ioThread, nullptr,
        [](void* self) noexcept -> void* {
            static_cast<TcpServer*>(self)->run();
            return nullptr;
        },
        this);

    m_threadStarted = (threadError == 0);
    if (!m_threadStarted) {
        (void)close();
        return;
    }

    // Release reactor thread once thread metadata is initialized.
    m_ready.store(true, std::memory_order_release);
}

bool TcpServer::bindAndListen(const TcpServerConfig& config) noexcept {
    addrinfo hints {};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;

    addrinfo* addresses = nullptr;
    char portStr[6] {};
    std::snprintf(portStr, sizeof(portStr), "%u", static_cast<unsigned>(config.port));

    if (::getaddrinfo(config.bindAddress.c_str(), portStr, &hints, &addresses) != 0 || !addresses) {
        return false;
    }

    const int enabled = 1;
    for (auto* addr = addresses; addr != nullptr; addr = addr->ai_next) {
        m_listenSocket.reset(::socket(addr->ai_family,
                                      addr->ai_socktype | SOCK_NONBLOCK | SOCK_CLOEXEC,
                                      addr->ai_protocol));
        if (!m_listenSocket) {
            continue;
        }

        (void)::setsockopt(m_listenSocket.get(), SOL_SOCKET, SO_REUSEADDR, &enabled, sizeof(enabled));

        #ifdef SO_REUSEPORT
        if (config.enableReusePort) {
            if (::setsockopt(m_listenSocket.get(), SOL_SOCKET, SO_REUSEPORT, &enabled, sizeof(enabled)) != 0) {
                (void)m_listenSocket.close();
                continue;
            }
        }
        #endif

        if (addr->ai_family == AF_INET6) {
            const int v6Only = 0;
            (void)::setsockopt(m_listenSocket.get(), IPPROTO_IPV6, IPV6_V6ONLY, &v6Only, sizeof(v6Only));
        }

        if (::bind(m_listenSocket.get(), addr->ai_addr, addr->ai_addrlen) == 0 &&
            ::listen(m_listenSocket.get(), config.backlog) == 0) {
            sockaddr_storage boundAddr {};
            socklen_t boundLen = sizeof(boundAddr);
            if (::getsockname(m_listenSocket.get(),
                              reinterpret_cast<sockaddr*>(&boundAddr),
                              &boundLen) == 0) {
                if (boundAddr.ss_family == AF_INET) {
                    m_boundPort = ntohs(reinterpret_cast<sockaddr_in*>(&boundAddr)->sin_port);
                } else if (boundAddr.ss_family == AF_INET6) {
                    m_boundPort = ntohs(reinterpret_cast<sockaddr_in6*>(&boundAddr)->sin6_port);
                }
            }
            break;
        }

        (void)m_listenSocket.close();
    }

    ::freeaddrinfo(addresses);
    return static_cast<bool>(m_listenSocket);
}

bool TcpServer::setupTimerFd(std::uint32_t intervalMs) noexcept {
    m_timerFd.reset(::timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC));
    if (!m_timerFd) {
        return false;
    }

    const auto sec = static_cast<time_t>(intervalMs / 1000U);
    const auto nsec = static_cast<long>((intervalMs % 1000U) * 1000000L);

    itimerspec spec {};
    spec.it_interval.tv_sec = sec;
    spec.it_interval.tv_nsec = nsec;
    spec.it_value.tv_sec = sec;
    spec.it_value.tv_nsec = nsec;

    if (::timerfd_settime(m_timerFd.get(), 0, &spec, nullptr) != 0) {
        (void)m_timerFd.close();
        return false;
    }

    epoll_event timerEv {};
    timerEv.events = EPOLLIN;
    timerEv.data.u32 = kTimerToken;
    if (::epoll_ctl(m_epollFd.get(), EPOLL_CTL_ADD, m_timerFd.get(), &timerEv) != 0) {
        (void)m_timerFd.close();
        return false;
    }

    return true;
}

void TcpServer::applyThreadAffinity() const noexcept {
    if (m_config.reactorCpuCore < 0 || m_config.reactorCpuCore >= CPU_SETSIZE) {
        return;
    }

    cpu_set_t cpuset {};
    CPU_ZERO(&cpuset);
    CPU_SET(static_cast<std::size_t>(m_config.reactorCpuCore), &cpuset);
    (void)::pthread_setaffinity_np(::pthread_self(), sizeof(cpu_set_t), &cpuset);
}

bool TcpServer::configureClientSocket(int clientFd) const noexcept {
    const int enabled = 1;

    // 1. Disable Nagle's algorithm (mandatory for ULL)
    if (::setsockopt(clientFd, IPPROTO_TCP, TCP_NODELAY, &enabled, sizeof(enabled)) != 0) {
        return false;
    }

    // 2. Enable immediate ACKs (optional tuning)
    if (m_config.enableQuickAck) {
        (void)::setsockopt(clientFd, IPPROTO_TCP, TCP_QUICKACK, &enabled, sizeof(enabled));
    }

    // 3. Kernel busy-polling on NIC RX queue before context switching (optional tuning)
    #ifdef SO_BUSY_POLL
    if (m_config.busyPollMicroseconds > 0) {
        (void)::setsockopt(clientFd, SOL_SOCKET, SO_BUSY_POLL,
                           &m_config.busyPollMicroseconds, sizeof(m_config.busyPollMicroseconds));
    }
    #endif

    // 4. Expand socket ring buffers to absorb micro-bursts (optional tuning)
    if (m_config.recvBufferBytes > 0) {
        (void)::setsockopt(clientFd, SOL_SOCKET, SO_RCVBUF,
                           &m_config.recvBufferBytes, sizeof(m_config.recvBufferBytes));
    }
    if (m_config.sendBufferBytes > 0) {
        (void)::setsockopt(clientFd, SOL_SOCKET, SO_SNDBUF,
                           &m_config.sendBufferBytes, sizeof(m_config.sendBufferBytes));
    }

    return true;
}

TcpServer::ConnectionSlot* TcpServer::findSlot(ConnectionId connectionId) noexcept {
    if (connectionId <= 0) [[unlikely]] {
        return nullptr;
    }

    const std::size_t idx = slotIndex(connectionId);
    if (idx >= m_slots.size()) [[unlikely]] {
        return nullptr;
    }

    ConnectionSlot& slot = m_slots[idx];
    return (slot.active && slot.connId == connectionId) ? &slot : nullptr;
}

bool TcpServer::queuePendingTx(ConnectionSlot& slot,
                               const std::byte* data,
                               std::size_t size) noexcept {
    const std::size_t unreadPending = slot.txPending.size() - slot.txOffset;
    if (unreadPending + size > kMaxPendingTxBytes) [[unlikely]] {
        return false;
    }

    try {
        if (slot.txOffset > 0 && slot.txOffset == slot.txPending.size()) {
            slot.txPending.clear();
            slot.txOffset = 0;
        }
        slot.txPending.insert(slot.txPending.end(), data, data + size);
    } catch (...) {
        return false;
    }

    if (!slot.epollOutArmed) {
        epoll_event ev {};
        ev.events = EPOLLIN | EPOLLOUT;
        ev.data.u32 = static_cast<std::uint32_t>(slot.connId);
        if (::epoll_ctl(m_epollFd.get(), EPOLL_CTL_MOD, slot.socket.get(), &ev) != 0) [[unlikely]] {
            return false;
        }
        slot.epollOutArmed = true;
    }

    return true;
}

void TcpServer::flushPendingTx(ConnectionSlot& slot) noexcept {
    const int fd = slot.socket.get();
    while (slot.txOffset < slot.txPending.size()) {
        const std::size_t remaining = slot.txPending.size() - slot.txOffset;
        const ssize_t count = ::send(fd, slot.txPending.data() + slot.txOffset, remaining, MSG_NOSIGNAL);
        if (count > 0) [[likely]] {
            slot.txOffset += static_cast<std::size_t>(count);
            continue;
        }
        if (count < 0 && errno == EINTR) {
            continue;
        }
        if (count < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            return;
        }

        closeSlot(slot, true);
        return;
    }

    slot.txPending.clear();
    slot.txOffset = 0;

    if (slot.epollOutArmed) {
        epoll_event ev {};
        ev.events = EPOLLIN;
        ev.data.u32 = static_cast<std::uint32_t>(slot.connId);
        (void)::epoll_ctl(m_epollFd.get(), EPOLL_CTL_MOD, fd, &ev);
        slot.epollOutArmed = false;
    }
}

bool TcpServer::send(ConnectionId connectionId,
                     const std::byte* data,
                     std::size_t size) noexcept {
    if ((!data && size != 0) || !m_running.load(std::memory_order_relaxed)) [[unlikely]] {
        return false;
    }

    ConnectionSlot* slot = findSlot(connectionId);
    if (!slot) [[unlikely]] {
        return false;
    }

    if (size == 0) {
        return true;
    }

    if (slot->txOffset < slot->txPending.size()) [[unlikely]] {
        return queuePendingTx(*slot, data, size);
    }

    const int fd = slot->socket.get();
    std::size_t sent = 0;
    while (sent < size) {
        const ssize_t count = ::send(fd, data + sent, size - sent, MSG_NOSIGNAL);
        if (count > 0) [[likely]] {
            sent += static_cast<std::size_t>(count);
            continue;
        }
        if (count < 0 && errno == EINTR) {
            continue;
        }
        if (count < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            return queuePendingTx(*slot, data + sent, size - sent);
        }

        if (m_threadStarted && ::pthread_equal(::pthread_self(), m_ioThread)) {
            closeSlot(*slot, true);
        } else if (slot->socket) {
            (void)::shutdown(slot->socket.get(), SHUT_RDWR);
        }
        return false;
    }

    return true;
}

bool TcpServer::sendv(ConnectionId connectionId,
                      const iovec* iov,
                      int iovcnt) noexcept {
    if ((!iov || iovcnt <= 0) || !m_running.load(std::memory_order_relaxed)) [[unlikely]] {
        return false;
    }

    ConnectionSlot* slot = findSlot(connectionId);
    if (!slot) [[unlikely]] {
        return false;
    }

    std::size_t totalBytes = 0;
    for (int i = 0; i < iovcnt; ++i) {
        totalBytes += iov[i].iov_len;
    }
    if (totalBytes == 0) {
        return true;
    }

    std::size_t sent = 0;
    if (slot->txOffset == slot->txPending.size()) [[likely]] {
        msghdr msg {};
        msg.msg_iov = const_cast<iovec*>(iov);
        msg.msg_iovlen = static_cast<std::size_t>(iovcnt);

        const ssize_t count = ::sendmsg(slot->socket.get(), &msg, MSG_NOSIGNAL);
        if (count < 0 && errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) [[unlikely]] {
            if (m_threadStarted && ::pthread_equal(::pthread_self(), m_ioThread)) {
                closeSlot(*slot, true);
            } else if (slot->socket) {
                (void)::shutdown(slot->socket.get(), SHUT_RDWR);
            }
            return false;
        }
        if (count > 0) {
            sent = static_cast<std::size_t>(count);
        }
        if (sent == totalBytes) [[likely]] {
            return true;
        }
    }

    for (int i = 0; i < iovcnt; ++i) {
        if (sent >= iov[i].iov_len) {
            sent -= iov[i].iov_len;
            continue;
        }
        const auto* base = static_cast<const std::byte*>(iov[i].iov_base) + sent;
        const std::size_t remaining = iov[i].iov_len - sent;
        sent = 0;
        if (!send(connectionId, base, remaining)) {
            return false;
        }
    }

    return true;
}

void TcpServer::notifyWakeup() noexcept {
    if (m_wakeupFd && m_running.load(std::memory_order_acquire)) {
        const std::uint64_t signalValue = 1;
        const ssize_t written = ::write(m_wakeupFd.get(), &signalValue, sizeof(signalValue));
        (void)written;
    }
}

bool TcpServer::closeConnection(ConnectionId connectionId) noexcept {
    ConnectionSlot* slot = findSlot(connectionId);
    if (!slot) {
        return false;
    }

    closeSlot(*slot, true);
    return true;
}

void TcpServer::acceptNewConnections() noexcept {
    while (m_running.load(std::memory_order_relaxed)) {
        const int clientFd = ::accept4(
            m_listenSocket.get(), nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);

        if (clientFd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                return;
            }
            if (errno == EINTR) {
                continue;
            }
            return;
        }

        UniqueFd guardedClient(clientFd);
        if (m_freeSlots.empty() || !configureClientSocket(clientFd)) [[unlikely]] {
            continue;
        }

        const std::uint32_t idx = m_freeSlots.back();
        m_freeSlots.pop_back();

        ConnectionSlot& slot = m_slots[idx];
        slot.generation = static_cast<std::uint16_t>((slot.generation >= 0x7FFFU) ? 1U : (slot.generation + 1U));
        const ConnectionId connId =
            (static_cast<ConnectionId>(slot.generation) << 16) | static_cast<ConnectionId>(idx);

        epoll_event ev {};
        ev.events = EPOLLIN;
        ev.data.u32 = static_cast<std::uint32_t>(connId);
        if (::epoll_ctl(m_epollFd.get(), EPOLL_CTL_ADD, clientFd, &ev) != 0) [[unlikely]] {
            m_freeSlots.push_back(idx);
            continue;
        }

        slot.socket = std::move(guardedClient);
        slot.connId = connId;
        slot.active = true;
        slot.epollOutArmed = false;
        slot.txPending.clear();
        slot.txOffset = 0;

        m_activeConnections.fetch_add(1, std::memory_order_release);

        if (m_callbacks.onConnect) {
            m_callbacks.onConnect(m_userContext, connId);
        }
    }
}

void TcpServer::handleClientReadable(ConnectionSlot& slot,
                                     std::byte* buffer,
                                     std::size_t bufferSize) noexcept {
    const ConnectionId connId = slot.connId;
    const int fd = slot.socket.get();
    const int enabled = 1;

    while (m_running.load(std::memory_order_relaxed)) {
        const ssize_t count = ::recv(fd, buffer, bufferSize, MSG_DONTWAIT);
        if (count > 0) [[likely]] {
            if (m_config.enableQuickAck) {
                (void)::setsockopt(fd, IPPROTO_TCP, TCP_QUICKACK, &enabled, sizeof(enabled));
            }
            if (m_callbacks.onData) [[likely]] {
                m_callbacks.onData(m_userContext, connId, buffer, static_cast<std::size_t>(count));
            }
            if (!slot.active || slot.connId != connId || !m_running.load(std::memory_order_relaxed)) {
                return;
            }
            continue;
        }

        if (count == 0) {
            closeSlot(slot, true);
            return;
        }

        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            return;
        }
        if (errno == EINTR) {
            continue;
        }

        closeSlot(slot, true);
        return;
    }
}

void TcpServer::closeSlot(ConnectionSlot& slot, bool notifyDisconnect) noexcept {
    if (!slot.active) {
        return;
    }

    const ConnectionId closedId = slot.connId;
    const auto idx = static_cast<std::uint32_t>(slotIndex(closedId));

    slot.active = false;
    slot.connId = kInvalidConnectionId;
    slot.epollOutArmed = false;
    slot.txPending.clear();
    slot.txOffset = 0;

    if (slot.socket) {
        if (m_epollFd) {
            (void)::epoll_ctl(m_epollFd.get(), EPOLL_CTL_DEL, slot.socket.get(), nullptr);
        }
        (void)::shutdown(slot.socket.get(), SHUT_RDWR);
        (void)slot.socket.close();
    }

    m_freeSlots.push_back(idx);
    m_activeConnections.fetch_sub(1, std::memory_order_release);

    if (notifyDisconnect && m_callbacks.onDisconnect) {
        m_callbacks.onDisconnect(m_userContext, closedId);
    }
}

void TcpServer::closeAllSlots(bool notifyDisconnect) noexcept {
    for (ConnectionSlot& slot : m_slots) {
        if (slot.active) {
            closeSlot(slot, notifyDisconnect);
        }
    }
}

void TcpServer::stop() noexcept {
    if (m_running.exchange(false, std::memory_order_acq_rel)) {
        if (m_listenSocket) {
            (void)::shutdown(m_listenSocket.get(), SHUT_RDWR);
        }
        if (m_wakeupFd) {
            const std::uint64_t signalValue = 1;
            const ssize_t written = ::write(m_wakeupFd.get(), &signalValue, sizeof(signalValue));
            (void)written;
        }
    }
}

bool TcpServer::close() noexcept {
    stop();

    if (m_threadStarted) {
        if (::pthread_equal(::pthread_self(), m_ioThread)) {
            return true;
        }

        if (::pthread_join(m_ioThread, nullptr) != 0) {
            std::terminate();
        }
        m_threadStarted = false;
    }

    closeAllSlots(false);
    (void)m_timerFd.close();
    (void)m_wakeupFd.close();
    (void)m_epollFd.close();
    m_boundPort = 0;
    return m_listenSocket.close();
}

void TcpServer::run() noexcept {
    while (!m_ready.load(std::memory_order_acquire)) {
        if (!m_running.load(std::memory_order_relaxed)) {
            return;
        }
        CPU_PAUSE();
    }

    applyThreadAffinity();

    alignas(64) std::array<std::byte, kRxBufferSize> rxBuffer {};
    std::array<epoll_event, kMaxEpollEvents> events {};
    const int timeoutMs = m_config.spinPollRx ? 0 : -1;

    while (m_running.load(std::memory_order_relaxed)) {
        const int readyCount = ::epoll_wait(
            m_epollFd.get(), events.data(), static_cast<int>(events.size()), timeoutMs);

        if (readyCount == 0) {
            CPU_PAUSE();
            continue;
        }

        if (readyCount < 0) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }

        for (int i = 0; i < readyCount; ++i) {
            if (!m_running.load(std::memory_order_relaxed)) {
                break;
            }

            const std::uint32_t token = events[i].data.u32;
            const std::uint32_t evMask = events[i].events;

            if (token == kWakeupToken) {
                std::uint64_t val = 0;
                while (::read(m_wakeupFd.get(), &val, sizeof(val)) > 0) {
                }
                if (m_running.load(std::memory_order_relaxed) && m_callbacks.onWakeup) {
                    m_callbacks.onWakeup(m_userContext);
                }
                continue;
            }

            if (token == kTimerToken) {
                std::uint64_t expirations = 0;
                while (::read(m_timerFd.get(), &expirations, sizeof(expirations)) > 0) {
                }
                if (m_running.load(std::memory_order_relaxed) && m_callbacks.onTick) {
                    m_callbacks.onTick(m_userContext);
                }
                continue;
            }

            if (token == kListenToken) {
                acceptNewConnections();
                continue;
            }

            const auto connId = static_cast<ConnectionId>(token);
            if (ConnectionSlot* slot = findSlot(connId); slot && (evMask & EPOLLIN)) {
                handleClientReadable(*slot, rxBuffer.data(), rxBuffer.size());
            }

            if (ConnectionSlot* slot = findSlot(connId); slot && (evMask & EPOLLOUT)) {
                flushPendingTx(*slot);
            }

            if (ConnectionSlot* slot = findSlot(connId); slot && (evMask & (EPOLLERR | EPOLLHUP))) {
                closeSlot(*slot, true);
            }
        }
    }

    closeAllSlots(true);
    stop();
}

} // namespace http2::server
