/**
 * @file TcpServerTest.cpp
 * @brief Unit tests for TcpServerConfig and epoll TcpServer (multi-client, SO_REUSEPORT, wakeup, timerfd).
 */

#include "tcpConnection/TcpServerConfig.hpp"
#include "tcpConnection/tcpServer.hpp"

#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <mutex>
#include <netinet/in.h>
#include <string>
#include <sys/socket.h>
#include <sys/uio.h>
#include <thread>
#include <unordered_map>
#include <unistd.h>

using namespace http2::server;

namespace {

[[nodiscard]] int connectLoopback(std::uint16_t port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        return -1;
    }

    sockaddr_in addr {};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(port);

    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        ::close(fd);
        return -1;
    }
    return fd;
}

struct ServerCapture {
    TcpServer* server {nullptr};
    bool echoScatterGather {false};
    bool closeServerOnData {false};
    std::atomic<int> connectCount {0};
    std::atomic<int> disconnectCount {0};
    std::atomic<int> wakeupCount {0};
    std::atomic<int> tickCount {0};
    std::atomic<bool> closedInsideCallback {false};

    std::mutex mtx {};
    std::unordered_map<TcpServer::ConnectionId, std::string> rxByConn {};

    static void onConnect(void* ctx, TcpServer::ConnectionId /*connId*/) noexcept {
        static_cast<ServerCapture*>(ctx)->connectCount.fetch_add(1, std::memory_order_release);
    }

    static void onDisconnect(void* ctx, TcpServer::ConnectionId /*connId*/) noexcept {
        static_cast<ServerCapture*>(ctx)->disconnectCount.fetch_add(1, std::memory_order_release);
    }

    static void onWakeup(void* ctx) noexcept {
        static_cast<ServerCapture*>(ctx)->wakeupCount.fetch_add(1, std::memory_order_release);
    }

    static void onTick(void* ctx) noexcept {
        static_cast<ServerCapture*>(ctx)->tickCount.fetch_add(1, std::memory_order_release);
    }

    static void onData(void* ctx,
                       TcpServer::ConnectionId connId,
                       const std::byte* data,
                       std::size_t size) noexcept {
        auto* self = static_cast<ServerCapture*>(ctx);
        std::string chunk(reinterpret_cast<const char*>(data), size);
        {
            std::lock_guard<std::mutex> lock(self->mtx);
            self->rxByConn[connId].append(chunk);
        }

        if (self->server) {
            if (self->closeServerOnData) {
                (void)self->server->close();
                self->closedInsideCallback.store(true, std::memory_order_release);
                return;
            }

            if (self->echoScatterGather) {
                const char prefix[] = "ACK:";
                iovec iov[2] {};
                iov[0].iov_base = const_cast<char*>(prefix);
                iov[0].iov_len = sizeof(prefix) - 1;
                iov[1].iov_base = chunk.data();
                iov[1].iov_len = chunk.size();
                (void)self->server->sendv(connId, iov, 2);
            } else {
                const std::string reply = "ECHO:" + chunk;
                (void)self->server->send(
                    connId,
                    reinterpret_cast<const std::byte*>(reply.data()),
                    reply.size());
            }
        }
    }
};

} // namespace

TEST(TcpServerConfigTest, DefaultsAndValidation) {
    TcpServerConfig cfg {};
    EXPECT_EQ(cfg.bindAddress, "0.0.0.0");
    EXPECT_EQ(cfg.port, 0);
    EXPECT_FALSE(cfg.allowEphemeralPort);
    EXPECT_FALSE(cfg.enableReusePort);
    EXPECT_EQ(cfg.reactorCpuCore, -1);
    EXPECT_EQ(cfg.tickIntervalMs, 0U);
    EXPECT_FALSE(cfg.isValid());

    cfg.port = 8080;
    EXPECT_TRUE(cfg.isValid());

    cfg.port = 0;
    cfg.allowEphemeralPort = true;
    EXPECT_TRUE(cfg.isValid());
}

TEST(TcpServerTest, InvalidConfigLeavesServerStoppedAndRejectsOperations) {
    TcpServerConfig invalidCfg {};
    TcpServer server(invalidCfg, &ServerCapture::onData, nullptr);

    EXPECT_FALSE(server.isRunning());
    EXPECT_EQ(server.localPort(), 0);
    EXPECT_EQ(server.activeConnections(), 0U);

    const std::byte sample {0x42};
    EXPECT_FALSE(server.send(1, &sample, 1));
    EXPECT_FALSE(server.sendv(1, nullptr, 1));
    EXPECT_FALSE(server.closeConnection(1));
    EXPECT_TRUE(server.close());
}

TEST(TcpServerTest, ServesMultipleConcurrentClientsLockFreeOverEpoll) {
    TcpServerConfig cfg {};
    cfg.bindAddress = "127.0.0.1";
    cfg.allowEphemeralPort = true;
    cfg.maxConnections = 8;

    ServerCapture capture {};
    const TcpServer::Callbacks cbs {
        &ServerCapture::onConnect,
        &ServerCapture::onData,
        &ServerCapture::onDisconnect,
        nullptr,
        nullptr
    };

    TcpServer server(cfg, cbs, &capture);
    capture.server = &server;

    ASSERT_TRUE(server.isRunning());
    ASSERT_NE(server.localPort(), 0);

    const int cfd1 = connectLoopback(server.localPort());
    const int cfd2 = connectLoopback(server.localPort());
    ASSERT_GE(cfd1, 0);
    ASSERT_GE(cfd2, 0);

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (server.activeConnections() < 2U && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(server.activeConnections(), 2U);

    const std::string msg1 = "CLIENT-ONE";
    const std::string msg2 = "CLIENT-TWO";
    ASSERT_EQ(::send(cfd1, msg1.data(), msg1.size(), MSG_NOSIGNAL), static_cast<ssize_t>(msg1.size()));
    ASSERT_EQ(::send(cfd2, msg2.data(), msg2.size(), MSG_NOSIGNAL), static_cast<ssize_t>(msg2.size()));

    char reply1[64] {};
    char reply2[64] {};
    const ssize_t r1 = ::recv(cfd1, reply1, sizeof(reply1), 0);
    const ssize_t r2 = ::recv(cfd2, reply2, sizeof(reply2), 0);
    ASSERT_GT(r1, 0);
    ASSERT_GT(r2, 0);

    EXPECT_EQ(std::string(reply1, static_cast<std::size_t>(r1)), "ECHO:CLIENT-ONE");
    EXPECT_EQ(std::string(reply2, static_cast<std::size_t>(r2)), "ECHO:CLIENT-TWO");

    ::close(cfd1);
    ::close(cfd2);

    while (server.activeConnections() > 0U && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(server.activeConnections(), 0U);
    EXPECT_EQ(capture.disconnectCount.load(std::memory_order_acquire), 2);
    EXPECT_TRUE(server.close());
}

TEST(TcpServerTest, SupportsReusePortWakeupTimerFdAndCpuAffinity) {
    TcpServerConfig cfgA {};
    cfgA.bindAddress = "127.0.0.1";
    cfgA.allowEphemeralPort = true;
    cfgA.enableReusePort = true;
    cfgA.reactorCpuCore = 0;
    cfgA.tickIntervalMs = 15;

    ServerCapture capA {};
    const TcpServer::Callbacks cbs {
        &ServerCapture::onConnect,
        &ServerCapture::onData,
        &ServerCapture::onDisconnect,
        &ServerCapture::onWakeup,
        &ServerCapture::onTick
    };

    TcpServer serverA(cfgA, cbs, &capA);
    ASSERT_TRUE(serverA.isRunning());
    ASSERT_NE(serverA.localPort(), 0);

    // Second reactor sharing the exact same port via SO_REUSEPORT (5G multi-core scaling).
    TcpServerConfig cfgB = cfgA;
    cfgB.port = serverA.localPort();
    cfgB.allowEphemeralPort = false;
    cfgB.tickIntervalMs = 0;

    ServerCapture capB {};
    TcpServer serverB(cfgB, cbs, &capB);
    ASSERT_TRUE(serverB.isRunning());
    EXPECT_EQ(serverB.localPort(), serverA.localPort());

    serverA.notifyWakeup();

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while ((capA.wakeupCount.load(std::memory_order_acquire) < 1 ||
            capA.tickCount.load(std::memory_order_acquire) < 2) &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }

    EXPECT_GE(capA.wakeupCount.load(std::memory_order_acquire), 1);
    EXPECT_GE(capA.tickCount.load(std::memory_order_acquire), 2);

    EXPECT_TRUE(serverB.close());
    EXPECT_TRUE(serverA.close());
}

TEST(TcpServerTest, CallingCloseInsideReactorCallbackDoesNotDeadlock) {
    TcpServerConfig cfg {};
    cfg.bindAddress = "127.0.0.1";
    cfg.allowEphemeralPort = true;

    ServerCapture capture {};
    capture.closeServerOnData = true;

    TcpServer server(cfg, &ServerCapture::onData, &capture);
    capture.server = &server;
    ASSERT_TRUE(server.isRunning());

    const int cfd = connectLoopback(server.localPort());
    ASSERT_GE(cfd, 0);
    const char trigger[] = "STOP";
    (void)::send(cfd, trigger, sizeof(trigger) - 1, MSG_NOSIGNAL);

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!capture.closedInsideCallback.load(std::memory_order_acquire) &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    EXPECT_TRUE(capture.closedInsideCallback.load(std::memory_order_acquire));
    EXPECT_FALSE(server.isRunning());

    ::close(cfd);
    EXPECT_TRUE(server.close());
}
