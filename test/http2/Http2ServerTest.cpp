/**
 * @file Http2ServerTest.cpp
 * @brief End-to-end 5G Core SBI tests for Http2Server (async NF flows, 503/413 ProblemDetails,
 *        3GPP priority bypass, PING keepalive, and graceful GOAWAY drain).
 */

#include "Http2Server.hpp"
#include "mocks/MockHttp2Server.hpp"

#include <gtest/gtest.h>
#include <nghttp2/nghttp2.h>

#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <memory>
#include <netinet/in.h>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <sys/time.h>
#include <thread>
#include <unordered_map>
#include <utility>
#include <unistd.h>
#include <vector>

using namespace http2::server;

namespace {

class LoopbackH2Client {
public:
    struct Response {
        int status {0};
        std::string contentType {};
        std::string location {};
        std::string body {};
        bool closed {false};
    };

    bool connectTo(std::uint16_t port) {
        m_fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (m_fd < 0) {
            return false;
        }

        sockaddr_in addr {};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = htons(port);

        if (::connect(m_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
            ::close(m_fd);
            m_fd = -1;
            return false;
        }

        nghttp2_session_callbacks* cbs = nullptr;
        nghttp2_session_callbacks_new(&cbs);
        nghttp2_session_callbacks_set_on_header_callback(cbs, &onHeader);
        nghttp2_session_callbacks_set_on_data_chunk_recv_callback(cbs, &onDataChunk);
        nghttp2_session_callbacks_set_on_frame_recv_callback(cbs, &onFrameRecv);
        nghttp2_session_callbacks_set_on_stream_close_callback(cbs, &onStreamClose);
        nghttp2_session_client_new(&m_session, cbs, this);
        nghttp2_session_callbacks_del(cbs);

        nghttp2_submit_settings(m_session, NGHTTP2_FLAG_NONE, nullptr, 0);
        m_authority = "127.0.0.1:" + std::to_string(port);
        return flushOut();
    }

    ~LoopbackH2Client() {
        close();
    }

    /// Makes pumpOnce() fail instead of blocking forever when the server never answers.
    void setRecvTimeoutMs(int timeoutMs) {
        const timeval tv {timeoutMs / 1000, (timeoutMs % 1000) * 1000};
        (void)::setsockopt(m_fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    }

    void close() {
        if (m_session) {
            nghttp2_session_del(m_session);
            m_session = nullptr;
        }
        if (m_fd >= 0) {
            ::close(m_fd);
            m_fd = -1;
        }
    }

    std::int32_t submit(
        std::string_view method,
        std::string_view path,
        const std::vector<std::pair<std::string, std::string>>& extraHeaders = {},
        std::string_view body = {}) {
        std::vector<nghttp2_nv> nvs {};
        auto addNv = [&](std::string_view k, std::string_view v) {
            nvs.push_back(nghttp2_nv {
                const_cast<uint8_t*>(reinterpret_cast<const uint8_t*>(k.data())),
                const_cast<uint8_t*>(reinterpret_cast<const uint8_t*>(v.data())),
                k.size(),
                v.size(),
                NGHTTP2_NV_FLAG_NONE
            });
        };

        addNv(":method", method);
        addNv(":path", path);
        addNv(":scheme", "http");
        addNv(":authority", m_authority);
        for (const auto& [k, v] : extraHeaders) {
            addNv(k, v);
        }

        nghttp2_data_provider2 prd {};
        const nghttp2_data_provider2* prdPtr = nullptr;

        if (!body.empty()) {
            auto payload = std::make_unique<ReqBody>();
            payload->data = std::string(body);
            prd.source.ptr = payload.get();
            prd.read_callback = &onReadBody;
            prdPtr = &prd;

            const std::int32_t sid =
                nghttp2_submit_request2(m_session, nullptr, nvs.data(), nvs.size(), prdPtr, nullptr);
            if (sid > 0) {
                m_reqBodies[sid] = std::move(payload);
            }
            return flushOut() ? sid : -1;
        }

        const std::int32_t sid =
            nghttp2_submit_request2(m_session, nullptr, nvs.data(), nvs.size(), nullptr, nullptr);
        return (sid > 0 && flushOut()) ? sid : -1;
    }

    bool pumpOnce() {
        uint8_t buf[8192];
        const ssize_t n = ::recv(m_fd, buf, sizeof(buf), 0);
        if (n <= 0) {
            return false;
        }
        if (nghttp2_session_mem_recv2(m_session, buf, static_cast<std::size_t>(n)) < 0) {
            return false;
        }
        return flushOut();
    }

    bool waitForStreams(std::size_t expectedClosedCount) {
        while (m_closedCount < expectedClosedCount) {
            if (!pumpOnce()) {
                return false;
            }
        }
        return true;
    }

    std::unordered_map<std::int32_t, Response> responses {};
    bool goawayReceived {false};
    int pingsReceived {0};

private:
    struct ReqBody {
        std::string data {};
        std::size_t offset {0};
    };

    int m_fd {-1};
    nghttp2_session* m_session {nullptr};
    std::string m_authority {};
    std::size_t m_closedCount {0};
    std::unordered_map<std::int32_t, std::unique_ptr<ReqBody>> m_reqBodies {};

    bool flushOut() {
        const uint8_t* out = nullptr;
        while (const nghttp2_ssize n = nghttp2_session_mem_send2(m_session, &out)) {
            if (n < 0) {
                return false;
            }
            if (::send(m_fd, out, static_cast<std::size_t>(n), MSG_NOSIGNAL) <= 0) {
                return false;
            }
        }
        return true;
    }

    static int onHeader(nghttp2_session*,
                        const nghttp2_frame* frame,
                        const uint8_t* name,
                        size_t namelen,
                        const uint8_t* value,
                        size_t valuelen,
                        uint8_t,
                        void* userData) {
        if (frame->hd.type != NGHTTP2_HEADERS) {
            return 0;
        }
        auto* self = static_cast<LoopbackH2Client*>(userData);
        Response& r = self->responses[frame->hd.stream_id];
        const std::string_view k(reinterpret_cast<const char*>(name), namelen);
        const std::string_view v(reinterpret_cast<const char*>(value), valuelen);
        if (k == ":status") {
            r.status = std::atoi(std::string(v).c_str());
        } else if (k == "content-type") {
            r.contentType = std::string(v);
        } else if (k == "location") {
            r.location = std::string(v);
        }
        return 0;
    }

    static int onDataChunk(nghttp2_session*,
                           uint8_t,
                           int32_t streamId,
                           const uint8_t* data,
                           size_t len,
                           void* userData) {
        auto* self = static_cast<LoopbackH2Client*>(userData);
        self->responses[streamId].body.append(reinterpret_cast<const char*>(data), len);
        return 0;
    }

    static int onFrameRecv(nghttp2_session*,
                           const nghttp2_frame* frame,
                           void* userData) {
        auto* self = static_cast<LoopbackH2Client*>(userData);
        if (frame->hd.type == NGHTTP2_GOAWAY) {
            self->goawayReceived = true;
        } else if (frame->hd.type == NGHTTP2_PING && (frame->hd.flags & NGHTTP2_FLAG_ACK) == 0) {
            ++self->pingsReceived;
        }
        return 0;
    }

    static int onStreamClose(nghttp2_session*,
                             int32_t streamId,
                             uint32_t,
                             void* userData) {
        auto* self = static_cast<LoopbackH2Client*>(userData);
        self->responses[streamId].closed = true;
        ++self->m_closedCount;
        self->m_reqBodies.erase(streamId);
        return 0;
    }

    static nghttp2_ssize onReadBody(nghttp2_session*,
                                    int32_t,
                                    uint8_t* buf,
                                    size_t length,
                                    uint32_t* dataFlags,
                                    nghttp2_data_source* source,
                                    void*) {
        auto* b = static_cast<ReqBody*>(source->ptr);
        const std::size_t rem = b->data.size() - b->offset;
        const std::size_t toCopy = std::min(length, rem);
        if (toCopy > 0) {
            std::memcpy(buf, b->data.data() + b->offset, toCopy);
            b->offset += toCopy;
        }
        if (b->offset >= b->data.size()) {
            *dataFlags |= NGHTTP2_DATA_FLAG_EOF;
        }
        return static_cast<nghttp2_ssize>(toCopy);
    }
};

struct SbiTestNf {
    Http2Server* server {nullptr};
    std::atomic<std::int32_t> heldConnId {-1};
    std::atomic<std::int32_t> heldStreamId {-1};

    static void onRequest(void* ctx,
                          const Http2Request& req,
                          Http2Response& resp) noexcept {
        auto* nf = static_cast<SbiTestNf*>(ctx);

        if (req.path() == "/hold-stream") {
            resp.defer();
            nf->heldConnId.store(req.connectionId, std::memory_order_release);
            nf->heldStreamId.store(req.streamId, std::memory_order_release);
            return;
        }

        if (req.path() == "/async-smf") {
            // Simulate AMF deferring the SBI stream while calling a downstream NF on a worker thread.
            resp.defer();
            const std::int32_t connId = req.connectionId;
            const std::int32_t streamId = req.streamId;
            const std::string bodyCopy(req.bodyAsStringView());
            Http2Server* srv = nf->server;

            std::thread([srv, connId, streamId, bodyCopy]() {
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
                Http2Response asyncResp {};
                asyncResp.statusCode = 201;
                (void)asyncResp.addHeader("content-type", "application/json");
                (void)asyncResp.addHeader("location", "/nsmf-pdusession/v1/sm-contexts/ctx-99");
                (void)asyncResp.setBody(bodyCopy);
                (void)srv->submitResponseAsync(connId, streamId, asyncResp);
            }).detach();
            return;
        }

        resp.statusCode = 200;
        (void)resp.addHeader("content-type", "application/json");
        resp.setBodyStatic(R"({"status":"ok"})");
    }
};

} // namespace

TEST(Http2ServerTest, UnstartedServerRejectsInvalidConfigAndNullCallback) {
    Http2ServerConfig badCfg {};
    Http2Server concreteServer(badCfg);
    IHttp2Server& server = concreteServer;

    EXPECT_FALSE(server.isRunning());
    EXPECT_EQ(server.activeConnections(), 0U);
    EXPECT_EQ(server.activeStreams(), 0U);
    EXPECT_FALSE(server.start(&SbiTestNf::onRequest, nullptr));

    Http2Response dummy {};
    EXPECT_FALSE(server.submitResponseAsync(1, 1, dummy));

    ::testing::StrictMock<MockHttp2Server> mockServer;
    EXPECT_CALL(mockServer, isRunning()).WillOnce(::testing::Return(false));
    EXPECT_FALSE(mockServer.isRunning());
}

TEST(Http2ServerTest, SupportsChainedNfAsyncDeferredResponsesAndInlineFastPath) {
    Http2ServerConfig cfg {};
    cfg.tcpConfig.bindAddress = "127.0.0.1";
    cfg.tcpConfig.allowEphemeralPort = true;

    Http2Server server(cfg);
    SbiTestNf nf {&server};
    ASSERT_TRUE(server.start(&SbiTestNf::onRequest, &nf));

    LoopbackH2Client client {};
    ASSERT_TRUE(client.connectTo(server.localPort()));

    // Stream 1: async deferred SMF session creation (completes after 10 ms on worker thread)
    const std::int32_t s1 = client.submit(
        "POST",
        "/async-smf",
        {{"content-type", "application/json"}, {"3gpp-sbi-max-rsp-time", "1000"}},
        R"({"dnn":"internet"})");

    // Stream 3: fast inline health check (completes immediately ahead of Stream 1!)
    const std::int32_t s3 = client.submit("GET", "/health");

    ASSERT_EQ(s1, 1);
    ASSERT_EQ(s3, 3);
    ASSERT_TRUE(client.waitForStreams(2));

    EXPECT_EQ(client.responses[3].status, 200);
    EXPECT_EQ(client.responses[3].body, R"({"status":"ok"})");

    EXPECT_EQ(client.responses[1].status, 201);
    EXPECT_EQ(client.responses[1].location, "/nsmf-pdusession/v1/sm-contexts/ctx-99");
    EXPECT_EQ(client.responses[1].body, R"({"dnn":"internet"})");

    client.close();
    EXPECT_TRUE(server.stop());
}

TEST(Http2ServerTest, Enforces503OverloadWith3gppPriorityBypassAnd413PayloadGuard) {
    Http2ServerConfig cfg {};
    cfg.tcpConfig.bindAddress = "127.0.0.1";
    cfg.tcpConfig.allowEphemeralPort = true;
    cfg.maxRequestBodyBytes = 32;
    cfg.maxTotalInFlightStreams = 1; // Only 1 normal stream allowed in-flight at a time
    cfg.priorityBypassThreshold = 8; // 3GPP priority 0..8 bypasses soft 503 CONGESTION

    Http2Server server(cfg);
    SbiTestNf nf {&server};
    ASSERT_TRUE(server.start(&SbiTestNf::onRequest, &nf));

    LoopbackH2Client client {};
    ASSERT_TRUE(client.connectTo(server.localPort()));

    // 1. Test 413 Payload Too Large guard (> 32 bytes)
    const std::string bigBody(64, 'X');
    const std::int32_t sOversized = client.submit(
        "POST", "/sm-contexts", {{"content-type", "application/json"}}, bigBody);
    ASSERT_EQ(sOversized, 1);
    ASSERT_TRUE(client.waitForStreams(1));
    EXPECT_EQ(client.responses[1].status, 413);
    EXPECT_EQ(client.responses[1].contentType, "application/problem+json");
    EXPECT_NE(client.responses[1].body.find("PAYLOAD_TOO_LARGE"), std::string::npos);

    // 2. Open Stream 3 and hold it deferred so active in-flight streams == 1 (at limit!)
    const std::int32_t sHeld = client.submit("GET", "/hold-stream");
    ASSERT_EQ(sHeld, 3);

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (nf.heldStreamId.load(std::memory_order_acquire) != 3 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(nf.heldStreamId.load(std::memory_order_acquire), 3);

    // 3. Low-priority Stream 5 (priority 24 > 8) gets shed with 503 CONGESTION ProblemDetails!
    const std::int32_t sLowPrio = client.submit(
        "GET", "/normal", {{"3gpp-sbi-message-priority", "24"}});
    // 4. High-priority emergency Stream 7 (priority 2 <= 8) bypasses 503 and succeeds with 200 OK!
    const std::int32_t sHighPrio = client.submit(
        "GET", "/emergency", {{"3gpp-sbi-message-priority", "2"}});
    ASSERT_EQ(sLowPrio, 5);
    ASSERT_EQ(sHighPrio, 7);

    // Wait for Stream 5 and Stream 7 to finish (plus Stream 1 earlier == 3 closed total)
    ASSERT_TRUE(client.waitForStreams(3));
    EXPECT_EQ(client.responses[5].status, 503);
    EXPECT_EQ(client.responses[5].contentType, "application/problem+json");
    EXPECT_NE(client.responses[5].body.find("CONGESTION"), std::string::npos);
    EXPECT_EQ(client.responses[7].status, 200);

    // 5. Initiate graceful GOAWAY drain while Stream 3 is STILL in-flight, then complete Stream 3!
    server.initiateDrain();
    Http2Response delayedReply {};
    delayedReply.statusCode = 200;
    (void)delayedReply.addHeader("content-type", "application/json");
    delayedReply.setBodyStatic(R"({"drainedCleanly":true})");
    ASSERT_TRUE(server.submitResponseAsync(
        nf.heldConnId.load(std::memory_order_acquire), 3, delayedReply));

    ASSERT_TRUE(client.waitForStreams(4));
    EXPECT_EQ(client.responses[3].status, 200);
    EXPECT_EQ(client.responses[3].body, R"({"drainedCleanly":true})");
    EXPECT_TRUE(client.goawayReceived);

    client.close();
    EXPECT_TRUE(server.drainAndStop(500));
}

TEST(Http2ServerTest, PeriodicHttp2PingMaintainsHealthyPeerLink) {
    Http2ServerConfig cfg {};
    cfg.tcpConfig.bindAddress = "127.0.0.1";
    cfg.tcpConfig.allowEphemeralPort = true;
    cfg.pingIntervalMs = 30;
    cfg.pingTimeoutMs = 500;

    Http2Server server(cfg);
    SbiTestNf nf {&server};
    ASSERT_TRUE(server.start(&SbiTestNf::onRequest, &nf));

    LoopbackH2Client client {};
    ASSERT_TRUE(client.connectTo(server.localPort()));

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (client.pingsReceived < 1 && std::chrono::steady_clock::now() < deadline) {
        ASSERT_TRUE(client.pumpOnce());
    }

    EXPECT_GE(client.pingsReceived, 1);
    EXPECT_EQ(server.activeConnections(), 1U);

    client.close();
    EXPECT_TRUE(server.stop());
}

TEST(Http2ServerTest, DeferredStreamWithoutReplyGets504AndConnectionStaysUsable) {
    Http2ServerConfig cfg {};
    cfg.tcpConfig.bindAddress = "127.0.0.1";
    cfg.tcpConfig.allowEphemeralPort = true;
    cfg.deferredResponseTimeoutMs = 100; // Deadline when the request has no 3gpp-sbi-max-rsp-time

    Http2Server server(cfg);
    SbiTestNf nf {&server};
    ASSERT_TRUE(server.start(&SbiTestNf::onRequest, &nf));

    LoopbackH2Client client {};
    ASSERT_TRUE(client.connectTo(server.localPort()));
    client.setRecvTimeoutMs(3000);

    // Stream 1: deferred and never answered by the NF -> 504 after the default deadline.
    auto start = std::chrono::steady_clock::now();
    ASSERT_EQ(client.submit("GET", "/hold-stream"), 1);
    ASSERT_TRUE(client.waitForStreams(1));
    EXPECT_GE(std::chrono::steady_clock::now() - start, std::chrono::milliseconds(100));
    EXPECT_EQ(client.responses[1].status, 504);
    EXPECT_EQ(client.responses[1].contentType, "application/problem+json");
    EXPECT_NE(client.responses[1].body.find("TIMED_OUT_REQUEST"), std::string::npos);

    // The NF's late reply is accepted into the queue but dropped by the reactor.
    Http2Response lateReply {};
    lateReply.statusCode = 200;
    EXPECT_TRUE(server.submitResponseAsync(nf.heldConnId.load(std::memory_order_acquire), 1, lateReply));

    // Stream 3: 3gpp-sbi-max-rsp-time (300 ms) overrides the default deadline.
    start = std::chrono::steady_clock::now();
    ASSERT_EQ(client.submit("GET", "/hold-stream", {{"3gpp-sbi-max-rsp-time", "300"}}), 3);
    ASSERT_TRUE(client.waitForStreams(2));
    EXPECT_GE(std::chrono::steady_clock::now() - start, std::chrono::milliseconds(300));
    EXPECT_EQ(client.responses[3].status, 504);

    // Stream 5: the same connection still serves normal requests.
    ASSERT_EQ(client.submit("GET", "/health"), 5);
    ASSERT_TRUE(client.waitForStreams(3));
    EXPECT_EQ(client.responses[5].status, 200);
    EXPECT_EQ(server.activeConnections(), 1U);

    client.close();
    EXPECT_TRUE(server.stop());
}
