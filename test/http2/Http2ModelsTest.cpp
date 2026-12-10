/**
 * @file Http2ModelsTest.cpp
 * @brief Unit tests for 5G SBI headers, SbiProblemDetails, AsyncResponseQueue, Http2Request, and Http2Response.
 */

#include "AsyncResponseQueue.hpp"
#include "Http2Request.hpp"
#include "Http2Response.hpp"
#include "Http2ServerConfig.hpp"
#include "SbiProblemDetails.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <cstddef>
#include <string>
#include <thread>
#include <vector>

using namespace http2::server;

TEST(Http2ServerConfigTest, Validates5gSbiConfiguration) {
    Http2ServerConfig cfg {};
    EXPECT_FALSE(cfg.isValid());

    cfg.tcpConfig.bindAddress = "127.0.0.1";
    cfg.tcpConfig.port = 8080;
    EXPECT_TRUE(cfg.isValid());

    cfg.maxConcurrentStreamsPerConn = 300; // > 256 slot limit
    EXPECT_FALSE(cfg.isValid());
    cfg.maxConcurrentStreamsPerConn = 100;

    cfg.pingIntervalMs = 5000;
    cfg.pingTimeoutMs = 0;
    EXPECT_FALSE(cfg.isValid());
    cfg.pingTimeoutMs = 15000;
    EXPECT_TRUE(cfg.isValid());
}

TEST(Http2RequestTest, Parses3gppSbiHeadersZeroAllocation) {
    Http2Request req {};
    req.reserve(1024, 2048);
    req.reset(3, 65537);

    EXPECT_EQ(req.streamId, 3);
    EXPECT_EQ(req.connectionId, 65537);
    EXPECT_EQ(req.sbiMaxRspTimeMs(), 0U);
    EXPECT_EQ(req.sbiMessagePriority(), -1);

    EXPECT_TRUE(req.appendHeader("3gpp-sbi-max-rsp-time", "2500"));
    EXPECT_TRUE(req.appendHeader("3gpp-sbi-message-priority", "8"));
    EXPECT_TRUE(req.appendHeader("3gpp-sbi-sender-timestamp", "Mon, 30 Nov 2026 09:30:00 GMT"));
    EXPECT_TRUE(req.appendHeader("3gpp-sbi-target-apiroot", "http://smf.5gc.mnc001.mcc001.3gppnetwork.org"));
    EXPECT_TRUE(req.appendHeader("3gpp-sbi-callback", "Nsmf_PDUSession_StatusNotify"));
    EXPECT_TRUE(req.appendHeader("authorization", "Bearer eyJhbGciOiJFUzI1NiJ9"));

    EXPECT_EQ(req.sbiMaxRspTimeMs(), 2500U);
    EXPECT_EQ(req.sbiMessagePriority(), 8);
    EXPECT_EQ(req.sbiSenderTimestamp(), "Mon, 30 Nov 2026 09:30:00 GMT");
    EXPECT_EQ(req.sbiTargetApiRoot(), "http://smf.5gc.mnc001.mcc001.3gppnetwork.org");
    EXPECT_EQ(req.sbiCallbackName(), "Nsmf_PDUSession_StatusNotify");
    EXPECT_EQ(req.authorization(), "Bearer eyJhbGciOiJFUzI1NiJ9");
}

TEST(Http2ResponseTest, Formats3gppProblemDetailsAndDeferFlag) {
    Http2Response resp {};
    resp.reserve(1024, 2048);
    EXPECT_FALSE(resp.isDeferred());

    resp.defer();
    EXPECT_TRUE(resp.isDeferred());

    EXPECT_TRUE(resp.setProblemDetails(
        503, "CONGESTION", "Service Unavailable", "Overload on \"SMF-01\""));
    EXPECT_FALSE(resp.isDeferred());
    EXPECT_EQ(resp.statusCode, 503);
    EXPECT_EQ(resp.findHeader("content-type"), "application/problem+json");
    EXPECT_EQ(
        resp.bodyAsStringView(),
        R"({"status":503,"title":"Service Unavailable","detail":"Overload on \"SMF-01\"","cause":"CONGESTION"})");
}

TEST(Http2ResponseTest, ConstantErrorBodiesMatchTheSerializerAndAreNotCopied) {
    struct Case {
        int status;
        std::string_view cause;
        std::string_view title;
        std::string_view detail;
        std::string_view constant;
    };
    const Case cases[] = {
        {413, "PAYLOAD_TOO_LARGE", "Payload Too Large",
         "Request payload exceeds maximum configured SBI body size", SbiErrorBodies::kPayloadTooLarge},
        {503, "CONGESTION", "Service Unavailable",
         "5G NF is experiencing overload; retry on alternate NF instance", SbiErrorBodies::kCongestion},
        {504, "TIMED_OUT_REQUEST", "Gateway Timeout",
         "5G NF did not produce a response within the maximum response time", SbiErrorBodies::kTimedOutRequest},
    };
    for (const Case& c : cases) {
        Http2Response serialized {};
        serialized.reserve(256, 1024);
        ASSERT_TRUE(serialized.setProblemDetails(c.status, c.cause, c.title, c.detail));

        Http2Response constant {};
        constant.reserve(256, 0);
        ASSERT_TRUE(constant.setProblemDetailsStatic(c.status, c.constant));
        EXPECT_EQ(constant.statusCode, c.status);
        EXPECT_EQ(constant.findHeader("content-type"), "application/problem+json");
        EXPECT_EQ(constant.bodyAsStringView(), serialized.bodyAsStringView()) << c.cause;
        EXPECT_EQ(constant.bodyData(), reinterpret_cast<const std::byte*>(c.constant.data())) << "body was copied";
    }
}

TEST(AsyncResponseQueueTest, MultiProducerSingleConsumerLockFreeStress) {
    AsyncResponseQueue queue {};
    ASSERT_TRUE(queue.init(256));

    constexpr int kProducers = 4;
    constexpr int kItemsPerProducer = 50;
    std::vector<std::thread> producers {};

    for (int p = 0; p < kProducers; ++p) {
        producers.emplace_back([&, p]() {
            for (int i = 0; i < kItemsPerProducer; ++i) {
                Http2Response r {};
                r.statusCode = 200;
                (void)r.addHeader("content-type", "application/json");
                (void)r.setBody("worker-" + std::to_string(p));
                const std::int32_t streamId = static_cast<std::int32_t>((i * 2) + 1);
                while (!queue.tryEnqueue(p + 1, streamId, r)) {
                    std::this_thread::yield();
                }
            }
        });
    }

    for (std::thread& t : producers) {
        t.join();
    }

    std::size_t consumed = 0;
    consumed += queue.drainAll(
        [&](std::int32_t connId, std::int32_t streamId, const Http2Response& resp) noexcept {
            EXPECT_GE(connId, 1);
            EXPECT_GT(streamId, 0);
            EXPECT_EQ(resp.statusCode, 200);
            EXPECT_EQ(resp.findHeader("content-type"), "application/json");
        });

    EXPECT_EQ(consumed, static_cast<std::size_t>(kProducers * kItemsPerProducer));
}
