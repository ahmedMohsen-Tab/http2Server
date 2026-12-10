/**
 * @file nghttp2EngineTest.cpp
 * @brief Unit tests for server-side NgHttp2Engine (lifecycle, framing, PING, GOAWAY, RST_STREAM).
 */

#include "nghttp2/nghttp2EngineTest.hpp"
#include "mocks/MockHttp2Engine.hpp"

#include <array>
#include <string>
#include <vector>

using namespace http2::server;

namespace {

constexpr std::array<Http2HeaderField, 2> makeDefaultResponseHeaders(std::string_view status = "200") {
    return {{
        {":status", status},
        {"content-type", "application/json"},
    }};
}

} // namespace

TEST_F(NgHttp2EngineTest, UninitializedStateRejectsAllOperations) {
    EXPECT_FALSE(engine.isAlive());
    EXPECT_EQ(engine.listener(), nullptr);

    const auto headers = makeDefaultResponseHeaders();
    EXPECT_FALSE(engine.submitResponse(1, headers.data(), headers.size()));
    EXPECT_FALSE(engine.submitPing(42));
    EXPECT_FALSE(engine.submitShutdownNotice());
    EXPECT_FALSE(engine.submitGoaway(0));
    EXPECT_FALSE(engine.submitRstStream(1, 8));

    const std::byte sample {0x00};
    EXPECT_FALSE(engine.feedData(&sample, 1));

    const std::byte* outData = reinterpret_cast<const std::byte*>(0x1);
    EXPECT_EQ(engine.popOutboundData(outData), 0U);
    EXPECT_EQ(outData, nullptr);
}

TEST_F(NgHttp2EngineTest, InitFailsWhenListenerIsNull) {
    EXPECT_FALSE(engine.init(nullptr));
    EXPECT_FALSE(engine.isAlive());
    EXPECT_EQ(engine.listener(), nullptr);
}

TEST_F(NgHttp2EngineTest, InitQueuesInitialServerSettingsFrame) {
    engine.configureSettings(128, 131072);
    ASSERT_TRUE(engine.init(&listener));
    EXPECT_TRUE(engine.isAlive());
    EXPECT_EQ(engine.listener(), &listener);

    const std::byte* out = nullptr;
    const std::size_t len = engine.popOutboundData(out);

    ASSERT_GE(len, 9U);
    ASSERT_NE(out, nullptr);
    EXPECT_EQ(static_cast<std::uint8_t>(out[3]), 0x04U);
}

TEST_F(NgHttp2EngineTest, RejectsInvalidClientConnectionPrefaceMagic) {
    ASSERT_TRUE(engine.init(&listener));
    constexpr std::string_view kHttp1Request = "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n";
    EXPECT_FALSE(engine.feedData(
        reinterpret_cast<const std::byte*>(kHttp1Request.data()), kHttp1Request.size()));
}

TEST_F(NgHttp2EngineTest, GetAndPostRoundTripsDecodeHeadersAndBodies) {
    ASSERT_TRUE(engine.init(&listener));
    listener.autoResponderEngine = &engine;
    listener.echoRequestBody = true;

    ASSERT_EQ(client.submitRequest("GET", "/health"), 1);
    ASSERT_EQ(client.submitRequest("POST", "/nsmf-pdusession/v1/sm-contexts", R"({"dnn":"ims"})"), 3);

    exchangeFrames();

    ASSERT_TRUE(client.responses.contains(1));
    EXPECT_TRUE(client.responses.at(1).closed);
    EXPECT_EQ(client.responses.at(1).findHeader(":status"), "200");

    ASSERT_TRUE(client.responses.contains(3));
    EXPECT_TRUE(client.responses.at(3).closed);
    EXPECT_EQ(client.responses.at(3).body, R"({"dnn":"ims"})");
}

TEST_F(NgHttp2EngineTest, PingAndPingAckRoundTripForSbiPeerLiveness) {
    ASSERT_TRUE(engine.init(&listener));
    exchangeFrames(2);

    constexpr std::uint64_t kPingToken = 0xCAFEBABE12345678ULL;
    ASSERT_TRUE(engine.submitPing(kPingToken));
    exchangeFrames(2);

    ASSERT_EQ(listener.pingAcks.size(), 1U);
    EXPECT_EQ(listener.pingAcks[0], kPingToken);
}

TEST_F(NgHttp2EngineTest, TwoPhaseGoawayAndRstStreamSupport5gNfDrainAndCancel) {
    ASSERT_TRUE(engine.init(&listener));
    ASSERT_EQ(client.submitRequest("GET", "/stream-one"), 1);
    ASSERT_EQ(client.submitRequest("GET", "/stream-three"), 3);

    pumpServerToClient();
    pumpClientToServer();

    // Stage 1: emit RFC 9113 shutdown notice while streams 1 and 3 are still open!
    ASSERT_TRUE(engine.submitShutdownNotice());
    pumpServerToClient();
    EXPECT_TRUE(client.goawayReceived);
    EXPECT_EQ(client.lastGoawayStreamId, 2147483647);

    // Stage 2: emit GOAWAY(last_proc_stream_id == 3) BEFORE closing the open streams,
    // then cancel stream 3 via RST_STREAM (CANCEL = 8) and respond normally on stream 1.
    ASSERT_TRUE(engine.submitGoaway(0U));
    ASSERT_TRUE(engine.submitRstStream(3, 8U));
    const auto hdrs = makeDefaultResponseHeaders("200");
    ASSERT_TRUE(engine.submitResponse(1, hdrs.data(), hdrs.size()));

    exchangeFrames();

    EXPECT_TRUE(client.goawayReceived);
    EXPECT_EQ(client.lastGoawayStreamId, 3);
    EXPECT_EQ(client.lastGoawayErrorCode, 0U);
    EXPECT_EQ(client.responses.at(1).errorCode, 0U);
    EXPECT_EQ(client.responses.at(3).errorCode, 8U);
}

TEST_F(NgHttp2EngineTest, WorksWithGoogleMockInterfaces) {
    ::testing::StrictMock<MockHttp2Engine> mockEngine;
    ::testing::NiceMock<MockHttp2EngineListener> mockListener;

    EXPECT_CALL(mockEngine, init(&mockListener)).WillOnce(::testing::Return(true));
    EXPECT_CALL(mockEngine, submitPing(77ULL)).WillOnce(::testing::Return(true));

    EXPECT_TRUE(mockEngine.init(&mockListener));
    EXPECT_TRUE(mockEngine.submitPing(77ULL));
}
