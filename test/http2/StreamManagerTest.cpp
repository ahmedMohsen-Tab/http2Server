/**
 * @file StreamManagerTest.cpp
 * @brief Unit tests for server-side O(1) StreamManager demultiplexing and 413 payload size guard.
 */

#include "StreamManager.hpp"

#include <gtest/gtest.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <unordered_map>

using namespace http2::server;

namespace {

struct DispatchRecorder {
    int appCallCount {0};
    int rejectCount {0};
    int lastRejectStatus {0};
    std::string lastRejectBody {};
    std::unordered_map<std::int32_t, std::string> bodyByStream {};

    static void onRequest(void* ctx,
                          const Http2Request& req,
                          Http2Response& resp) noexcept {
        auto* self = static_cast<DispatchRecorder*>(ctx);
        ++self->appCallCount;
        self->bodyByStream[req.streamId] = std::string(req.bodyAsStringView());
        resp.statusCode = 200;
    }

    static void onReject(void* ctx,
                         std::int32_t /*streamId*/,
                         const Http2Response& errResp) noexcept {
        auto* self = static_cast<DispatchRecorder*>(ctx);
        ++self->rejectCount;
        self->lastRejectStatus = errResp.statusCode;
        self->lastRejectBody = std::string(errResp.bodyAsStringView());
    }
};

} // namespace

TEST(StreamManagerTest, EnforcesMaxPayloadGuardWith413ProblemDetails) {
    DispatchRecorder recorder {};
    StreamManager mgr {};
    ASSERT_TRUE(mgr.init(&DispatchRecorder::onRequest, &recorder));
    mgr.setGuardCallbacks(&DispatchRecorder::onReject, nullptr);
    mgr.setConnectionContext(101, 16U); // Max 16 bytes body

    // Stream 1: within 16-byte limit -> reaches app handler
    mgr.onStreamBegin(1);
    mgr.onHeader(1, ":method", "POST");
    mgr.onHeader(1, ":path", "/ok");
    const std::string small = "12345678";
    mgr.onDataChunk(1, reinterpret_cast<const std::byte*>(small.data()), small.size());
    mgr.onRequestComplete(1);
    EXPECT_EQ(recorder.appCallCount, 1);
    EXPECT_EQ(recorder.rejectCount, 0);

    // Stream 3: exceeds 16-byte limit -> blocked from app handler, emits 413 PAYLOAD_TOO_LARGE
    mgr.onStreamBegin(3);
    mgr.onHeader(3, ":method", "POST");
    mgr.onHeader(3, ":path", "/too-big");
    const std::string oversized = "0123456789ABCDEF_OVERFLOW";
    mgr.onDataChunk(3, reinterpret_cast<const std::byte*>(oversized.data()), oversized.size());
    mgr.onRequestComplete(3);

    EXPECT_EQ(recorder.appCallCount, 1);
    EXPECT_EQ(recorder.rejectCount, 1);
    EXPECT_EQ(recorder.lastRejectStatus, 413);
    EXPECT_NE(recorder.lastRejectBody.find("PAYLOAD_TOO_LARGE"), std::string::npos);

    mgr.onStreamClose(1, 0U);
    mgr.onStreamClose(3, 0U);
    EXPECT_EQ(mgr.activeStreamCount(), 0U);
}

// Regression test: streams 1, 513 and 1025 all hash to slot 0 ((id >> 1) & 255 == 0).
// Before the fix, stream 513 was silently dropped while stream 1 was still open.
TEST(StreamManagerTest, StreamsSharingAHomeSlotAreAllDispatched) {
    DispatchRecorder recorder {};
    StreamManager mgr {};
    ASSERT_TRUE(mgr.init(&DispatchRecorder::onRequest, &recorder));
    mgr.setConnectionContext(101, 0U);

    mgr.onStreamBegin(1);                 // slow request: stays open
    mgr.onHeader(1, ":method", "GET");

    mgr.onStreamBegin(513);               // same home slot as stream 1
    mgr.onHeader(513, ":method", "GET");
    mgr.onRequestComplete(513);
    EXPECT_EQ(recorder.appCallCount, 1);
    EXPECT_EQ(recorder.bodyByStream.count(513), 1U);

    mgr.onStreamBegin(1025);              // third stream on the same home slot
    mgr.onRequestComplete(1025);
    EXPECT_EQ(recorder.appCallCount, 2);
    EXPECT_EQ(mgr.activeStreamCount(), 3U);

    // Close the middle stream of the chain: 1025 must still be found behind the empty slot.
    mgr.onStreamClose(513, 0U);
    EXPECT_FALSE(mgr.isStreamOpen(513));
    EXPECT_TRUE(mgr.isStreamOpen(1025));
    EXPECT_TRUE(mgr.isStreamOpen(1));

    mgr.onRequestComplete(1);             // the slow stream still completes normally
    EXPECT_EQ(recorder.appCallCount, 3);

    mgr.onStreamClose(1, 0U);
    mgr.onStreamClose(1025, 0U);
    EXPECT_EQ(mgr.activeStreamCount(), 0U);
}

// Worst case: kMaxSlots open streams that all share one home slot.
TEST(StreamManagerTest, AllSlotsUsableWhenEveryStreamSharesOneHomeSlot) {
    DispatchRecorder recorder {};
    StreamManager mgr {};
    ASSERT_TRUE(mgr.init(&DispatchRecorder::onRequest, &recorder));
    mgr.setConnectionContext(101, 0U);

    constexpr std::int32_t kStride = 2 * static_cast<std::int32_t>(StreamManager::kMaxSlots); // 512
    for (std::size_t i = 0; i < StreamManager::kMaxSlots; ++i) {
        mgr.onStreamBegin(1 + kStride * static_cast<std::int32_t>(i));
    }
    EXPECT_EQ(mgr.activeStreamCount(), StreamManager::kMaxSlots);

    for (std::size_t i = 0; i < StreamManager::kMaxSlots; ++i) {
        mgr.onRequestComplete(1 + kStride * static_cast<std::int32_t>(i));
    }
    EXPECT_EQ(recorder.appCallCount, static_cast<int>(StreamManager::kMaxSlots));

    for (std::size_t i = 0; i < StreamManager::kMaxSlots; ++i) {
        mgr.onStreamClose(1 + kStride * static_cast<std::int32_t>(i), 0U);
    }
    EXPECT_EQ(mgr.activeStreamCount(), 0U);
}

// Deferred streams: each one ends exactly once, either by the app's reply or by its deadline.
TEST(StreamManagerTest, DeferredStreamsExpireOnceAndAcceptExactlyOneReply) {
    DispatchRecorder recorder {};
    StreamManager mgr {};
    ASSERT_TRUE(mgr.init(&DispatchRecorder::onRequest, &recorder));
    mgr.setConnectionContext(101, 0U);
    std::array<std::int32_t, StreamManager::kMaxSlots> expired {};

    mgr.onStreamBegin(1);
    mgr.onRequestComplete(1);
    mgr.onStreamBegin(3);
    mgr.onRequestComplete(3);
    EXPECT_FALSE(mgr.claimDeferredReply(1));   // not deferred: an async reply would be a duplicate
    ASSERT_TRUE(mgr.markDeferred(1, 1000));
    ASSERT_TRUE(mgr.markDeferred(3, 2000));
    EXPECT_FALSE(mgr.markDeferred(5, 1000));   // stream 5 is not open

    // Deadlines expire strictly after their value: nothing at 1000, stream 1 once at 1001, then only 3.
    EXPECT_EQ(mgr.takeExpiredDeferred(1000, expired.data(), expired.size()), 0U);
    ASSERT_EQ(mgr.takeExpiredDeferred(1001, expired.data(), expired.size()), 1U);
    EXPECT_EQ(expired[0], 1);
    ASSERT_EQ(mgr.takeExpiredDeferred(5000, expired.data(), expired.size()), 1U);
    EXPECT_EQ(expired[0], 3);
    EXPECT_FALSE(mgr.claimDeferredReply(1));   // late app reply after the 504: dropped

    // App reply before the deadline: the first reply wins, duplicates are dropped, no 504 later.
    mgr.onStreamBegin(5);
    mgr.onRequestComplete(5);
    ASSERT_TRUE(mgr.markDeferred(5, 1000));
    EXPECT_TRUE(mgr.claimDeferredReply(5));
    EXPECT_FALSE(mgr.claimDeferredReply(5));
    EXPECT_EQ(mgr.takeExpiredDeferred(5000, expired.data(), expired.size()), 0U);

    // Client resets a deferred stream: no reply and no 504; the reused slot starts clean.
    mgr.onStreamBegin(7);
    mgr.onRequestComplete(7);
    ASSERT_TRUE(mgr.markDeferred(7, 1000));
    mgr.onStreamClose(7, 0U);
    EXPECT_FALSE(mgr.claimDeferredReply(7));
    mgr.onStreamBegin(519);                    // same home slot as stream 7
    EXPECT_FALSE(mgr.claimDeferredReply(519));
    EXPECT_EQ(mgr.takeExpiredDeferred(5000, expired.data(), expired.size()), 0U);
}
