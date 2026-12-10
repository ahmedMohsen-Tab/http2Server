#ifndef HTTP2_SERVER_NGHTTP2_ENGINE_TEST_HPP_
#define HTTP2_SERVER_NGHTTP2_ENGINE_TEST_HPP_

#include "nghttp2/nghttp2Engine.hpp"

#include <gtest/gtest.h>
#include <nghttp2/nghttp2.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace http2::server {

/**
 * @file nghttp2EngineTest.hpp
 * @brief GoogleTest fixture and in-memory HTTP/2 client peer helpers for testing server NgHttp2Engine.
 */

struct RecordedServerStreamEvents {
    bool began {false};
    bool requestCompleted {false};
    bool closed {false};
    std::uint32_t errorCode {0xFFFFFFFFU};
    std::vector<std::pair<std::string, std::string>> headers {};
    std::string body {};

    [[nodiscard]] std::string findHeader(std::string_view key) const {
        for (const auto& [k, v] : headers) {
            if (k == key) {
                return v;
            }
        }
        return {};
    }
};

class RecordingServerEngineListener final : public IHttp2EngineListener {
public:
    NgHttp2Engine* autoResponderEngine {nullptr};
    std::string autoStatus {"200"};
    std::vector<std::pair<std::string, std::string>> autoHeaders {
        {"content-type", "application/json"}
    };
    std::string autoBody {R"({"ok":true})"};
    bool echoRequestBody {false};

    std::vector<std::uint64_t> pingAcks {};

    void onStreamBegin(std::int32_t streamId) noexcept override {
        streams[streamId].began = true;
    }

    void onHeader(std::int32_t streamId,
                  std::string_view name,
                  std::string_view value) noexcept override {
        streams[streamId].headers.emplace_back(std::string(name), std::string(value));
    }

    void onDataChunk(std::int32_t streamId,
                     const std::byte* data,
                     std::size_t size) noexcept override {
        streams[streamId].body.append(reinterpret_cast<const char*>(data), size);
    }

    void onRequestComplete(std::int32_t streamId) noexcept override {
        RecordedServerStreamEvents& ev = streams[streamId];
        ev.requestCompleted = true;

        if (autoResponderEngine) {
            std::vector<Http2HeaderField> respHeaders {};
            respHeaders.push_back(Http2HeaderField {":status", autoStatus});
            for (const auto& [k, v] : autoHeaders) {
                respHeaders.push_back(Http2HeaderField {k, v});
            }

            const std::string& payload = echoRequestBody ? ev.body : autoBody;
            (void)autoResponderEngine->submitResponse(
                streamId,
                respHeaders.data(),
                respHeaders.size(),
                payload.empty() ? nullptr : reinterpret_cast<const std::byte*>(payload.data()),
                payload.size());
        }
    }

    void onStreamClose(std::int32_t streamId,
                       std::uint32_t errorCode) noexcept override {
        RecordedServerStreamEvents& ev = streams[streamId];
        ev.closed = true;
        ev.errorCode = errorCode;
    }

    void onPingAck(std::uint64_t opaquePayload) noexcept override {
        pingAcks.push_back(opaquePayload);
    }

    std::unordered_map<std::int32_t, RecordedServerStreamEvents> streams {};
};

class InMemoryHttp2Client {
public:
    struct ReceivedResponse {
        std::vector<std::pair<std::string, std::string>> headers {};
        std::string body {};
        bool closed {false};
        std::uint32_t errorCode {0xFFFFFFFFU};

        [[nodiscard]] std::string findHeader(std::string_view key) const {
            for (const auto& [k, v] : headers) {
                if (k == key) {
                    return v;
                }
            }
            return {};
        }
    };

    InMemoryHttp2Client() {
        nghttp2_session_callbacks* cbs = nullptr;
        nghttp2_session_callbacks_new(&cbs);
        nghttp2_session_callbacks_set_on_header_callback(cbs, &onHeader);
        nghttp2_session_callbacks_set_on_data_chunk_recv_callback(cbs, &onDataChunk);
        nghttp2_session_callbacks_set_on_frame_recv_callback(cbs, &onFrameRecv);
        nghttp2_session_callbacks_set_on_stream_close_callback(cbs, &onStreamClose);
        nghttp2_session_client_new(&m_client, cbs, this);
        nghttp2_session_callbacks_del(cbs);

        nghttp2_submit_settings(m_client, NGHTTP2_FLAG_NONE, nullptr, 0);
    }

    ~InMemoryHttp2Client() {
        if (m_client) {
            nghttp2_session_del(m_client);
        }
    }

    InMemoryHttp2Client(const InMemoryHttp2Client&) = delete;
    InMemoryHttp2Client& operator=(const InMemoryHttp2Client&) = delete;

    [[nodiscard]] std::int32_t submitRequest(
        std::string_view method,
        std::string_view path,
        std::string_view body = {},
        const std::vector<std::pair<std::string, std::string>>& extraHeaders = {}) {
        std::vector<nghttp2_nv> nvs {};
        auto pushNv = [&](std::string_view k, std::string_view v) {
            nvs.push_back(nghttp2_nv {
                const_cast<uint8_t*>(reinterpret_cast<const uint8_t*>(k.data())),
                const_cast<uint8_t*>(reinterpret_cast<const uint8_t*>(v.data())),
                k.size(),
                v.size(),
                NGHTTP2_NV_FLAG_NONE
            });
        };

        pushNv(":method", method);
        pushNv(":path", path);
        pushNv(":scheme", "http");
        pushNv(":authority", "localhost:8080");
        for (const auto& [k, v] : extraHeaders) {
            pushNv(k, v);
        }

        nghttp2_data_provider2 prd {};
        const nghttp2_data_provider2* prdPtr = nullptr;

        if (!body.empty()) {
            auto buf = std::make_unique<RequestBody>();
            buf->payload = std::string(body);
            prd.source.ptr = buf.get();
            prd.read_callback = &onReadBody;
            prdPtr = &prd;
            const std::int32_t sid =
                nghttp2_submit_request2(m_client, nullptr, nvs.data(), nvs.size(), prdPtr, nullptr);
            if (sid > 0) {
                m_bodies[sid] = std::move(buf);
            }
            return sid;
        }

        return nghttp2_submit_request2(m_client, nullptr, nvs.data(), nvs.size(), nullptr, nullptr);
    }

    [[nodiscard]] std::vector<std::byte> popToServer() {
        std::vector<std::byte> out {};
        const uint8_t* ptr = nullptr;
        while (const nghttp2_ssize n = nghttp2_session_mem_send2(m_client, &ptr)) {
            if (n <= 0) {
                break;
            }
            const auto* bytePtr = reinterpret_cast<const std::byte*>(ptr);
            out.insert(out.end(), bytePtr, bytePtr + n);
        }
        return out;
    }

    [[nodiscard]] bool feedFromServer(const std::byte* data, std::size_t len) {
        const nghttp2_ssize rc = nghttp2_session_mem_recv2(
            m_client, reinterpret_cast<const uint8_t*>(data), len);
        return rc >= 0 && static_cast<std::size_t>(rc) == len;
    }

    std::unordered_map<std::int32_t, ReceivedResponse> responses {};
    bool goawayReceived {false};
    std::int32_t lastGoawayStreamId {-1};
    std::uint32_t lastGoawayErrorCode {0xFFFFFFFFU};

private:
    struct RequestBody {
        std::string payload {};
        std::size_t offset {0};
    };

    std::unordered_map<std::int32_t, std::unique_ptr<RequestBody>> m_bodies {};
    nghttp2_session* m_client {nullptr};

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
        auto* self = static_cast<InMemoryHttp2Client*>(userData);
        self->responses[frame->hd.stream_id].headers.emplace_back(
            std::string(reinterpret_cast<const char*>(name), namelen),
            std::string(reinterpret_cast<const char*>(value), valuelen));
        return 0;
    }

    static int onDataChunk(nghttp2_session*,
                           uint8_t,
                           int32_t streamId,
                           const uint8_t* data,
                           size_t len,
                           void* userData) {
        auto* self = static_cast<InMemoryHttp2Client*>(userData);
        self->responses[streamId].body.append(reinterpret_cast<const char*>(data), len);
        return 0;
    }

    static int onFrameRecv(nghttp2_session*,
                           const nghttp2_frame* frame,
                           void* userData) {
        if (frame->hd.type == NGHTTP2_GOAWAY) {
            auto* self = static_cast<InMemoryHttp2Client*>(userData);
            self->goawayReceived = true;
            self->lastGoawayStreamId = frame->goaway.last_stream_id;
            self->lastGoawayErrorCode = frame->goaway.error_code;
        }
        return 0;
    }

    static int onStreamClose(nghttp2_session*,
                             int32_t streamId,
                             uint32_t errorCode,
                             void* userData) {
        auto* self = static_cast<InMemoryHttp2Client*>(userData);
        auto& r = self->responses[streamId];
        r.closed = true;
        r.errorCode = errorCode;
        self->m_bodies.erase(streamId);
        return 0;
    }

    static nghttp2_ssize onReadBody(nghttp2_session*,
                                    int32_t,
                                    uint8_t* buf,
                                    size_t length,
                                    uint32_t* dataFlags,
                                    nghttp2_data_source* source,
                                    void*) {
        auto* body = static_cast<RequestBody*>(source->ptr);
        const std::size_t rem = body->payload.size() - body->offset;
        const std::size_t toCopy = std::min(length, rem);
        if (toCopy > 0) {
            std::memcpy(buf, body->payload.data() + body->offset, toCopy);
            body->offset += toCopy;
        }
        if (body->offset >= body->payload.size()) {
            *dataFlags |= NGHTTP2_DATA_FLAG_EOF;
        }
        return static_cast<nghttp2_ssize>(toCopy);
    }
};

class NgHttp2EngineTest : public ::testing::Test {
protected:
    void pumpServerToClient() {
        const std::byte* out = nullptr;
        while (const std::size_t len = engine.popOutboundData(out)) {
            ASSERT_NE(out, nullptr);
            ASSERT_TRUE(client.feedFromServer(out, len));
        }
    }

    void pumpClientToServer() {
        const std::vector<std::byte> cliBytes = client.popToServer();
        if (!cliBytes.empty()) {
            ASSERT_TRUE(engine.feedData(cliBytes.data(), cliBytes.size()));
        }
    }

    void exchangeFrames(int rounds = 4) {
        for (int i = 0; i < rounds; ++i) {
            pumpServerToClient();
            pumpClientToServer();
        }
        pumpServerToClient();
    }

    RecordingServerEngineListener listener {};
    NgHttp2Engine engine {};
    InMemoryHttp2Client client {};
};

} // namespace http2::server

#endif // HTTP2_SERVER_NGHTTP2_ENGINE_TEST_HPP_
