/**
 * @file nghttp2Engine.cpp
 * @brief Implementation of the server-side NgHttp2Engine C++ adapter over the nghttp2 C library.
 */

#include "nghttp2Engine.hpp"

#include <nghttp2/nghttp2.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <iterator>
#include <memory>
#include <vector>

namespace http2::server {

/**
 * @struct NgHttp2Engine::StreamBodyBuffer
 * @brief Owns a copy of an in-flight response payload until @c nghttp2 finishes streaming it.
 */
struct NgHttp2Engine::StreamBodyBuffer {
    std::int32_t streamId {-1};       ///< Target HTTP/2 stream ID owning this response payload.
    std::vector<std::byte> data {};   ///< Contiguous response body bytes.
    std::size_t offset {0};           ///< Current read cursor consumed by nghttp2 DATA frames.
    StreamBodyBuffer* next {nullptr}; ///< Next active payload node in the intrusive list.
};

namespace {

constexpr std::size_t kStackHeaderCapacity = 32;

[[nodiscard]] nghttp2_nv makeNv(const Http2HeaderField& field) noexcept {
    return nghttp2_nv {
        const_cast<uint8_t*>(reinterpret_cast<const uint8_t*>(field.name.data())),
        const_cast<uint8_t*>(reinterpret_cast<const uint8_t*>(field.value.data())),
        field.name.size(),
        field.value.size(),
        NGHTTP2_NV_FLAG_NONE
    };
}

int onBeginHeadersCallback(nghttp2_session* /*session*/,
                           const nghttp2_frame* frame,
                           void* userData) noexcept {
    if (!frame || !userData ||
        frame->hd.type != NGHTTP2_HEADERS ||
        frame->headers.cat != NGHTTP2_HCAT_REQUEST) {
        return 0;
    }

    auto* engine = static_cast<NgHttp2Engine*>(userData);
    if (IHttp2EngineListener* listener = engine->listener()) {
        listener->onStreamBegin(frame->hd.stream_id);
    }
    return 0;
}

int onHeaderCallback(nghttp2_session* /*session*/,
                     const nghttp2_frame* frame,
                     const uint8_t* name,
                     size_t namelen,
                     const uint8_t* value,
                     size_t valuelen,
                     uint8_t /*flags*/,
                     void* userData) noexcept {
    if (!frame || !userData || frame->hd.type != NGHTTP2_HEADERS) {
        return 0;
    }

    auto* engine = static_cast<NgHttp2Engine*>(userData);
    if (IHttp2EngineListener* listener = engine->listener()) {
        const std::string_view headerName(reinterpret_cast<const char*>(name), namelen);
        const std::string_view headerValue(reinterpret_cast<const char*>(value), valuelen);
        listener->onHeader(frame->hd.stream_id, headerName, headerValue);
    }
    return 0;
}

int onDataChunkRecvCallback(nghttp2_session* /*session*/,
                            uint8_t /*flags*/,
                            int32_t streamId,
                            const uint8_t* data,
                            size_t len,
                            void* userData) noexcept {
    if (!userData || (!data && len > 0)) {
        return 0;
    }

    auto* engine = static_cast<NgHttp2Engine*>(userData);
    if (IHttp2EngineListener* listener = engine->listener(); listener && len > 0) {
        listener->onDataChunk(streamId, reinterpret_cast<const std::byte*>(data), len);
    }
    return 0;
}

int onFrameRecvCallback(nghttp2_session* /*session*/,
                        const nghttp2_frame* frame,
                        void* userData) noexcept {
    if (!frame || !userData) {
        return 0;
    }

    auto* engine = static_cast<NgHttp2Engine*>(userData);
    IHttp2EngineListener* listener = engine->listener();
    if (!listener) {
        return 0;
    }

    if (frame->hd.type == NGHTTP2_PING && (frame->hd.flags & NGHTTP2_FLAG_ACK) != 0) {
        std::uint64_t opaquePayload = 0;
        std::memcpy(&opaquePayload, frame->ping.opaque_data, sizeof(opaquePayload));
        listener->onPingAck(opaquePayload);
        return 0;
    }

    if (frame->hd.stream_id > 0 &&
        (frame->hd.type == NGHTTP2_HEADERS || frame->hd.type == NGHTTP2_DATA) &&
        (frame->hd.flags & NGHTTP2_FLAG_END_STREAM) != 0) {
        listener->onRequestComplete(frame->hd.stream_id);
    }

    return 0;
}

int onStreamCloseCallback(nghttp2_session* /*session*/,
                          int32_t streamId,
                          uint32_t errorCode,
                          void* userData) noexcept {
    if (!userData) {
        return 0;
    }

    auto* engine = static_cast<NgHttp2Engine*>(userData);
    engine->releaseStreamBody(streamId);

    if (IHttp2EngineListener* listener = engine->listener()) {
        listener->onStreamClose(streamId, errorCode);
    }
    return 0;
}

nghttp2_ssize onReadBodyCallback(nghttp2_session* /*session*/,
                                 int32_t /*streamId*/,
                                 uint8_t* buf,
                                 size_t length,
                                 uint32_t* dataFlags,
                                 nghttp2_data_source* source,
                                 void* /*userData*/) noexcept {
    if (!source || !source->ptr || !dataFlags) {
        return NGHTTP2_ERR_TEMPORAL_CALLBACK_FAILURE;
    }

    auto* bodyBuffer = static_cast<NgHttp2Engine::StreamBodyBuffer*>(source->ptr);
    const std::size_t remaining = bodyBuffer->data.size() - bodyBuffer->offset;
    const std::size_t toCopy = std::min(length, remaining);

    if (toCopy > 0) {
        std::memcpy(buf, bodyBuffer->data.data() + bodyBuffer->offset, toCopy);
        bodyBuffer->offset += toCopy;
    }

    if (bodyBuffer->offset >= bodyBuffer->data.size()) {
        *dataFlags |= NGHTTP2_DATA_FLAG_EOF;
    }

    return static_cast<nghttp2_ssize>(toCopy);
}

} // namespace

NgHttp2Engine::~NgHttp2Engine() noexcept {
    reset();
}

bool NgHttp2Engine::init(IHttp2EngineListener* listener) noexcept {
    if (!listener) {
        return false;
    }

    reset();

    nghttp2_session_callbacks* callbacks = nullptr;
    if (nghttp2_session_callbacks_new(&callbacks) != 0 || !callbacks) {
        return false;
    }

    nghttp2_session_callbacks_set_on_begin_headers_callback(callbacks, &onBeginHeadersCallback);
    nghttp2_session_callbacks_set_on_header_callback(callbacks, &onHeaderCallback);
    nghttp2_session_callbacks_set_on_data_chunk_recv_callback(callbacks, &onDataChunkRecvCallback);
    nghttp2_session_callbacks_set_on_frame_recv_callback(callbacks, &onFrameRecvCallback);
    nghttp2_session_callbacks_set_on_stream_close_callback(callbacks, &onStreamCloseCallback);

    const int sessionRc = nghttp2_session_server_new(&m_session, callbacks, this);
    nghttp2_session_callbacks_del(callbacks);

    if (sessionRc != 0 || !m_session) {
        m_session = nullptr;
        return false;
    }

    const nghttp2_settings_entry settings[] = {
        {NGHTTP2_SETTINGS_MAX_CONCURRENT_STREAMS, m_maxConcurrentStreams},
        {NGHTTP2_SETTINGS_INITIAL_WINDOW_SIZE, m_initialWindowSize},
    };

    if (nghttp2_submit_settings(m_session, NGHTTP2_FLAG_NONE, settings, std::size(settings)) != 0) {
        reset();
        return false;
    }

    m_listener = listener;
    return true;
}

bool NgHttp2Engine::submitResponse(std::int32_t streamId,
                                   const Http2HeaderField* headers,
                                   std::size_t headerCount,
                                   const std::byte* body,
                                   std::size_t bodySize) noexcept {
    if (!m_session || streamId <= 0 || !headers || headerCount == 0 || (bodySize > 0 && !body)) {
        return false;
    }

    try {
        std::array<nghttp2_nv, kStackHeaderCapacity> stackNvs {};
        std::vector<nghttp2_nv> heapNvs {};
        nghttp2_nv* nvPtr = nullptr;

        if (headerCount <= kStackHeaderCapacity) {
            for (std::size_t i = 0; i < headerCount; ++i) {
                stackNvs[i] = makeNv(headers[i]);
            }
            nvPtr = stackNvs.data();
        } else {
            heapNvs.reserve(headerCount);
            for (std::size_t i = 0; i < headerCount; ++i) {
                heapNvs.push_back(makeNv(headers[i]));
            }
            nvPtr = heapNvs.data();
        }

        std::unique_ptr<StreamBodyBuffer> bodyNode {};
        nghttp2_data_provider2 dataProvider {};
        const nghttp2_data_provider2* dataProviderPtr = nullptr;

        if (bodySize > 0) {
            bodyNode = std::make_unique<StreamBodyBuffer>();
            bodyNode->streamId = streamId;
            bodyNode->data.assign(body, body + bodySize);

            dataProvider.source.ptr = bodyNode.get();
            dataProvider.read_callback = &onReadBodyCallback;
            dataProviderPtr = &dataProvider;
        }

        const int rc = nghttp2_submit_response2(
            m_session, streamId, nvPtr, headerCount, dataProviderPtr);

        if (rc != 0) {
            return false;
        }

        if (bodyNode) {
            releaseStreamBody(streamId);
            StreamBodyBuffer* rawNode = bodyNode.release();
            rawNode->next = m_activeBodies;
            m_activeBodies = rawNode;
        }

        return true;
    } catch (...) {
        return false;
    }
}

bool NgHttp2Engine::submitPing(std::uint64_t opaquePayload) noexcept {
    if (!m_session) {
        return false;
    }

    uint8_t payloadBytes[8] {};
    std::memcpy(payloadBytes, &opaquePayload, sizeof(opaquePayload));
    return nghttp2_submit_ping(m_session, NGHTTP2_FLAG_NONE, payloadBytes) == 0;
}

bool NgHttp2Engine::submitShutdownNotice() noexcept {
    if (!m_session) {
        return false;
    }

    return nghttp2_submit_shutdown_notice(m_session) == 0;
}

bool NgHttp2Engine::submitGoaway(std::uint32_t errorCode) noexcept {
    if (!m_session) {
        return false;
    }

    const int32_t lastProcStreamId = nghttp2_session_get_last_proc_stream_id(m_session);
    return nghttp2_submit_goaway(
               m_session, NGHTTP2_FLAG_NONE, lastProcStreamId, errorCode, nullptr, 0) == 0;
}

bool NgHttp2Engine::submitRstStream(std::int32_t streamId,
                                    std::uint32_t errorCode) noexcept {
    if (!m_session || streamId <= 0) {
        return false;
    }

    releaseStreamBody(streamId);
    return nghttp2_submit_rst_stream(m_session, NGHTTP2_FLAG_NONE, streamId, errorCode) == 0;
}

bool NgHttp2Engine::feedData(const std::byte* data,
                             std::size_t size) noexcept {
    if (!m_session) {
        return false;
    }
    if (size == 0) {
        return true;
    }
    if (!data) {
        return false;
    }

    const nghttp2_ssize consumed = nghttp2_session_mem_recv2(
        m_session, reinterpret_cast<const uint8_t*>(data), size);

    if (consumed < 0) {
        return false;
    }

    return static_cast<std::size_t>(consumed) == size;
}

std::size_t NgHttp2Engine::popOutboundData(const std::byte*& outData) noexcept {
    outData = nullptr;
    if (!m_session) {
        return 0;
    }

    const uint8_t* rawBuffer = nullptr;
    const nghttp2_ssize length = nghttp2_session_mem_send2(m_session, &rawBuffer);
    if (length <= 0 || !rawBuffer) {
        return 0;
    }

    outData = reinterpret_cast<const std::byte*>(rawBuffer);
    return static_cast<std::size_t>(length);
}

bool NgHttp2Engine::isAlive() const noexcept {
    if (!m_session) {
        return false;
    }

    return (nghttp2_session_want_read(m_session) != 0) ||
           (nghttp2_session_want_write(m_session) != 0);
}

void NgHttp2Engine::reset() noexcept {
    if (m_session) {
        nghttp2_session_del(m_session);
        m_session = nullptr;
    }

    while (m_activeBodies) {
        StreamBodyBuffer* next = m_activeBodies->next;
        delete m_activeBodies;
        m_activeBodies = next;
    }

    m_listener = nullptr;
}

void NgHttp2Engine::releaseStreamBody(std::int32_t streamId) noexcept {
    StreamBodyBuffer** curr = &m_activeBodies;
    while (*curr) {
        if ((*curr)->streamId == streamId) {
            StreamBodyBuffer* toDelete = *curr;
            *curr = toDelete->next;
            delete toDelete;
            return;
        }
        curr = &((*curr)->next);
    }
}

} // namespace http2::server
