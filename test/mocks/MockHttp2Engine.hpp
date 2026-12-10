#ifndef HTTP2_SERVER_MOCK_HTTP2_ENGINE_HPP_
#define HTTP2_SERVER_MOCK_HTTP2_ENGINE_HPP_

#include "nghttp2/IHttp2Engine.hpp"

#include <gmock/gmock.h>

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace http2::server {

/**
 * @file MockHttp2Engine.hpp
 * @brief GoogleMock implementations for server-side IHttp2Engine and IHttp2EngineListener.
 */

class MockHttp2EngineListener : public IHttp2EngineListener {
public:
    ~MockHttp2EngineListener() override = default;

    MOCK_METHOD(void,
                onStreamBegin,
                (std::int32_t streamId),
                (noexcept, override));

    MOCK_METHOD(void,
                onHeader,
                (std::int32_t streamId, std::string_view name, std::string_view value),
                (noexcept, override));

    MOCK_METHOD(void,
                onDataChunk,
                (std::int32_t streamId, const std::byte* data, std::size_t size),
                (noexcept, override));

    MOCK_METHOD(void,
                onRequestComplete,
                (std::int32_t streamId),
                (noexcept, override));

    MOCK_METHOD(void,
                onStreamClose,
                (std::int32_t streamId, std::uint32_t errorCode),
                (noexcept, override));

    MOCK_METHOD(void,
                onPingAck,
                (std::uint64_t opaquePayload),
                (noexcept, override));
};

class MockHttp2Engine : public IHttp2Engine {
public:
    ~MockHttp2Engine() override = default;

    MOCK_METHOD(bool,
                init,
                (IHttp2EngineListener* listener),
                (noexcept, override));

    MOCK_METHOD(bool,
                submitResponse,
                (std::int32_t streamId,
                 const Http2HeaderField* headers,
                 std::size_t headerCount,
                 const std::byte* body,
                 std::size_t bodySize),
                (noexcept, override));

    MOCK_METHOD(bool,
                submitPing,
                (std::uint64_t opaquePayload),
                (noexcept, override));

    MOCK_METHOD(bool,
                submitShutdownNotice,
                (),
                (noexcept, override));

    MOCK_METHOD(bool,
                submitGoaway,
                (std::uint32_t errorCode),
                (noexcept, override));

    MOCK_METHOD(bool,
                submitRstStream,
                (std::int32_t streamId, std::uint32_t errorCode),
                (noexcept, override));

    MOCK_METHOD(bool,
                feedData,
                (const std::byte* data, std::size_t size),
                (noexcept, override));

    MOCK_METHOD(std::size_t,
                popOutboundData,
                (const std::byte*& outData),
                (noexcept, override));

    MOCK_METHOD(bool,
                isAlive,
                (),
                (const, noexcept, override));
};

} // namespace http2::server

#endif // HTTP2_SERVER_MOCK_HTTP2_ENGINE_HPP_
