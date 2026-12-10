#ifndef HTTP2_SERVER_MOCK_HTTP2_SERVER_HPP_
#define HTTP2_SERVER_MOCK_HTTP2_SERVER_HPP_

#include "IHttp2Server.hpp"

#include <gmock/gmock.h>

#include <cstddef>
#include <cstdint>

namespace http2::server {

/**
 * @file MockHttp2Server.hpp
 * @brief GoogleMock test double for 5G Core IHttp2Server.
 */

class MockHttp2Server : public IHttp2Server {
public:
    ~MockHttp2Server() override = default;

    MOCK_METHOD(bool,
                start,
                (RequestCallback callback, void* userContext),
                (noexcept, override));

    MOCK_METHOD(bool,
                submitResponseAsync,
                (std::int32_t connectionId,
                 std::int32_t streamId,
                 const Http2Response& response),
                (noexcept, override));

    MOCK_METHOD(void, initiateDrain, (), (noexcept, override));

    MOCK_METHOD(bool, drainAndStop, (std::uint32_t timeoutMs), (noexcept, override));

    MOCK_METHOD(bool, isRunning, (), (const, noexcept, override));

    MOCK_METHOD(std::size_t, activeConnections, (), (const, noexcept, override));

    MOCK_METHOD(std::size_t, activeStreams, (), (const, noexcept, override));

    MOCK_METHOD(bool, stop, (), (noexcept, override));
};

} // namespace http2::server

#endif // HTTP2_SERVER_MOCK_HTTP2_SERVER_HPP_
