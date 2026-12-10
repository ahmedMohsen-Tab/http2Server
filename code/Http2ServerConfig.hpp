#ifndef HTTP2_SERVER_CONFIG_HPP_
#define HTTP2_SERVER_CONFIG_HPP_

#include "tcpConnection/TcpServerConfig.hpp"

#include <cstddef>
#include <cstdint>

namespace http2::server {

/**
 * @file Http2ServerConfig.hpp
 * @brief Configuration parameters for the 5G Core Ultra-Low-Latency Http2Server.
 */

/**
 * @struct Http2ServerConfig
 * @brief Aggregates TCP/epoll tuning, HTTP/2 SETTINGS, 5G SBI overload/payload protection,
 *        lock-free async queue sizing, and periodic HTTP/2 PING parameters.
 */
struct Http2ServerConfig {
    /**
     * @brief Underlying TCP listener, multi-core (@c SO_REUSEPORT), CPU pinning, and ULL socket tuning.
     */
    TcpServerConfig tcpConfig {};

    /**
     * @brief HTTP/2 @c SETTINGS_MAX_CONCURRENT_STREAMS advertised per peer connection (`<= 256`).
     */
    std::uint32_t maxConcurrentStreamsPerConn {100};

    /**
     * @brief HTTP/2 @c SETTINGS_INITIAL_WINDOW_SIZE in bytes per stream.
     */
    std::uint32_t initialWindowSizeBytes {65535};

    /**
     * @brief Initial pre-reserved header arena bytes per stream slot in @c StreamManager.
     */
    std::size_t streamHeaderReserveBytes {1024};

    /**
     * @brief Initial pre-reserved request body bytes per stream slot in @c StreamManager.
     */
    std::size_t streamBodyReserveBytes {4096};

    /**
     * @brief Maximum allowed request payload bytes per stream (`0` disables limit).
     * @details Requests exceeding this size receive @c 413 @c application/problem+json (@c PAYLOAD_TOO_LARGE).
     */
    std::size_t maxRequestBodyBytes {1 << 20};

    /**
     * @brief Optional global cap on total open in-flight streams across all connections (`0` = unlimited).
     * @details When reached, new lower-priority requests receive @c 503 @c application/problem+json (@c CONGESTION).
     */
    std::size_t maxTotalInFlightStreams {0};

    /**
     * @brief 3GPP @c 3gpp-sbi-message-priority threshold (`0..31`) exempt from soft @c 503 overload shedding.
     * @details In 3GPP TS 29.500, numerically lower values represent higher priority (e.g. `0..8` critical).
     *          Set to `-1` (default) so no priority bypasses @ref maxTotalInFlightStreams.
     */
    int priorityBypassThreshold {-1};

    /**
     * @brief Capacity (rounded up to power of two) of the lock-free MPSC queue for @c submitResponseAsync.
     */
    std::size_t asyncResponseQueueSize {1024};

    /**
     * @brief Deadline in milliseconds for a deferred response when the request has no
     *        @c 3gpp-sbi-max-rsp-time header (must be `> 0`).
     * @details When the deadline passes without a @c submitResponseAsync reply, the server answers
     *          @c 504 @c TIMED_OUT_REQUEST and drops any later reply for that stream.
     */
    std::uint32_t deferredResponseTimeoutMs {5000};

    /**
     * @brief Idle interval in milliseconds before sending an HTTP/2 @c PING frame (`0` = disabled).
     */
    std::uint32_t pingIntervalMs {0};

    /**
     * @brief Timeout in milliseconds waiting for a peer's @c PING @c ACK before closing the connection.
     */
    std::uint32_t pingTimeoutMs {15000};

    /**
     * @brief Validates configuration parameters.
     */
    [[nodiscard]] bool isValid() const noexcept {
        if (!tcpConfig.isValid() || maxConcurrentStreamsPerConn == 0 ||
            maxConcurrentStreamsPerConn > 256U || initialWindowSizeBytes == 0 ||
            asyncResponseQueueSize < 2U || deferredResponseTimeoutMs == 0) {
            return false;
        }
        if (pingIntervalMs > 0 && pingTimeoutMs == 0) {
            return false;
        }
        return true;
    }
};

} // namespace http2::server

#endif // HTTP2_SERVER_CONFIG_HPP_
