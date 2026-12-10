#ifndef HTTP2_SERVER_HTTP2_RESPONSE_HPP_
#define HTTP2_SERVER_HTTP2_RESPONSE_HPP_

#include "SbiProblemDetails.hpp"
#include "nghttp2/IHttp2Engine.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>
#include <vector>

namespace http2::server {

/**
 * @file Http2Response.hpp
 * @brief Reusable, pre-reservable outbound HTTP/2 & 5G SBI response builder.
 */

/**
 * @class Http2Response
 * @brief Outbound HTTP/2 response descriptor supporting both inline synchronous replies,
 *        deferred asynchronous NF replies (@ref defer), and 3GPP @ref SbiProblemDetails.
 */
class Http2Response {
public:
    /**
     * @brief Maximum number of custom (non-pseudo) response headers per response.
     */
    static constexpr std::size_t kMaxCustomHeaders = 28;

    int statusCode {200}; ///< HTTP response status code (e.g. 200, 201, 204, 404, 503).

    /**
     * @brief Pre-allocates backing storage for response headers and body.
     */
    void reserve(std::size_t headerArenaBytes, std::size_t bodyBytes) {
        m_headerArena.reserve(headerArenaBytes);
        m_body.reserve(bodyBytes);
    }

    /**
     * @brief Resets the response back to @c 200 OK inline mode while retaining buffer capacities.
     */
    void reset() noexcept {
        statusCode = 200;
        m_deferred = false;
        m_headerCount = 0;
        m_headerArena.clear();
        m_body.clear();
        m_staticBody = nullptr;
        m_staticBodySize = 0;
    }

    /**
     * @brief Marks this request to be answered asynchronously via @c Http2Server::submitResponseAsync.
     *
     * When called inside @c RequestCallback, @c Http2Server keeps the stream open without sending
     * an immediate response so an NF worker/state-machine can reply after downstream SBI/PFCP calls.
     */
    void defer() noexcept {
        m_deferred = true;
    }

    /**
     * @brief Queries whether the handler marked this response for deferred async completion.
     */
    [[nodiscard]] bool isDeferred() const noexcept {
        return m_deferred;
    }

    /**
     * @brief Appends a lowercase HTTP response header field (e.g. "content-type", "location").
     */
    [[nodiscard]] bool addHeader(std::string_view name, std::string_view value) noexcept {
        if (m_headerCount >= kMaxCustomHeaders) [[unlikely]] {
            return false;
        }

        try {
            const auto nameOffset = static_cast<std::uint32_t>(m_headerArena.size());
            if (!name.empty()) {
                m_headerArena.resize(nameOffset + name.size());
                std::memcpy(m_headerArena.data() + nameOffset, name.data(), name.size());
            }

            const auto valueOffset = static_cast<std::uint32_t>(m_headerArena.size());
            if (!value.empty()) {
                m_headerArena.resize(valueOffset + value.size());
                std::memcpy(m_headerArena.data() + valueOffset, value.data(), value.size());
            }

            m_headers[m_headerCount++] = HeaderPairSlice {
                nameOffset,
                static_cast<std::uint16_t>(name.size()),
                valueOffset,
                static_cast<std::uint16_t>(value.size())
            };
            return true;
        } catch (...) {
            return false;
        }
    }

    /**
     * @brief Copies a string/JSON payload into the pre-reserved response body buffer.
     */
    bool setBody(std::string_view payload) noexcept {
        return setBody(reinterpret_cast<const std::byte*>(payload.data()), payload.size());
    }

    /**
     * @brief Copies raw bytes into the pre-reserved response body buffer.
     */
    bool setBody(const std::byte* data, std::size_t size) noexcept {
        m_staticBody = nullptr;
        m_staticBodySize = 0;
        m_body.clear();

        if (!data || size == 0) {
            return true;
        }

        try {
            m_body.resize(size);
            std::memcpy(m_body.data(), data, size);
            return true;
        } catch (...) {
            return false;
        }
    }

    /**
     * @brief References a static/immortal string literal without copying into @c m_body.
     * @warning Only use for static storage duration literals; async responses copy safely via @ref copyFrom.
     */
    void setBodyStatic(std::string_view staticPayload) noexcept {
        m_body.clear();
        m_staticBody = reinterpret_cast<const std::byte*>(staticPayload.data());
        m_staticBodySize = staticPayload.size();
    }

    /**
     * @brief Formats a 3GPP TS 29.571 / RFC 7807 @c application/problem+json error response.
     */
    bool setProblemDetails(const SbiProblemDetails& problem) noexcept {
        reset();
        statusCode = problem.status;
        if (!addHeader("content-type", SbiHeaders::kProblemJsonMediaType)) {
            return false;
        }
        return problem.serializeTo(m_body);
    }

    /**
     * @brief Convenience helper formatting a 3GPP @c ProblemDetails error response.
     */
    /**
     * @brief Sets a ProblemDetails response whose JSON body is a constant, without copying or encoding it.
     * @param constantJson JSON that outlives the response, e.g. one of @ref SbiErrorBodies.
     * @return @c false if the content-type header does not fit.
     */
    bool setProblemDetailsStatic(int status, std::string_view constantJson) noexcept {
        reset();
        statusCode = status;
        if (!addHeader("content-type", SbiHeaders::kProblemJsonMediaType)) {
            return false;
        }
        setBodyStatic(constantJson);
        return true;
    }

    bool setProblemDetails(int status,
                           std::string_view cause,
                           std::string_view title = {},
                           std::string_view detail = {}) noexcept {
        return setProblemDetails(SbiProblemDetails {status, title, detail, cause, {}});
    }

    /**
     * @brief Deep-copies @p source into this pre-reserved response (used by the lock-free async ring).
     */
    bool copyFrom(const Http2Response& source) noexcept {
        reset();
        statusCode = source.statusCode;

        for (std::size_t i = 0; i < source.headerCount(); ++i) {
            const Http2HeaderField hdr = source.headerAt(i);
            if (!addHeader(hdr.name, hdr.value)) {
                return false;
            }
        }

        return setBody(source.bodyData(), source.bodySize());
    }

    [[nodiscard]] std::size_t headerCount() const noexcept {
        return m_headerCount;
    }

    [[nodiscard]] Http2HeaderField headerAt(std::size_t index) const noexcept {
        if (index >= m_headerCount) [[unlikely]] {
            return Http2HeaderField {};
        }
        const HeaderPairSlice& slice = m_headers[index];
        return Http2HeaderField {
            std::string_view(m_headerArena.data() + slice.nameOffset, slice.nameLen),
            std::string_view(m_headerArena.data() + slice.valueOffset, slice.valueLen)
        };
    }

    [[nodiscard]] std::string_view findHeader(std::string_view name) const noexcept {
        for (std::size_t i = 0; i < m_headerCount; ++i) {
            const Http2HeaderField hdr = headerAt(i);
            if (hdr.name == name) {
                return hdr.value;
            }
        }
        return {};
    }

    [[nodiscard]] const std::byte* bodyData() const noexcept {
        return m_staticBody ? m_staticBody : m_body.data();
    }

    [[nodiscard]] std::size_t bodySize() const noexcept {
        return m_staticBody ? m_staticBodySize : m_body.size();
    }

    [[nodiscard]] std::string_view bodyAsStringView() const noexcept {
        return std::string_view(reinterpret_cast<const char*>(bodyData()), bodySize());
    }

private:
    struct HeaderPairSlice {
        std::uint32_t nameOffset {0};
        std::uint16_t nameLen {0};
        std::uint32_t valueOffset {0};
        std::uint16_t valueLen {0};
    };

    bool m_deferred {false};
    std::array<HeaderPairSlice, kMaxCustomHeaders> m_headers {};
    std::size_t m_headerCount {0};
    std::vector<char> m_headerArena {};
    std::vector<std::byte> m_body {};
    const std::byte* m_staticBody {nullptr};
    std::size_t m_staticBodySize {0};
};

} // namespace http2::server

#endif // HTTP2_SERVER_HTTP2_RESPONSE_HPP_
