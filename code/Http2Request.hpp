#ifndef HTTP2_SERVER_HTTP2_REQUEST_HPP_
#define HTTP2_SERVER_HTTP2_REQUEST_HPP_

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
 * @file Http2Request.hpp
 * @brief Pre-reservable decoded HTTP/2 & 5G SBI request container populated by StreamManager.
 */

/**
 * @class Http2Request
 * @brief Represents a decoded client-initiated HTTP/2 request for a completed stream.
 *
 * Carries both `(connectionId, streamId)` for lock-free deferred async responses and zero-allocation
 * accessors for 3GPP TS 29.500 Service-Based Interface (`3gpp-sbi-*`) headers.
 */
class Http2Request {
public:
    /**
     * @brief Maximum number of non-pseudo request headers recorded per stream.
     */
    static constexpr std::size_t kMaxHeaders = 64;

    std::int32_t connectionId {-1}; ///< Generation-tagged client connection ID (for async responses).
    std::int32_t streamId {-1};     ///< Client-initiated odd HTTP/2 stream identifier.

    /**
     * @brief Pre-allocates backing storage for headers and body on the cold initialization path.
     */
    void reserve(std::size_t headerArenaBytes, std::size_t bodyBytes) {
        m_headerArena.reserve(headerArenaBytes);
        m_body.reserve(bodyBytes);
    }

    /**
     * @brief Resets all request fields for stream slot reuse while preserving allocated capacities.
     */
    void reset(std::int32_t newStreamId = -1, std::int32_t newConnectionId = -1) noexcept {
        connectionId = newConnectionId;
        streamId = newStreamId;
        m_method = {};
        m_path = {};
        m_scheme = {};
        m_authority = {};
        m_headerCount = 0;
        m_headerArena.clear();
        m_body.clear();
    }

    bool setMethod(std::string_view value) noexcept {
        return storeArenaSlice(value, m_method);
    }

    bool setPath(std::string_view value) noexcept {
        return storeArenaSlice(value, m_path);
    }

    bool setScheme(std::string_view value) noexcept {
        return storeArenaSlice(value, m_scheme);
    }

    bool setAuthority(std::string_view value) noexcept {
        return storeArenaSlice(value, m_authority);
    }

    [[nodiscard]] std::string_view method() const noexcept {
        return viewSlice(m_method);
    }

    [[nodiscard]] std::string_view path() const noexcept {
        return viewSlice(m_path);
    }

    [[nodiscard]] std::string_view scheme() const noexcept {
        return viewSlice(m_scheme);
    }

    [[nodiscard]] std::string_view authority() const noexcept {
        return viewSlice(m_authority);
    }

    bool appendHeader(std::string_view name, std::string_view value) noexcept {
        if (m_headerCount >= kMaxHeaders) [[unlikely]] {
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

    bool appendBody(const std::byte* data, std::size_t size) noexcept {
        if (!data || size == 0) {
            return true;
        }

        try {
            const std::size_t oldSize = m_body.size();
            m_body.resize(oldSize + size);
            std::memcpy(m_body.data() + oldSize, data, size);
            return true;
        } catch (...) {
            return false;
        }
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

    /**
     * @brief Parses @c 3gpp-sbi-max-rsp-time in milliseconds (3GPP TS 29.500), or @c 0 if absent/invalid.
     */
    [[nodiscard]] std::uint32_t sbiMaxRspTimeMs() const noexcept {
        const std::string_view raw = findHeader(SbiHeaders::kMaxRspTime);
        if (raw.empty()) {
            return 0U;
        }
        std::uint64_t parsed = 0;
        for (const char ch : raw) {
            if (ch < '0' || ch > '9') {
                return 0U;
            }
            parsed = (parsed * 10U) + static_cast<std::uint64_t>(ch - '0');
            if (parsed > 0xFFFFFFFFULL) {
                return 0xFFFFFFFFU;
            }
        }
        return static_cast<std::uint32_t>(parsed);
    }

    /**
     * @brief Parses @c 3gpp-sbi-message-priority in `[0, 31]` (lower = higher priority), or `-1` if absent/invalid.
     */
    [[nodiscard]] int sbiMessagePriority() const noexcept {
        const std::string_view raw = findHeader(SbiHeaders::kMessagePriority);
        if (raw.empty() || raw.size() > 2U) {
            return -1;
        }
        int val = 0;
        for (const char ch : raw) {
            if (ch < '0' || ch > '9') {
                return -1;
            }
            val = (val * 10) + (ch - '0');
        }
        return (val >= 0 && val <= 31) ? val : -1;
    }

    /**
     * @brief Returns @c 3gpp-sbi-sender-timestamp header value view, if present.
     */
    [[nodiscard]] std::string_view sbiSenderTimestamp() const noexcept {
        return findHeader(SbiHeaders::kSenderTimestamp);
    }

    /**
     * @brief Returns @c 3gpp-sbi-target-apiroot header value view (used in indirect SCP routing).
     */
    [[nodiscard]] std::string_view sbiTargetApiRoot() const noexcept {
        return findHeader(SbiHeaders::kTargetApiRoot);
    }

    /**
     * @brief Returns @c 3gpp-sbi-callback header value view (used in SBI notification callbacks).
     */
    [[nodiscard]] std::string_view sbiCallbackName() const noexcept {
        return findHeader(SbiHeaders::kCallback);
    }

    /**
     * @brief Returns @c authorization header value view (e.g. OAuth2 Bearer token per 3GPP TS 33.501).
     */
    [[nodiscard]] std::string_view authorization() const noexcept {
        return findHeader("authorization");
    }

    [[nodiscard]] const std::byte* bodyData() const noexcept {
        return m_body.data();
    }

    [[nodiscard]] std::size_t bodySize() const noexcept {
        return m_body.size();
    }

    [[nodiscard]] std::string_view bodyAsStringView() const noexcept {
        return std::string_view(reinterpret_cast<const char*>(m_body.data()), m_body.size());
    }

private:
    struct ValueSlice {
        std::uint32_t offset {0};
        std::uint16_t len {0};
    };

    struct HeaderPairSlice {
        std::uint32_t nameOffset {0};
        std::uint16_t nameLen {0};
        std::uint32_t valueOffset {0};
        std::uint16_t valueLen {0};
    };

    bool storeArenaSlice(std::string_view value, ValueSlice& outSlice) noexcept {
        try {
            const auto offset = static_cast<std::uint32_t>(m_headerArena.size());
            if (!value.empty()) {
                m_headerArena.resize(offset + value.size());
                std::memcpy(m_headerArena.data() + offset, value.data(), value.size());
            }
            outSlice = ValueSlice {offset, static_cast<std::uint16_t>(value.size())};
            return true;
        } catch (...) {
            return false;
        }
    }

    [[nodiscard]] std::string_view viewSlice(const ValueSlice& slice) const noexcept {
        if (slice.len == 0) {
            return {};
        }
        return std::string_view(m_headerArena.data() + slice.offset, slice.len);
    }

    ValueSlice m_method {};
    ValueSlice m_path {};
    ValueSlice m_scheme {};
    ValueSlice m_authority {};

    std::array<HeaderPairSlice, kMaxHeaders> m_headers {};
    std::size_t m_headerCount {0};
    std::vector<char> m_headerArena {};
    std::vector<std::byte> m_body {};
};

} // namespace http2::server

#endif // HTTP2_SERVER_HTTP2_REQUEST_HPP_
