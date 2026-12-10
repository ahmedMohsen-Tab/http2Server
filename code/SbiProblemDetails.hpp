#ifndef HTTP2_SERVER_SBI_PROBLEM_DETAILS_HPP_
#define HTTP2_SERVER_SBI_PROBLEM_DETAILS_HPP_

#include <cstddef>
#include <cstring>
#include <string_view>
#include <vector>

namespace http2::server {

/**
 * @file SbiProblemDetails.hpp
 * @brief 3GPP TS 29.500 / TS 29.571 SBI header constants and RFC 7807 ProblemDetails JSON builder.
 */

namespace SbiHeaders {
inline constexpr std::string_view kMaxRspTime = "3gpp-sbi-max-rsp-time";
inline constexpr std::string_view kMessagePriority = "3gpp-sbi-message-priority";
inline constexpr std::string_view kSenderTimestamp = "3gpp-sbi-sender-timestamp";
inline constexpr std::string_view kTargetApiRoot = "3gpp-sbi-target-apiroot";
inline constexpr std::string_view kCallback = "3gpp-sbi-callback";
inline constexpr std::string_view kProblemJsonMediaType = "application/problem+json";
} // namespace SbiHeaders

/**
 * @brief Constant ProblemDetails bodies for the errors the server sends itself.
 *
 * Byte-identical to what @ref SbiProblemDetails::serializeTo writes for the same fields (a unit test
 * checks this), but sent with @c Http2Response::setProblemDetailsStatic: no encoding, no allocation.
 */
namespace SbiErrorBodies {
inline constexpr std::string_view kPayloadTooLarge =
    R"({"status":413,"title":"Payload Too Large",)"
    R"("detail":"Request payload exceeds maximum configured SBI body size","cause":"PAYLOAD_TOO_LARGE"})";
inline constexpr std::string_view kCongestion =
    R"({"status":503,"title":"Service Unavailable",)"
    R"("detail":"5G NF is experiencing overload; retry on alternate NF instance","cause":"CONGESTION"})";
inline constexpr std::string_view kTimedOutRequest =
    R"({"status":504,"title":"Gateway Timeout",)"
    R"("detail":"5G NF did not produce a response within the maximum response time","cause":"TIMED_OUT_REQUEST"})";
} // namespace SbiErrorBodies

/**
 * @struct SbiProblemDetails
 * @brief Standard 3GPP TS 29.571 / RFC 7807 ProblemDetails payload descriptor for 5G SBI errors.
 */
struct SbiProblemDetails {
    int status {500};              ///< HTTP status code (e.g. 400, 404, 413, 429, 500, 503).
    std::string_view title {};     ///< Short human-readable summary (e.g. "Service Unavailable").
    std::string_view detail {};    ///< Detailed diagnostic explanation for this occurrence.
    std::string_view cause {};     ///< 3GPP machine-readable cause (e.g. "CONGESTION", "SYSTEM_FAILURE").
    std::string_view instance {};  ///< Optional URI reference identifying the specific occurrence.

    /**
     * @brief Serializes this @c SbiProblemDetails as escaped JSON into @p outBuffer without heap temporaries.
     */
    bool serializeTo(std::vector<std::byte>& outBuffer) const noexcept {
        try {
            outBuffer.clear();
            auto appendRaw = [&](std::string_view s) {
                if (!s.empty()) {
                    const std::size_t oldSize = outBuffer.size();
                    outBuffer.resize(oldSize + s.size());
                    std::memcpy(outBuffer.data() + oldSize, s.data(), s.size());
                }
            };

            auto appendEscaped = [&](std::string_view s) {
                for (const char ch : s) {
                    switch (ch) {
                        case '"':  appendRaw("\\\""); break;
                        case '\\': appendRaw("\\\\"); break;
                        case '\n': appendRaw("\\n");  break;
                        case '\r': appendRaw("\\r");  break;
                        case '\t': appendRaw("\\t");  break;
                        default:
                            outBuffer.push_back(static_cast<std::byte>(ch));
                            break;
                    }
                }
            };

            const int clampedStatus = (status >= 100 && status <= 999) ? status : 500;
            const char statusDigits[3] {
                static_cast<char>('0' + ((clampedStatus / 100) % 10)),
                static_cast<char>('0' + ((clampedStatus / 10) % 10)),
                static_cast<char>('0' + (clampedStatus % 10))
            };

            appendRaw("{\"status\":");
            appendRaw(std::string_view(statusDigits, 3));

            if (!title.empty()) {
                appendRaw(",\"title\":\"");
                appendEscaped(title);
                appendRaw("\"");
            }
            if (!detail.empty()) {
                appendRaw(",\"detail\":\"");
                appendEscaped(detail);
                appendRaw("\"");
            }
            if (!cause.empty()) {
                appendRaw(",\"cause\":\"");
                appendEscaped(cause);
                appendRaw("\"");
            }
            if (!instance.empty()) {
                appendRaw(",\"instance\":\"");
                appendEscaped(instance);
                appendRaw("\"");
            }

            appendRaw("}");
            return true;
        } catch (...) {
            return false;
        }
    }
};

} // namespace http2::server

#endif // HTTP2_SERVER_SBI_PROBLEM_DETAILS_HPP_
