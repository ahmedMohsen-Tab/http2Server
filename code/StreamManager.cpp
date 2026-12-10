/**
 * @file StreamManager.cpp
 * @brief Implementation of the O(1) server-side HTTP/2 StreamManager class.
 */

#include "StreamManager.hpp"

#include <algorithm>

namespace {

[[nodiscard]] constexpr std::size_t slotIndexFor(std::int32_t streamId) noexcept {
    return static_cast<std::size_t>(streamId >> 1) & (StreamManager::kMaxSlots - 1U);
}

} // namespace

bool StreamManager::init(RequestCallback callback,
                         void* userContext,
                         std::size_t headerReserveBytes,
                         std::size_t bodyReserveBytes) noexcept {
    try {
        m_callback = callback;
        m_userContext = userContext;

        m_scratchResponse.reserve(kInitialHeaderReserveBytes * 4U, kInitialResponseBodyReserveBytes);
        m_scratchResponse.reset();

        for (StreamSlot& slot : m_slots) {
            slot.activeStreamId = -1;
            slot.dispatched = false;
            slot.payloadTooLarge = false;
            slot.receivedBodyBytes = 0;
            slot.request.reserve(headerReserveBytes, bodyReserveBytes);
            slot.request.reset(-1, -1);
        }

        m_replyDeadlineMs.fill(0);
        m_activeCount = 0;
        m_maxProbeDistance = 0;
        return true;
    } catch (...) {
        return false;
    }
}

void StreamManager::onStreamBegin(std::int32_t streamId) noexcept {
    if (streamId <= 0 || (streamId & 1) == 0) [[unlikely]] {
        return;
    }

    // Linear probing: start at the stream's home slot and take the first free slot.
    // A free slot always exists: nghttp2 refuses a new stream with REFUSED_STREAM before
    // calling onStreamBegin() once maxConcurrentStreamsPerConn (<= kMaxSlots) are open.
    const std::size_t home = slotIndexFor(streamId);
    for (std::size_t distance = 0; distance < kMaxSlots; ++distance) {
        StreamSlot& slot = m_slots[(home + distance) & (kMaxSlots - 1U)];
        if (slot.activeStreamId != -1) {
            continue;
        }

        slot.activeStreamId = streamId;
        slot.dispatched = false;
        slot.payloadTooLarge = false;
        slot.receivedBodyBytes = 0;
        slot.request.reset(streamId, m_connectionId);
        m_replyDeadlineMs[(home + distance) & (kMaxSlots - 1U)] = 0;
        ++m_activeCount;
        m_maxProbeDistance = std::max(m_maxProbeDistance, distance);
        return;
    }
}

void StreamManager::onHeader(std::int32_t streamId,
                             std::string_view name,
                             std::string_view value) noexcept {
    StreamSlot* slot = findActiveSlot(streamId);
    if (!slot || slot->dispatched) [[unlikely]] {
        return;
    }

    if (!name.empty() && name[0] == ':') {
        if (name == ":method") {
            (void)slot->request.setMethod(value);
        } else if (name == ":path") {
            (void)slot->request.setPath(value);
        } else if (name == ":scheme") {
            (void)slot->request.setScheme(value);
        } else if (name == ":authority") {
            (void)slot->request.setAuthority(value);
        }
        return;
    }

    (void)slot->request.appendHeader(name, value);
}

void StreamManager::onDataChunk(std::int32_t streamId,
                                const std::byte* data,
                                std::size_t size) noexcept {
    StreamSlot* slot = findActiveSlot(streamId);
    if (!slot || slot->dispatched) [[unlikely]] {
        return;
    }

    slot->receivedBodyBytes += size;
    if (m_maxBodyBytes > 0 && slot->receivedBodyBytes > m_maxBodyBytes) [[unlikely]] {
        slot->payloadTooLarge = true;
        return;
    }

    if (!slot->request.appendBody(data, size)) [[unlikely]] {
        slot->payloadTooLarge = true;
    }
}

void StreamManager::onRequestComplete(std::int32_t streamId) noexcept {
    StreamSlot* slot = findActiveSlot(streamId);
    if (!slot || slot->dispatched) [[unlikely]] {
        return;
    }

    slot->dispatched = true;

    if (slot->payloadTooLarge) [[unlikely]] {
        if (m_rejectCallback) {
            (void)m_scratchResponse.setProblemDetails(
                413,
                "PAYLOAD_TOO_LARGE",
                "Payload Too Large",
                "Request payload exceeds maximum configured SBI body size");
            m_rejectCallback(m_userContext, streamId, m_scratchResponse);
        }
        return;
    }

    if (m_callback) [[likely]] {
        m_scratchResponse.reset();
        m_callback(m_userContext, slot->request, m_scratchResponse);
    }
}

void StreamManager::onStreamClose(std::int32_t streamId,
                                  std::uint32_t /*errorCode*/) noexcept {
    const std::size_t idx = findSlotIndex(streamId);
    if (idx == kNoSlot) [[unlikely]] {
        return;
    }

    StreamSlot* slot = &m_slots[idx];
    m_replyDeadlineMs[idx] = 0;
    slot->activeStreamId = -1;
    slot->dispatched = false;
    slot->payloadTooLarge = false;
    slot->receivedBodyBytes = 0;
    if (m_activeCount > 0) [[likely]] {
        --m_activeCount;
    }
    if (m_activeCount == 0) {
        m_maxProbeDistance = 0;   // connection idle: lookups go back to checking one slot
    }
}

void StreamManager::onPingAck(std::uint64_t opaquePayload) noexcept {
    if (m_pingAckCallback) {
        m_pingAckCallback(m_userContext, opaquePayload);
    }
}

bool StreamManager::isStreamOpen(std::int32_t streamId) const noexcept {
    return findActiveSlot(streamId) != nullptr;
}

bool StreamManager::shouldAbortOversizedStream(std::int32_t streamId) const noexcept {
    if (m_maxBodyBytes == 0) {
        return false;
    }
    const StreamSlot* slot = findActiveSlot(streamId);
    return slot && slot->payloadTooLarge && (slot->receivedBodyBytes > (m_maxBodyBytes * 2U));
}

void StreamManager::clear() noexcept {
    for (StreamSlot& slot : m_slots) {
        slot.activeStreamId = -1;
        slot.dispatched = false;
        slot.payloadTooLarge = false;
        slot.receivedBodyBytes = 0;
        slot.request.reset(-1, -1);
    }
    m_scratchResponse.reset();
    m_replyDeadlineMs.fill(0);
    m_activeCount = 0;
    m_maxProbeDistance = 0;
}

bool StreamManager::markDeferred(std::int32_t streamId, std::uint64_t deadlineMs) noexcept {
    const std::size_t idx = findSlotIndex(streamId);
    if (idx == kNoSlot || deadlineMs == 0) [[unlikely]] {
        return false;
    }
    m_replyDeadlineMs[idx] = deadlineMs;
    return true;
}

bool StreamManager::claimDeferredReply(std::int32_t streamId) noexcept {
    const std::size_t idx = findSlotIndex(streamId);
    if (idx == kNoSlot || m_replyDeadlineMs[idx] == 0) {
        return false;
    }
    m_replyDeadlineMs[idx] = 0;
    return true;
}

std::size_t StreamManager::takeExpiredDeferred(std::uint64_t nowMs,
                                               std::int32_t* out,
                                               std::size_t capacity) noexcept {
    if (!out || m_activeCount == 0) {
        return 0;
    }

    std::size_t count = 0;
    for (std::size_t idx = 0; idx < kMaxSlots && count < capacity; ++idx) {
        // Strictly after the deadline: millisecond timestamps are truncated, so "<=" could expire
        // a stream up to 1 ms before its full timeout has passed.
        const std::uint64_t deadline = m_replyDeadlineMs[idx];
        if (deadline != 0 && deadline < nowMs) {
            m_replyDeadlineMs[idx] = 0;
            out[count++] = m_slots[idx].activeStreamId;
        }
    }
    return count;
}

std::size_t StreamManager::findSlotIndex(std::int32_t streamId) const noexcept {
    if (streamId <= 0 || (streamId & 1) == 0) [[unlikely]] {
        return kNoSlot;
    }

    // Do not stop at an empty slot: a stream between this one and its home slot may have closed.
    const std::size_t home = slotIndexFor(streamId);
    for (std::size_t distance = 0; distance <= m_maxProbeDistance; ++distance) {
        const std::size_t idx = (home + distance) & (kMaxSlots - 1U);
        if (m_slots[idx].activeStreamId == streamId) {
            return idx;
        }
    }
    return kNoSlot;
}

StreamManager::StreamSlot* StreamManager::findActiveSlot(std::int32_t streamId) noexcept {
    const std::size_t idx = findSlotIndex(streamId);
    return (idx == kNoSlot) ? nullptr : &m_slots[idx];
}

const StreamManager::StreamSlot* StreamManager::findActiveSlot(std::int32_t streamId) const noexcept {
    const std::size_t idx = findSlotIndex(streamId);
    return (idx == kNoSlot) ? nullptr : &m_slots[idx];
}
