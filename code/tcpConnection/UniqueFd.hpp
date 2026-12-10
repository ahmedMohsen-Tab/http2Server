#ifndef HTTP2_SERVER_UNIQUE_FD_HPP_
#define HTTP2_SERVER_UNIQUE_FD_HPP_

#include <unistd.h>

#include <utility>

namespace http2::server {

/**
 * @file UniqueFd.hpp
 * @brief RAII wrapper for POSIX file descriptors.
 */

/**
 * @class UniqueFd
 * @brief Manages ownership of a POSIX file descriptor via RAII semantics.
 *
 * Automatically closes the associated file descriptor upon destruction.
 * UniqueFd is move-only (non-copyable) and represents an unmanaged/empty descriptor as -1.
 */
class UniqueFd final {
public:
    /**
     * @brief Constructs an empty UniqueFd without an active file descriptor (-1).
     */
    UniqueFd() noexcept = default;

    /**
     * @brief Constructs a UniqueFd taking ownership of an existing file descriptor.
     * @param[in] fd File descriptor to own, or -1 for an empty state.
     */
    explicit UniqueFd(int fd) noexcept
        : m_fd(fd) {
    }

    /**
     * @brief Destructor. Closes the managed file descriptor if valid (>= 0).
     */
    ~UniqueFd() noexcept {
        if (m_fd >= 0) {
            (void)::close(m_fd);
        }
    }

    UniqueFd(const UniqueFd&) = delete;
    UniqueFd& operator=(const UniqueFd&) = delete;

    /**
     * @brief Move constructor. Transfers file descriptor ownership from @p other.
     * @param[in,out] other The UniqueFd instance to move from; reset to empty (-1).
     */
    UniqueFd(UniqueFd&& other) noexcept
        : m_fd(std::exchange(other.m_fd, -1)) {
    }

    /**
     * @brief Move assignment operator. Closes any owned descriptor and acquires @p other's descriptor.
     * @param[in,out] other The UniqueFd instance to move from; reset to empty (-1).
     * @return Reference to @c *this.
     */
    UniqueFd& operator=(UniqueFd&& other) noexcept {
        if (this != &other) {
            reset(std::exchange(other.m_fd, -1));
        }
        return *this;
    }

    /**
     * @brief Retrieves the raw underlying file descriptor.
     * @return The underlying file descriptor, or -1 if empty.
     */
    [[nodiscard]] int get() const noexcept {
        return m_fd;
    }

    /**
     * @brief Evaluates whether this object holds a valid file descriptor.
     * @return @c true if the descriptor is valid (>= 0); @c false otherwise.
     */
    explicit operator bool() const noexcept {
        return m_fd >= 0;
    }

    /**
     * @brief Closes the currently owned descriptor (if any) and adopts a new descriptor.
     * @param[in] fd New file descriptor to manage (defaults to -1).
     * @note Errors encountered when closing the previous descriptor are intentionally ignored.
     */
    void reset(int fd = -1) noexcept {
        if (fd == m_fd) {
            return;
        }

        if (m_fd >= 0) {
            (void)::close(m_fd);
        }

        m_fd = fd;
    }

    /**
     * @brief Explicitly closes the managed descriptor.
     * @return @c true if there was nothing to close or @c ::close() succeeded; @c false if @c ::close() failed.
     * @note The object is always reset to -1, even if the system call fails.
     */
    [[nodiscard]] bool close() noexcept {
        if (m_fd < 0) {
            return true;
        }

        const int fd = std::exchange(m_fd, -1);
        return ::close(fd) == 0;
    }

private:
    int m_fd {-1}; ///< The managed POSIX file descriptor, or -1 when empty.
};

} // namespace http2::server

#endif // HTTP2_SERVER_UNIQUE_FD_HPP_
