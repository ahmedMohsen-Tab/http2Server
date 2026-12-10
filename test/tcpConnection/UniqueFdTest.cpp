/**
 * @file UniqueFdTest.cpp
 * @brief Unit tests for UniqueFd RAII file descriptor wrapper.
 */

#include "tcpConnection/UniqueFd.hpp"

#include <gtest/gtest.h>

#include <cerrno>
#include <fcntl.h>
#include <unistd.h>
#include <utility>

using namespace http2::server;

namespace {

[[nodiscard]] bool isFdOpen(int fd) noexcept {
    return ::fcntl(fd, F_GETFD) != -1 || errno != EBADF;
}

} // namespace

TEST(UniqueFdTest, DefaultConstructedIsEmpty) {
    const UniqueFd fd {};
    EXPECT_EQ(fd.get(), -1);
    EXPECT_FALSE(static_cast<bool>(fd));
}

TEST(UniqueFdTest, ClosesDescriptorAutomaticallyOnDestruction) {
    int pipeFds[2] {-1, -1};
    ASSERT_EQ(::pipe(pipeFds), 0);
    const int readFd = pipeFds[0];
    ::close(pipeFds[1]);

    ASSERT_TRUE(isFdOpen(readFd));
    {
        UniqueFd guard(readFd);
        EXPECT_TRUE(static_cast<bool>(guard));
        EXPECT_EQ(guard.get(), readFd);
    }
    EXPECT_FALSE(isFdOpen(readFd));
}

TEST(UniqueFdTest, MoveConstructorTransfersOwnership) {
    int pipeFds[2] {-1, -1};
    ASSERT_EQ(::pipe(pipeFds), 0);
    ::close(pipeFds[1]);

    UniqueFd original(pipeFds[0]);
    UniqueFd moved(std::move(original));

    EXPECT_EQ(original.get(), -1);
    EXPECT_FALSE(static_cast<bool>(original));
    EXPECT_EQ(moved.get(), pipeFds[0]);
    EXPECT_TRUE(static_cast<bool>(moved));
    EXPECT_TRUE(isFdOpen(pipeFds[0]));
}

TEST(UniqueFdTest, MoveAssignmentClosesPreviousAndAdoptsNew) {
    int pipeA[2] {-1, -1};
    int pipeB[2] {-1, -1};
    ASSERT_EQ(::pipe(pipeA), 0);
    ASSERT_EQ(::pipe(pipeB), 0);
    ::close(pipeA[1]);
    ::close(pipeB[1]);

    const int fdA = pipeA[0];
    const int fdB = pipeB[0];

    UniqueFd ownerA(fdA);
    UniqueFd ownerB(fdB);

    ownerA = std::move(ownerB);

    EXPECT_FALSE(isFdOpen(fdA));
    EXPECT_TRUE(isFdOpen(fdB));
    EXPECT_EQ(ownerA.get(), fdB);
    EXPECT_EQ(ownerB.get(), -1);
}

TEST(UniqueFdTest, ResetReplacesManagedDescriptorAndHandlesSelfReset) {
    int pipeA[2] {-1, -1};
    int pipeB[2] {-1, -1};
    ASSERT_EQ(::pipe(pipeA), 0);
    ASSERT_EQ(::pipe(pipeB), 0);
    ::close(pipeA[1]);
    ::close(pipeB[1]);

    const int fdA = pipeA[0];
    const int fdB = pipeB[0];

    UniqueFd fd(fdA);
    fd.reset(fdA);
    EXPECT_TRUE(isFdOpen(fdA));

    fd.reset(fdB);
    EXPECT_FALSE(isFdOpen(fdA));
    EXPECT_TRUE(isFdOpen(fdB));
    EXPECT_EQ(fd.get(), fdB);

    fd.reset();
    EXPECT_FALSE(isFdOpen(fdB));
    EXPECT_EQ(fd.get(), -1);
}

TEST(UniqueFdTest, ExplicitCloseReturnsTrueAndResetsState) {
    UniqueFd empty {};
    EXPECT_TRUE(empty.close());

    int pipeFds[2] {-1, -1};
    ASSERT_EQ(::pipe(pipeFds), 0);
    ::close(pipeFds[1]);

    UniqueFd valid(pipeFds[0]);
    EXPECT_TRUE(valid.close());
    EXPECT_EQ(valid.get(), -1);
    EXPECT_FALSE(static_cast<bool>(valid));
    EXPECT_FALSE(isFdOpen(pipeFds[0]));
}
