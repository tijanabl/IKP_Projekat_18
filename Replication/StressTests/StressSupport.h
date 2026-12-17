#pragma once

#include "../Process/ProcessClient.h"

#include <cstddef>
#include <atomic>

namespace StressSupport
{
    constexpr int MESSAGES_PER_DEVICE = 100;

    // Sends test messages with an optional offset and progress counter.
    bool SendMessages(
        ProcessClient& client,
        int messageCount,
        std::size_t& acceptedCount,
        std::atomic<std::size_t>* progress = nullptr,
        int firstMessageIndex = 0);

    // Verifies all replicated messages and their ordering.
    bool VerifyMessages(
        ProcessClient& client,
        int messageCount,
        std::size_t& verifiedCount);
}