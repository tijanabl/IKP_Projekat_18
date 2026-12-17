#pragma once

#include <cstdint>
#include <mutex>
#include "../DataStructures/HashMap.h"

class SeenIndex
{
private:
    HashMap<std::uint64_t, bool> seenMessages;
    mutable std::mutex mutex;

    static size_t HashMessageId(
        const std::uint64_t& messageId);

public:
    // Creates an index of processed messages.
    explicit SeenIndex(size_t capacity = 16384);

    // Checks whether a message has already been processed.
    bool Contains(std::uint64_t messageId) const;

    // Records a message as processed.
    bool MarkSeen(std::uint64_t messageId);

    // Removes a message ID when data storage fails.
    bool UnmarkSeen(std::uint64_t messageId);

    // Returns the number of recorded messages.
    size_t Size() const;

    // Removes all recorded message IDs.
    void Clear();
};
