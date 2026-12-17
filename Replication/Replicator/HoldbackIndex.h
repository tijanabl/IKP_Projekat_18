#pragma once

#include <cstdint>
#include <cstddef>
#include <mutex>

#include "../DataStructures/HashMap.h"
#include "../DataStructures/LinkedList.h"

struct HoldbackKey
{
    int processId;
    std::uint64_t sequenceNumber;

    bool operator==(const HoldbackKey& other) const
    {
        return processId == other.processId &&
            sequenceNumber == other.sequenceNumber;
    }
};

struct HoldbackMessage
{
    std::uint64_t messageId;
    unsigned char* data;
    size_t dataSize;
};

class HoldbackIndex
{
private:
    HashMap<HoldbackKey, HoldbackMessage> messages;
    LinkedList<HoldbackKey> keys;

    mutable std::mutex mutex;

    static size_t HashKey(const HoldbackKey& key);

public:
    // Creates an index of out-of-order messages.
    explicit HoldbackIndex(size_t capacity = 16384);

    // Releases all buffered messages.
    ~HoldbackIndex();

    // Stores a message until its sequence number is expected.
    bool Add(
        int processId,
        std::uint64_t sequenceNumber,
        std::uint64_t messageId,
        const void* data,
        size_t dataSize);

    // Checks whether a specific message is buffered.
    bool Contains(
        int processId,
        std::uint64_t sequenceNumber) const;

    // Copies and removes a buffered message.
    bool Take(
        int processId,
        std::uint64_t sequenceNumber,
        void* destination,
        size_t destinationCapacity,
        size_t& dataSize,
        std::uint64_t& messageId);

    // Copies a buffered message without removing it.
    bool Peek(
        int processId,
        std::uint64_t sequenceNumber,
        void* destination,
        size_t destinationCapacity,
        size_t& dataSize,
        std::uint64_t& messageId) const;

    // Removes a buffered message after successful processing.
    bool Remove(
        int processId,
        std::uint64_t sequenceNumber,
        std::uint64_t messageId);

    // Returns the number of buffered messages.
    size_t Size() const;

    // Removes all buffered messages.
    void Clear();
};
