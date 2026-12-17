#pragma once

#include <cstdint>
#include <cstddef>
#include <mutex>

#include "../DataStructures/HashMap.h"
#include "../DataStructures/LinkedList.h"

enum class PendingState
{
    QUEUED,
    SENDING,
    WAIT_ACK
};

struct PendingMessage
{
    std::uint64_t messageId;
    int processId;
    unsigned char* data;
    size_t dataSize;
    PendingState state;
    std::uint64_t generation;
};

class PendingIndex
{
private:
    HashMap<std::uint64_t, PendingMessage> messages;
    LinkedList<std::uint64_t> messageIds;

    mutable std::mutex mutex;

    static size_t HashMessageId(
        const std::uint64_t& messageId);

public:
    // Creates an index of unacknowledged messages.
    explicit PendingIndex(size_t capacity = 16384);

    // Releases all stored messages.
    ~PendingIndex();

    // Stores a copy of a message awaiting delivery.
    bool Add(
        std::uint64_t messageId,
        int processId,
        const void* data,
        size_t dataSize,
        std::uint64_t generation);

    // Checks whether a message is pending.
    bool Contains(std::uint64_t messageId) const;

    // Retrieves the current state and connection generation.
    bool GetState(
        std::uint64_t messageId,
        PendingState& state,
        std::uint64_t& generation) const;

    // Copies a queued message and marks it as sending.
    bool TryStartSending(
        std::uint64_t messageId,
        std::uint64_t generation,
        void* destination,
        size_t destinationCapacity,
        size_t& dataSize,
        int& processId);

    // Marks a sent message as waiting for acknowledgment.
    bool MarkSent(
        std::uint64_t messageId,
        std::uint64_t generation);

    // Returns a sending message to the queued state.
    bool ReturnToQueue(
        std::uint64_t messageId,
        std::uint64_t generation);

    // Removes an acknowledged message.
    bool Acknowledge(std::uint64_t messageId);

    // Validates acknowledgment metadata before removing a message.
    bool AcknowledgeValidated(
        std::uint64_t messageId,
        int processId,
        std::uint64_t sequenceNumber,
        std::uint64_t generation);

    // Prepares older pending messages for retransmission.
    size_t PrepareForReconnect(
        std::uint64_t newGeneration);

    // Retrieves queued message IDs for a connection generation.
    size_t GetQueuedIds(
        std::uint64_t generation,
        std::uint64_t* destination,
        size_t destinationCapacity) const;

    // Returns the number of pending messages.
    size_t Size() const;

    // Removes all pending messages and releases their memory.
    void Clear();

    // Checks whether a pending message belongs to a process.
    bool BelongsToProcess(
        std::uint64_t messageId,
        int processId) const;
};
