#pragma once

#include <cstdint>
#include <cstddef>
#include <mutex>
#include <chrono>

#include "../DataStructures/HashMap.h"
#include "../DataStructures/LinkedList.h"

enum class RequestType
{
    GET_DEVICE_NUMBERS,
    GET_DATA
};

struct PendingRequest
{
    std::uint64_t requestId;
    int processId;
    RequestType type;
    int deviceId;

    std::chrono::steady_clock::time_point deadline;
};

class RequestIndex
{
private:
    HashMap<std::uint64_t, PendingRequest> requests;
    LinkedList<std::uint64_t> requestIds;

    mutable std::mutex mutex;

    static size_t HashRequestId(
        const std::uint64_t& requestId);

public:
    // Creates an index of pending data requests.
    explicit RequestIndex(size_t capacity = 1024);

    // Registers a request with a response deadline.
    bool Add(
        std::uint64_t requestId,
        int processId,
        RequestType type,
        int deviceId,
        std::chrono::milliseconds timeout);

    // Checks whether a request exists.
    bool Contains(std::uint64_t requestId) const;

    // Retrieves request information without removing it.
    bool Find(
        std::uint64_t requestId,
        PendingRequest& request) const;

    // Retrieves and removes a request before its deadline.
    bool Complete(
        std::uint64_t requestId,
        PendingRequest& request);

    // Cancels a pending request.
    bool Cancel(std::uint64_t requestId);

    // Retrieves identifiers of expired requests.
    size_t GetExpiredIds(
        std::uint64_t* destination,
        size_t destinationCapacity) const;

    // Retrieves and removes an expired request.
    bool TakeExpired(
        std::uint64_t requestId,
        PendingRequest& request);

    // Returns the number of pending requests.
    size_t Size() const;

    // Removes all pending requests.
    void Clear();
};
