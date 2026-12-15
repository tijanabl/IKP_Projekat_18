#include "RequestIndex.h"

RequestIndex::RequestIndex(size_t capacity)
    : requests(capacity, HashRequestId)
{
}

size_t RequestIndex::HashRequestId(
    const std::uint64_t& requestId)
{
    return static_cast<size_t>(
        requestId ^ (requestId >> 32));
}

bool RequestIndex::Add(
    std::uint64_t requestId,
    int processId,
    RequestType type,
    int deviceId,
    std::chrono::milliseconds timeout)
{
    if (timeout.count() <= 0)
    {
        return false;
    }

    if (type != RequestType::GET_DEVICE_NUMBERS &&
        type != RequestType::GET_DATA)
    {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex);

    if (requests.Contains(requestId))
    {
        return false;
    }

    PendingRequest request = {
        requestId,
        processId,
        type,
        deviceId,
        std::chrono::steady_clock::now() + timeout
    };

    if (!requests.Insert(requestId, request))
    {
        return false;
    }

    if (!requestIds.PushBack(requestId))
    {
        requests.Remove(requestId);
        return false;
    }

    return true;
}

bool RequestIndex::Contains(
    std::uint64_t requestId) const
{
    std::lock_guard<std::mutex> lock(mutex);

    return requests.Contains(requestId);
}

bool RequestIndex::Find(
    std::uint64_t requestId,
    PendingRequest& request) const
{
    std::lock_guard<std::mutex> lock(mutex);

    const PendingRequest* existing =
        requests.Find(requestId);

    if (existing == nullptr)
    {
        return false;
    }

    request = *existing;

    return true;
}

bool RequestIndex::Complete(
    std::uint64_t requestId,
    PendingRequest& request)
{
    std::lock_guard<std::mutex> lock(mutex);

    PendingRequest* existing =
        requests.Find(requestId);

    if (existing == nullptr ||
        std::chrono::steady_clock::now() >=
        existing->deadline)
    {
        return false;
    }

    request = *existing;

    requests.Remove(requestId);
    requestIds.Remove(requestId);

    return true;
}

bool RequestIndex::Cancel(
    std::uint64_t requestId)
{
    std::lock_guard<std::mutex> lock(mutex);

    if (!requests.Remove(requestId))
    {
        return false;
    }

    requestIds.Remove(requestId);

    return true;
}

size_t RequestIndex::GetExpiredIds(
    std::uint64_t* destination,
    size_t destinationCapacity) const
{
    if (destination == nullptr ||
        destinationCapacity == 0)
    {
        return 0;
    }

    std::lock_guard<std::mutex> lock(mutex);

    struct Context
    {
        const HashMap<std::uint64_t, PendingRequest>* requests;

        std::chrono::steady_clock::time_point now;

        std::uint64_t* destination;
        size_t capacity;
        size_t count;
    };

    Context context = {
        &requests,
        std::chrono::steady_clock::now(),
        destination,
        destinationCapacity,
        0
    };

    requestIds.ForEach(
        [](const std::uint64_t& id, void* rawContext)
        {
            Context* ctx =
                static_cast<Context*>(rawContext);

            const PendingRequest* request =
                ctx->requests->Find(id);

            if (request != nullptr &&
                ctx->now >= request->deadline &&
                ctx->count < ctx->capacity)
            {
                ctx->destination[ctx->count] = id;
                ctx->count++;
            }
        },
        &context);

    return context.count;
}

bool RequestIndex::TakeExpired(
    std::uint64_t requestId,
    PendingRequest& request)
{
    std::lock_guard<std::mutex> lock(mutex);

    PendingRequest* existing =
        requests.Find(requestId);

    if (existing == nullptr ||
        std::chrono::steady_clock::now() <
        existing->deadline)
    {
        return false;
    }

    request = *existing;

    requests.Remove(requestId);
    requestIds.Remove(requestId);

    return true;
}

size_t RequestIndex::Size() const
{
    std::lock_guard<std::mutex> lock(mutex);

    return requests.Size();
}

void RequestIndex::Clear()
{
    std::lock_guard<std::mutex> lock(mutex);

    requests.Clear();
    requestIds.Clear();
}
