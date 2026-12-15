#include "DeviceIndex.h"

#include <new>

DeviceIndex::DeviceIndex(size_t capacity)
    : devices(capacity, HashDeviceId)
{
}

DeviceIndex::~DeviceIndex()
{
    Clear();
}

size_t DeviceIndex::HashDeviceId(const int& deviceId)
{
    return static_cast<size_t>(deviceId);
}

bool DeviceIndex::AddData(
    int deviceId,
    std::uint64_t messageId,
    const void* data,
    size_t dataSize)
{
    if (data == nullptr || dataSize == 0)
    {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex);

    DeviceHistory** existing = devices.Find(deviceId);

    if (existing != nullptr)
    {
        return (*existing)->Add(
            messageId, data, dataSize);
    }

    DeviceHistory* history =
        new (std::nothrow) DeviceHistory(deviceId);

    if (history == nullptr)
    {
        return false;
    }

    if (!history->Add(messageId, data, dataSize))
    {
        delete history;
        return false;
    }

    if (!devices.Insert(deviceId, history))
    {
        delete history;
        return false;
    }

    if (!deviceIds.PushBack(deviceId))
    {
        devices.Remove(deviceId);
        delete history;
        return false;
    }

    return true;
}

bool DeviceIndex::Contains(int deviceId) const
{
    std::lock_guard<std::mutex> lock(mutex);

    return devices.Contains(deviceId);
}

size_t DeviceIndex::GetDeviceCount() const
{
    std::lock_guard<std::mutex> lock(mutex);

    return devices.Size();
}

size_t DeviceIndex::GetDeviceNumbers(
    int* destination,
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
        int* destination;
        size_t capacity;
        size_t count;
    };

    Context context = {
        destination,
        destinationCapacity,
        0
    };

    deviceIds.ForEach(
        [](const int& id, void* rawContext)
        {
            Context* ctx =
                static_cast<Context*>(rawContext);

            if (ctx->count < ctx->capacity)
            {
                ctx->destination[ctx->count] = id;
                ctx->count++;
            }
        },
        &context);

    return context.count;
}

bool DeviceIndex::GetRecordCount(
    int deviceId,
    size_t& count) const
{
    std::lock_guard<std::mutex> lock(mutex);

    DeviceHistory* const* history =
        devices.Find(deviceId);

    if (history == nullptr)
    {
        return false;
    }

    count = (*history)->GetRecordCount();

    return true;
}

bool DeviceIndex::GetData(
    int deviceId,
    void (*visitor)(
        std::uint64_t,
        const void*,
        size_t,
        void*),
    void* context) const
{
    if (visitor == nullptr)
    {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex);

    DeviceHistory* const* history =
        devices.Find(deviceId);

    if (history == nullptr)
    {
        return false;
    }

    (*history)->ForEach(visitor, context);

    return true;
}

void DeviceIndex::Clear()
{
    std::lock_guard<std::mutex> lock(mutex);

    int deviceId = 0;

    while (deviceIds.PopFront(deviceId))
    {
        DeviceHistory** history =
            devices.Find(deviceId);

        if (history != nullptr)
        {
            delete* history;
            devices.Remove(deviceId);
        }
    }

    devices.Clear();
}
