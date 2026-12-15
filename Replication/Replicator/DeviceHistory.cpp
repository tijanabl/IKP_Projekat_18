#include "DeviceHistory.h"

#include <cstring>
#include <new>

DeviceHistory::DeviceHistory(int deviceId)
    : deviceId(deviceId)
{
}

DeviceHistory::~DeviceHistory()
{
    Clear();
}

bool DeviceHistory::Add(
    std::uint64_t messageId,
    const void* data,
    size_t dataSize)
{
    if (data == nullptr || dataSize == 0)
    {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex);

    unsigned char* copy =
        new (std::nothrow) unsigned char[dataSize];

    if (copy == nullptr)
    {
        return false;
    }

    std::memcpy(copy, data, dataSize);

    DeviceRecord record = {
        messageId,
        copy,
        dataSize
    };

    if (!records.PushBack(record))
    {
        delete[] copy;
        return false;
    }

    return true;
}

int DeviceHistory::GetDeviceId() const
{
    return deviceId;
}

size_t DeviceHistory::GetRecordCount() const
{
    std::lock_guard<std::mutex> lock(mutex);

    return records.Size();
}

size_t DeviceHistory::GetTotalDataSize() const
{
    std::lock_guard<std::mutex> lock(mutex);

    size_t total = 0;

    records.ForEach(
        [](const DeviceRecord& record, void* context)
        {
            size_t* result =
                static_cast<size_t*>(context);

            *result += record.dataSize;
        },
        &total);

    return total;
}

void DeviceHistory::ForEach(
    void (*visitor)(
        std::uint64_t,
        const void*,
        size_t,
        void*),
    void* context) const
{
    if (visitor == nullptr)
    {
        return;
    }

    std::lock_guard<std::mutex> lock(mutex);

    struct Context
    {
        void (*visitor)(
            std::uint64_t,
            const void*,
            size_t,
            void*);

        void* userContext;
    };

    Context ctx = {
        visitor,
        context
    };

    records.ForEach(
        [](const DeviceRecord& record, void* rawContext)
        {
            Context* ctx =
                static_cast<Context*>(rawContext);

            ctx->visitor(
                record.messageId,
                record.data,
                record.dataSize,
                ctx->userContext);
        },
        &ctx);
}

void DeviceHistory::Clear()
{
    std::lock_guard<std::mutex> lock(mutex);

    DeviceRecord record = {};

    while (records.PopFront(record))
    {
        delete[] record.data;
    }
}
