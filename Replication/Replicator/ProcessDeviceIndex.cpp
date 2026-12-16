#include "ProcessDeviceIndex.h"

#include <new>

std::size_t ProcessDeviceIndex::HashProcessId(
    const ProcessId& processId)
{
    return static_cast<std::uint32_t>(processId);
}

ProcessDeviceIndex::ProcessDeviceIndex(
    std::size_t capacity)
    : processes(capacity, HashProcessId)
{
}

ProcessDeviceIndex::~ProcessDeviceIndex()
{
    Clear();
}

bool ProcessDeviceIndex::AddData(
    ProcessId processId,
    DeviceId deviceId,
    MessageId messageId,
    const void* data,
    std::size_t dataSize)
{
    if (processId <= 0 ||
        deviceId <= 0 ||
        messageId == 0 ||
        data == nullptr ||
        dataSize == 0)
    {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex);

    DeviceIndex** existing =
        processes.Find(processId);

    if (existing != nullptr)
    {
        return (*existing)->AddData(
            deviceId,
            messageId,
            data,
            dataSize);
    }

    DeviceIndex* index = nullptr;

    try
    {
        index = new DeviceIndex();
    }
    catch (const std::bad_alloc&)
    {
        return false;
    }

    if (!index->AddData(
        deviceId,
        messageId,
        data,
        dataSize))
    {
        delete index;

        return false;
    }

    if (!processes.Insert(processId, index))
    {
        delete index;

        return false;
    }

    if (!processIds.PushBack(processId))
    {
        processes.Remove(processId);

        delete index;

        return false;
    }

    return true;
}

std::size_t ProcessDeviceIndex::GetDeviceCount(
    ProcessId processId) const
{
    std::lock_guard<std::mutex> lock(mutex);

    DeviceIndex* const* index =
        processes.Find(processId);

    if (index == nullptr)
    {
        return 0;
    }

    return (*index)->GetDeviceCount();
}

std::size_t ProcessDeviceIndex::GetDeviceNumbers(
    ProcessId processId,
    int* destination,
    std::size_t destinationCapacity) const
{
    std::lock_guard<std::mutex> lock(mutex);

    DeviceIndex* const* index =
        processes.Find(processId);

    if (index == nullptr)
    {
        return 0;
    }

    return (*index)->GetDeviceNumbers(
        destination,
        destinationCapacity);
}

bool ProcessDeviceIndex::GetRecordCount(
    ProcessId processId,
    DeviceId deviceId,
    std::size_t& count) const
{
    std::lock_guard<std::mutex> lock(mutex);

    DeviceIndex* const* index =
        processes.Find(processId);

    count = 0;

    if (index == nullptr)
    {
        return false;
    }

    return (*index)->GetRecordCount(
        deviceId,
        count);
}

bool ProcessDeviceIndex::GetData(
    ProcessId processId,
    DeviceId deviceId,
    void (*visitor)(
        std::uint64_t,
        const void*,
        std::size_t,
        void*),
    void* context) const
{
    if (visitor == nullptr)
    {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex);

    DeviceIndex* const* index =
        processes.Find(processId);

    if (index == nullptr)
    {
        return false;
    }

    return (*index)->GetData(
        deviceId,
        visitor,
        context);
}

std::size_t ProcessDeviceIndex::GetProcessCount() const
{
    std::lock_guard<std::mutex> lock(mutex);

    return processes.Size();
}

void ProcessDeviceIndex::Clear()
{
    std::lock_guard<std::mutex> lock(mutex);

    ProcessId processId = 0;

    while (processIds.PopFront(processId))
    {
        DeviceIndex** index =
            processes.Find(processId);

        if (index != nullptr)
        {
            delete* index;

            processes.Remove(processId);
        }
    }

    processes.Clear();
}
