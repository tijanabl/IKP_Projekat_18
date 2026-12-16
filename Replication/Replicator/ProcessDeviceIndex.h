#pragma once

#include "DeviceIndex.h"
#include "../Common/Types.h"
#include "../DataStructures/HashMap.h"
#include "../DataStructures/LinkedList.h"

#include <mutex>
#include <cstddef>

class ProcessDeviceIndex
{
private:
    HashMap<ProcessId, DeviceIndex*> processes;
    LinkedList<ProcessId> processIds;

    mutable std::mutex mutex;

    static std::size_t HashProcessId(
        const ProcessId& processId);

public:
    // Creates an empty process device index.
    explicit ProcessDeviceIndex(
        std::size_t capacity = 1024);

    // Releases all stored process data.
    ~ProcessDeviceIndex();

    ProcessDeviceIndex(
        const ProcessDeviceIndex&) = delete;

    ProcessDeviceIndex& operator=(
        const ProcessDeviceIndex&) = delete;

    // Stores device data belonging to a process.
    bool AddData(
        ProcessId processId,
        DeviceId deviceId,
        MessageId messageId,
        const void* data,
        std::size_t dataSize);

    // Returns the number of devices for a process.
    std::size_t GetDeviceCount(
        ProcessId processId) const;

    // Copies device identifiers for a process.
    std::size_t GetDeviceNumbers(
        ProcessId processId,
        int* destination,
        std::size_t destinationCapacity) const;

    // Returns the record count for a process device.
    bool GetRecordCount(
        ProcessId processId,
        DeviceId deviceId,
        std::size_t& count) const;

    // Visits all records of a process device.
    bool GetData(
        ProcessId processId,
        DeviceId deviceId,
        void (*visitor)(
            std::uint64_t,
            const void*,
            std::size_t,
            void*),
        void* context) const;

    // Returns the number of stored processes.
    std::size_t GetProcessCount() const;

    // Removes all stored process data.
    void Clear();
};
