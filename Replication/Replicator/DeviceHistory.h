#pragma once

#include <cstddef>
#include <cstdint>
#include <mutex>

#include "../DataStructures/LinkedList.h"

struct DeviceRecord
{
    std::uint64_t messageId;
    unsigned char* data;
    size_t dataSize;
};

class DeviceHistory
{
private:
    int deviceId;

    LinkedList<DeviceRecord> records;

    mutable std::mutex mutex;

public:
    // Creates a data history for the specified device.
    explicit DeviceHistory(int deviceId);

    // Releases all stored device records.
    ~DeviceHistory();

    // Stores a copy of a new device record.
    bool Add(
        std::uint64_t messageId,
        const void* data,
        size_t dataSize);

    // Returns the device identifier.
    int GetDeviceId() const;

    // Returns the number of stored records.
    size_t GetRecordCount() const;

    // Returns the total size of stored record data.
    size_t GetTotalDataSize() const;

    // Visits all records while holding the history lock.
    void ForEach(
        void (*visitor)(
            std::uint64_t,
            const void*,
            size_t,
            void*),
        void* context) const;

    // Removes all records and releases their memory.
    void Clear();
};
