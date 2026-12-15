#pragma once

#include <cstdint>
#include <cstddef>
#include <mutex>

#include "../DataStructures/HashMap.h"
#include "../DataStructures/LinkedList.h"
#include "DeviceHistory.h"

class DeviceIndex
{
private:
    HashMap<int, DeviceHistory*> devices;
    LinkedList<int> deviceIds;

    mutable std::mutex mutex;

    static size_t HashDeviceId(const int& deviceId);

public:
    // Creates an index of device histories.
    explicit DeviceIndex(size_t capacity = 1024);

    // Releases all device histories.
    ~DeviceIndex();

    // Stores received data in the corresponding device history.
    bool AddData(
        int deviceId,
        std::uint64_t messageId,
        const void* data,
        size_t dataSize);

    // Checks whether a device exists.
    bool Contains(int deviceId) const;

    // Returns the number of registered device histories.
    size_t GetDeviceCount() const;

    // Copies device identifiers into the destination array.
    size_t GetDeviceNumbers(
        int* destination,
        size_t destinationCapacity) const;

    // Retrieves the number of records for a device.
    bool GetRecordCount(
        int deviceId,
        size_t& count) const;

    // Visits all stored records for the specified device.
    bool GetData(
        int deviceId,
        void (*visitor)(
            std::uint64_t,
            const void*,
            size_t,
            void*),
        void* context) const;

    // Removes all devices and their stored records.
    void Clear();
};
