#include "../Replicator/ProcessDeviceIndex.h"
#include "TestUtils.h"
#include "Tests.h"

#include <cstring>

namespace
{
    struct ProcessDataResult
    {
        int value = 0;
        std::size_t count = 0;
    };

    void ReadProcessData(
        std::uint64_t messageId,
        const void* data,
        std::size_t dataSize,
        void* context)
    {
        auto* result =
            static_cast<ProcessDataResult*>(context);

        if (dataSize == sizeof(int))
        {
            std::memcpy(
                &result->value,
                data,
                sizeof(int));

            result->count++;
        }
    }
}

void TestProcessDeviceIndex()
{
    ProcessDeviceIndex index;

    int first = 100;
    int second = 200;

    Check(
        index.GetProcessCount() == 0,
        "Process device index starts empty");

    Check(
        !index.AddData(
            0, 10, 1, &first, sizeof(first)),
        "Reject invalid process identifier");

    Check(
        index.AddData(
            1, 10, 1, &first, sizeof(first)),
        "Store device data for first process");

    Check(
        index.AddData(
            2, 10, 2, &second, sizeof(second)),
        "Store same device ID for second process");

    Check(
        index.GetProcessCount() == 2,
        "Track two independent processes");

    ProcessDataResult firstResult;
    ProcessDataResult secondResult;

    Check(
        index.GetData(
            1, 10,
            ReadProcessData,
            &firstResult),
        "Read first process device data");

    Check(
        index.GetData(
            2, 10,
            ReadProcessData,
            &secondResult),
        "Read second process device data");

    Check(
        firstResult.value == 100 &&
        firstResult.count == 1 &&
        secondResult.value == 200 &&
        secondResult.count == 1,
        "Keep same device ID isolated by process");

    Check(
        index.AddData(
            1, 20, 3, &first, sizeof(first)),
        "Store additional device for first process");

    Check(
        index.GetDeviceCount(1) == 2 &&
        index.GetDeviceCount(2) == 1,
        "Maintain separate device counts");

    int firstDevices[2] = {};
    int secondDevices[2] = {};

    Check(
        index.GetDeviceNumbers(
            1, firstDevices, 2) == 2 &&
        firstDevices[0] == 10 &&
        firstDevices[1] == 20,
        "Return only first process device IDs");

    Check(
        index.GetDeviceNumbers(
            2, secondDevices, 2) == 1 &&
        secondDevices[0] == 10,
        "Return only second process device IDs");

    Check(
        !index.GetData(
            2, 20,
            ReadProcessData,
            &secondResult),
        "Prevent access to another process device");

    std::size_t count = 0;

    Check(
        index.GetRecordCount(1, 10, count) &&
        count == 1,
        "Return isolated device record count");

    Check(
        index.GetDeviceCount(999) == 0,
        "Return empty list for unknown process");

    Check(
        !index.GetData(
            999, 10,
            ReadProcessData,
            &firstResult),
        "Reject unknown process data request");

    index.Clear();

    Check(
        index.GetProcessCount() == 0 &&
        index.GetDeviceCount(1) == 0 &&
        index.GetDeviceCount(2) == 0,
        "Clear all process device data");

    Check(
        index.AddData(
            1, 10, 4, &first, sizeof(first)),
        "Reuse process device index after clear");
}
