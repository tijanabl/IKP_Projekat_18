#include "TestUtils.h"
#include "Tests.h"
#include "HistoryTestUtils.h"
#include "../Replicator/DeviceIndex.h"

#include <thread>
#include <atomic>

void TestDeviceIndex()
{
    DeviceIndex index(16);

    Check(index.GetDeviceCount() == 0,
        "Initially empty DeviceIndex");

    int data = 100;

    Check(index.AddData(7, 101, &data, sizeof(data)),
        "Create first device and store data");

    data = 200;

    Check(index.AddData(7, 102, &data, sizeof(data)),
        "Add data to existing device");

    Check(index.GetDeviceCount() == 1,
        "No duplicate device creation");

    data = 300;

    Check(index.AddData(23, 201, &data, sizeof(data)),
        "Create second device");

    data = 400;

    Check(index.AddData(9, 301, &data, sizeof(data)),
        "Create third device");

    Check(index.GetDeviceCount() == 3,
        "Correct device count");

    Check(index.Contains(7) &&
        index.Contains(23) &&
        index.Contains(9),
        "All devices exist");

    Check(!index.Contains(99),
        "Unknown device");

    Check(!index.AddData(99, 401, nullptr, 10),
        "Reject invalid device data");

    Check(!index.Contains(99),
        "Invalid data does not create device");

    int deviceIds[10] = {};

    Check(index.GetDeviceNumbers(deviceIds, 10) == 3,
        "Get all device numbers");

    Check(deviceIds[0] == 7 &&
        deviceIds[1] == 23 &&
        deviceIds[2] == 9,
        "Correct device numbers");

    Check(index.GetDeviceNumbers(deviceIds, 1) == 1,
        "Respect destination capacity");

    size_t count = 0;

    Check(index.GetRecordCount(7, count) &&
        count == 2,
        "Correct first device record count");

    Check(index.GetRecordCount(23, count) &&
        count == 1,
        "Correct second device record count");

    Check(!index.GetRecordCount(99, count),
        "Reject unknown device record count");

    HistoryTestResult result = {};
    result.valid = true;

    Check(index.GetData(
        7, CollectHistoryRecord, &result),
        "Get data for selected device");

    Check(result.valid && result.count == 2,
        "Read all selected device records");

    Check(result.values[0] == 100 &&
        result.values[1] == 200,
        "Correct selected device data");

    Check(result.ids[0] == 101 &&
        result.ids[1] == 102,
        "Correct selected message IDs");

    Check(!index.GetData(
        99, CollectHistoryRecord, &result),
        "Reject data request for unknown device");

    index.Clear();

    Check(index.GetDeviceCount() == 0,
        "Clear DeviceIndex");

    Check(!index.Contains(7),
        "Device removed after clear");

    Check(index.AddData(7, 501, &data, sizeof(data)),
        "Reuse DeviceIndex after clear");
}

void TestDeviceIndexConcurrency()
{
    DeviceIndex index;

    std::atomic<bool> success(true);

    auto worker = [&index, &success](int threadId)
        {
            for (int i = 0; i < 2500; i++)
            {
                int value = threadId * 2500 + i;

                int deviceId = i % 10 + 1;

                if (!index.AddData(
                    deviceId,
                    static_cast<std::uint64_t>(value),
                    &value,
                    sizeof(value)))
                {
                    success.store(false);
                    return;
                }
            }
        };

    std::thread first(worker, 0);
    std::thread second(worker, 1);
    std::thread third(worker, 2);
    std::thread fourth(worker, 3);

    first.join();
    second.join();
    third.join();
    fourth.join();

    Check(success.load(),
        "Concurrent device data insertion");

    Check(index.GetDeviceCount() == 10,
        "No duplicate concurrent devices");

    size_t total = 0;
    bool correctCounts = true;

    for (int id = 1; id <= 10; id++)
    {
        size_t count = 0;

        if (!index.GetRecordCount(id, count) ||
            count != 1000)
        {
            correctCounts = false;
            break;
        }

        total += count;
    }

    Check(correctCounts,
        "Correct record count for each device");

    Check(total == 10000,
        "All concurrent device records preserved");

    index.Clear();

    Check(index.GetDeviceCount() == 0,
        "Clear concurrent DeviceIndex");
}
