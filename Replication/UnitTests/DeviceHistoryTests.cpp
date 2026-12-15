#include "TestUtils.h"
#include "Tests.h"
#include "HistoryTestUtils.h"
#include "../Replicator/DeviceHistory.h"

#include <thread>
#include <atomic>

void TestDeviceHistory()
{
    DeviceHistory history(7);

    Check(history.GetDeviceId() == 7,
        "Correct device ID");

    Check(history.GetRecordCount() == 0,
        "Initially empty history");

    Check(history.GetTotalDataSize() == 0,
        "Initially no stored data");

    int data = 100;

    Check(history.Add(101, &data, sizeof(data)),
        "Add first device record");

    data = 200;

    Check(history.Add(102, &data, sizeof(data)),
        "Add second device record");

    data = 300;

    Check(history.Add(103, &data, sizeof(data)),
        "Add third device record");

    data = 999;

    Check(history.GetRecordCount() == 3,
        "Correct record count");

    Check(history.GetTotalDataSize() == 3 * sizeof(int),
        "Correct total data size");

    Check(!history.Add(104, nullptr, 10),
        "Reject null data");

    Check(!history.Add(104, &data, 0),
        "Reject empty data");

    HistoryTestResult result = {};
    result.valid = true;

    history.ForEach(CollectHistoryRecord, &result);

    Check(result.valid && result.count == 3,
        "Read all history records");

    Check(result.ids[0] == 101 &&
        result.ids[1] == 102 &&
        result.ids[2] == 103,
        "Correct history order");

    Check(result.values[0] == 100 &&
        result.values[1] == 200 &&
        result.values[2] == 300,
        "Original history data preserved");

    history.Clear();

    Check(history.GetRecordCount() == 0,
        "Clear device history");

    Check(history.GetTotalDataSize() == 0,
        "No data after clear");

    Check(history.Add(105, &data, sizeof(data)),
        "Reuse device history");
}


void TestDeviceHistoryConcurrency()
{
    DeviceHistory history(10);

    std::atomic<bool> success(true);

    auto worker = [&history, &success](int start)
        {
            for (int i = 0; i < 2500; i++)
            {
                int value = start + i;

                if (!history.Add(
                    static_cast<std::uint64_t>(value),
                    &value,
                    sizeof(value)))
                {
                    success.store(false);
                    return;
                }
            }
        };

    std::thread first(worker, 1);
    std::thread second(worker, 2501);
    std::thread third(worker, 5001);
    std::thread fourth(worker, 7501);

    first.join();
    second.join();
    third.join();
    fourth.join();

    Check(success.load(),
        "Concurrent history insertion");

    Check(history.GetRecordCount() == 10000,
        "All concurrent records stored");

    Check(history.GetTotalDataSize() ==
        10000 * sizeof(int),
        "Correct concurrent data size");

    history.Clear();

    Check(history.GetRecordCount() == 0,
        "Clear concurrent history");
}