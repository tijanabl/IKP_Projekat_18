#include "TestUtils.h"
#include "Tests.h"
#include "../Replicator/RequestIndex.h"

#include <chrono>
#include <thread>
#include <atomic>

void TestRequestIndex()
{
    RequestIndex index(16);

    auto timeout = std::chrono::seconds(30);

    Check(index.Size() == 0,
        "Initially empty RequestIndex");

    Check(index.Add(
        101, 7,
        RequestType::GET_DEVICE_NUMBERS,
        0, timeout),
        "Add device numbers request");

    Check(index.Add(
        102, 8,
        RequestType::GET_DATA,
        23, timeout),
        "Add device data request");

    Check(index.Contains(101) &&
        index.Contains(102),
        "Both requests exist");

    Check(!index.Add(
        101, 7,
        RequestType::GET_DEVICE_NUMBERS,
        0, timeout),
        "Reject duplicate request");

    Check(!index.Add(
        103, 7,
        RequestType::GET_DATA,
        23, std::chrono::milliseconds(0)),
        "Reject invalid timeout");

    Check(index.Size() == 2,
        "Correct request count");

    PendingRequest request = {};

    Check(index.Find(102, request),
        "Find pending request");

    Check(request.requestId == 102 &&
        request.processId == 8 &&
        request.type == RequestType::GET_DATA &&
        request.deviceId == 23,
        "Correct request metadata");

    Check(index.Contains(102),
        "Find does not remove request");

    Check(!index.Find(999, request),
        "Unknown request");

    Check(!index.TakeExpired(102, request),
        "Active request cannot expire early");

    Check(index.Complete(102, request),
        "Complete device data request");

    Check(request.processId == 8 &&
        request.deviceId == 23,
        "Response matched to correct process");

    Check(!index.Contains(102),
        "Completed request removed");

    Check(!index.Complete(102, request),
        "Reject duplicate response");

    Check(index.Cancel(101),
        "Cancel pending request");

    Check(!index.Cancel(101),
        "Reject duplicate cancellation");

    Check(index.Size() == 0,
        "No remaining requests");

    Check(index.Add(
        201, 7,
        RequestType::GET_DATA,
        10, timeout),
        "Reuse RequestIndex");

    index.Clear();

    Check(index.Size() == 0,
        "Clear RequestIndex");
}

void TestRequestIndexTimeout()
{
    RequestIndex index;

    Check(index.Add(
        101, 7,
        RequestType::GET_DATA,
        23, std::chrono::milliseconds(20)),
        "Add short timeout request");

    Check(index.Add(
        102, 8,
        RequestType::GET_DEVICE_NUMBERS,
        0, std::chrono::seconds(30)),
        "Add active request");

    std::this_thread::sleep_for(
        std::chrono::milliseconds(100));

    std::uint64_t expiredIds[10] = {};

    size_t expiredCount =
        index.GetExpiredIds(expiredIds, 10);

    Check(expiredCount == 1,
        "Detect expired request");

    Check(expiredIds[0] == 101,
        "Correct expired request ID");

    PendingRequest request = {};

    Check(!index.Complete(101, request),
        "Reject late response");

    Check(index.TakeExpired(101, request),
        "Remove expired request");

    Check(request.processId == 7 &&
        request.deviceId == 23,
        "Expired request metadata preserved");

    Check(!index.Contains(101),
        "Expired request removed");

    Check(index.Contains(102),
        "Active request preserved");

    Check(index.GetExpiredIds(expiredIds, 10) == 0,
        "No remaining expired requests");

    Check(index.Complete(102, request),
        "Complete active request");

    Check(index.Size() == 0,
        "All requests resolved");
}

void TestRequestIndexConcurrency()
{
    RequestIndex index;

    Check(index.Add(
        500, 7,
        RequestType::GET_DATA,
        23, std::chrono::seconds(30)),
        "Add concurrent request");

    std::atomic<int> completed(0);

    auto worker = [&index, &completed]()
        {
            PendingRequest request = {};

            if (index.Complete(500, request))
            {
                completed.fetch_add(1);
            }
        };

    std::thread first(worker);
    std::thread second(worker);
    std::thread third(worker);
    std::thread fourth(worker);

    first.join();
    second.join();
    third.join();
    fourth.join();

    Check(completed.load() == 1,
        "Only one thread completes request");

    Check(index.Size() == 0,
        "Concurrent request removed");

    std::atomic<bool> success(true);

    auto addWorker = [&index, &success](int start)
        {
            for (int i = 0; i < 2500; i++)
            {
                std::uint64_t id = start + i;

                if (!index.Add(
                    id, start,
                    RequestType::GET_DATA,
                    23, std::chrono::seconds(30)))
                {
                    success.store(false);
                    return;
                }
            }
        };

    std::thread a(addWorker, 1);
    std::thread b(addWorker, 2501);
    std::thread c(addWorker, 5001);
    std::thread d(addWorker, 7501);

    a.join();
    b.join();
    c.join();
    d.join();

    Check(success.load(),
        "Concurrent request insertion");

    Check(index.Size() == 10000,
        "All concurrent requests preserved");

    index.Clear();

    Check(index.Size() == 0,
        "Clear concurrent RequestIndex");
}