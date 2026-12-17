#include "TestUtils.h"
#include "Tests.h"
#include "../Replicator/HoldbackIndex.h"

#include <thread>
#include <atomic>

void TestHoldbackIndex()
{
    HoldbackIndex index(16);

    int data = 300;

    Check(index.Size() == 0,
        "Initially empty HoldbackIndex");

    Check(index.Add(1, 3, 103, &data, sizeof(data)),
        "Store out-of-order message");

    Check(index.Contains(1, 3),
        "Stored holdback message exists");

    Check(!index.Contains(1, 2),
        "Missing sequence number");

    Check(!index.Add(1, 3, 103, &data, sizeof(data)),
        "Reject duplicate holdback message");

    Check(index.Add(2, 3, 203, &data, sizeof(data)),
        "Same sequence for different process");

    Check(index.Size() == 2,
        "Correct HoldbackIndex size");

    Check(!index.Add(1, 4, 104, nullptr, 10),
        "Reject invalid holdback data");

    data = 400;

    Check(index.Add(1, 4, 104, &data, sizeof(data)),
        "Store next out-of-order message");

    data = 999;

    int buffer = 0;
    size_t dataSize = 0;
    std::uint64_t messageId = 0;

    Check(!index.Take(
        1, 2, &buffer, sizeof(buffer),
        dataSize, messageId),
        "Cannot take missing message");

    Check(!index.Take(
        1, 3, &buffer, 1,
        dataSize, messageId),
        "Reject insufficient destination");

    Check(index.Contains(1, 3),
        "Message preserved after failed take");

    Check(index.Peek(
        1, 3, &buffer, sizeof(buffer),
        dataSize, messageId),
        "Peek buffered message");

    Check(buffer == 300 &&
        messageId == 103 &&
        dataSize == sizeof(int),
        "Peek returns correct message data");

    Check(index.Contains(1, 3),
        "Peek preserves buffered message");

    Check(index.Size() == 3,
        "Peek does not change index size");

    Check(!index.Peek(
        1, 3, &buffer, 1,
        dataSize, messageId),
        "Reject insufficient peek buffer");

    Check(!index.Remove(1, 3, 999),
        "Reject removal with incorrect message ID");

    Check(index.Contains(1, 3),
        "Preserve message after failed removal");

    Check(index.Add(
        3, 7, 307, &data, sizeof(data)),
        "Add message for removal test");

    Check(index.Remove(3, 7, 307),
        "Remove successfully processed message");

    Check(!index.Contains(3, 7),
        "Processed message no longer buffered");

    Check(!index.Remove(3, 7, 307),
        "Reject repeated message removal");

    Check(index.Size() == 3,
        "Correct size after explicit removal");

    Check(index.Take(
        1, 3, &buffer, sizeof(buffer),
        dataSize, messageId),
        "Take expected message");

    Check(buffer == 300 &&
        messageId == 103 &&
        dataSize == sizeof(int),
        "Original holdback data preserved");

    Check(!index.Contains(1, 3),
        "Taken message removed");

    Check(index.Take(
        1, 4, &buffer, sizeof(buffer),
        dataSize, messageId),
        "Take next message");

    Check(buffer == 400 && messageId == 104,
        "Correct next message data");

    Check(index.Contains(2, 3),
        "Other process message preserved");

    Check(index.Size() == 1,
        "Correct size after taking messages");

    index.Clear();

    Check(index.Size() == 0,
        "Clear HoldbackIndex");

    Check(!index.Contains(2, 3),
        "Messages removed after clear");

    Check(index.Add(1, 5, 105, &data, sizeof(data)),
        "Reuse HoldbackIndex after clear");
}

void TestHoldbackIndexConcurrency()
{
    HoldbackIndex index;

    int data = 100;

    Check(index.Add(1, 5, 105, &data, sizeof(data)),
        "Add concurrent holdback message");

    std::atomic<int> successfulTakes(0);

    auto worker = [&index, &successfulTakes]()
        {
            int buffer = 0;
            size_t dataSize = 0;
            std::uint64_t messageId = 0;

            if (index.Take(
                1, 5, &buffer, sizeof(buffer),
                dataSize, messageId))
            {
                successfulTakes.fetch_add(1);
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

    Check(successfulTakes.load() == 1,
        "Only one thread can take message");

    Check(index.Size() == 0,
        "Concurrent holdback message removed");
}