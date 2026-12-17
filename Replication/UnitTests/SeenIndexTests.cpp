#include "TestUtils.h"
#include "Tests.h"
#include "../Replicator/SeenIndex.h"

#include <thread>
#include <atomic>

void TestSeenIndex()
{
    SeenIndex index(16);

    Check(index.Size() == 0,
        "Initially empty SeenIndex");

    Check(!index.Contains(105),
        "Unknown message");

    Check(index.MarkSeen(105),
        "Mark message as seen");

    Check(index.Contains(105),
        "Recognize seen message");

    Check(!index.MarkSeen(105),
        "Reject duplicate message");

    Check(index.Size() == 1,
        "Duplicate does not increase size");

    Check(index.MarkSeen(121),
        "Insert message with hash collision");

    Check(index.Contains(105) &&
        index.Contains(121),
        "Both messages preserved");

    Check(index.MarkSeen(4294967296ULL),
        "Insert 64-bit message ID");

    Check(index.Contains(4294967296ULL),
        "Find 64-bit message ID");

    Check(index.Size() == 3,
        "Correct SeenIndex size");

    Check(index.UnmarkSeen(105),
        "Remove message after failed storage");

    Check(!index.Contains(105),
        "Removed message is no longer marked");

    Check(index.Size() == 2,
        "Correct size after removing message");

    Check(!index.UnmarkSeen(105),
        "Reject removing unknown message");

    Check(index.Contains(121),
        "Preserve other message identifiers");

    Check(index.MarkSeen(105),
        "Allow message to be processed again");

    Check(index.Size() == 3,
        "Correct size after marking message again");

    index.Clear();

    Check(index.Size() == 0,
        "Clear SeenIndex");

    Check(!index.Contains(105),
        "Message removed after clear");

    Check(index.MarkSeen(105),
        "Reuse SeenIndex after clear");
}

void TestSeenIndexConcurrency()
{
    SeenIndex index;

    std::atomic<int> inserted(0);

    auto worker = [&index, &inserted]()
        {
            for (std::uint64_t id = 1; id <= 10000; id++)
            {
                if (index.MarkSeen(id))
                {
                    inserted.fetch_add(1);
                }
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

    Check(index.Size() == 10000,
        "Correct concurrent SeenIndex size");

    Check(inserted.load() == 10000,
        "No duplicate concurrent insertions");

    bool allFound = true;

    for (std::uint64_t id = 1; id <= 10000; id++)
    {
        if (!index.Contains(id))
        {
            allFound = false;
            break;
        }
    }

    Check(allFound,
        "All concurrent messages preserved");
}