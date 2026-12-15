#include "../Replicator/WorkerPool.h"
#include "TestUtils.h"
#include "Tests.h"

#include <atomic>
#include <chrono>
#include <thread>
#include <stdexcept>

namespace
{
    constexpr int TestProcessCount = 10;
    constexpr int MessagesPerProcess = 1000;

    struct WorkerTestContext
    {
        std::atomic<int> processed{ 0 };
        std::atomic<bool> invalidOrder{ false };

        SequenceNumber lastSequence[
            TestProcessCount + 1] = {};

            std::thread::id threadIds[
                TestProcessCount + 1] = {};
    };

    WorkItem CreateWorkItem(
        ProcessId processId,
        SequenceNumber sequence)
    {
        WorkItem item = {};

        Protocol::InitializeMessage(
            item.message,
            MessageType::DATA);

        item.message.header.processId = processId;
        item.message.header.sequenceNumber = sequence;

        item.source = MessageSource::LOCAL;
        item.sourceSocket = INVALID_SOCKET;
        item.generation = 1;

        return item;
    }

    void HandleTestWork(
        const WorkItem& item,
        void* rawContext)
    {
        auto* context =
            static_cast<WorkerTestContext*>(
                rawContext);

        ProcessId id =
            item.message.header.processId;

        SequenceNumber sequence =
            item.message.header.sequenceNumber;

        if (id <= 0 || id > TestProcessCount)
        {
            context->invalidOrder.store(true);
            return;
        }

        if (sequence != context->lastSequence[id] + 1)
        {
            context->invalidOrder.store(true);
        }

        context->lastSequence[id] = sequence;

        std::thread::id currentThread =
            std::this_thread::get_id();

        if (context->threadIds[id] ==
            std::thread::id())
        {
            context->threadIds[id] = currentThread;
        }
        else if (context->threadIds[id] != currentThread)
        {
            context->invalidOrder.store(true);
        }

        context->processed.fetch_add(1);
    }

    struct BlockingTestContext
    {
        std::atomic<bool> entered{ false };
        std::atomic<bool> released{ false };
        std::atomic<int> processed{ 0 };
    };

    void HandleBlockingWork(
        const WorkItem& item,
        void* rawContext)
    {
        auto* context =
            static_cast<BlockingTestContext*>(
                rawContext);

        context->entered.store(true);

        while (!context->released.load())
        {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(1));
        }

        context->processed.fetch_add(1);
    }
}

void TestWorkerPool()
{
    WorkerPool pool(4, 16);

    WorkerTestContext context;

    Check(
        pool.GetWorkerCount() == 4,
        "Correct worker count");

    Check(
        !pool.IsRunning(),
        "New worker pool is stopped");

    WorkItem item = CreateWorkItem(1, 1);

    Check(
        !pool.Submit(item),
        "Reject work before pool starts");

    Check(
        !pool.Start(nullptr, nullptr),
        "Reject missing work handler");

    Check(
        pool.Start(HandleTestWork, &context),
        "Start worker pool");

    Check(
        pool.IsRunning(),
        "Worker pool is running");

    Check(
        !pool.Start(HandleTestWork, &context),
        "Reject duplicate pool start");

    Check(
        pool.Submit(item),
        "Submit first work item");

    pool.Stop();

    Check(
        !pool.IsRunning(),
        "Worker pool stops");

    Check(
        context.processed.load() == 1,
        "Stop processes accepted work");

    Check(
        pool.GetQueuedCount() == 0,
        "No queued work after stop");

    Check(
        !pool.Submit(item),
        "Reject work after pool stops");

    pool.Stop();

    Check(
        !pool.IsRunning(),
        "Repeated stop is safe");

    Check(
        pool.Start(HandleTestWork, &context),
        "Restart worker pool");

    Check(
        pool.Submit(CreateWorkItem(1, 2)),
        "Submit work after restart");

    pool.Stop();

    Check(
        context.processed.load() == 2,
        "Process work after restart");

    bool exceptionThrown = false;

    try
    {
        WorkerPool invalid(0, 16);
    }
    catch (const std::invalid_argument&)
    {
        exceptionThrown = true;
    }

    Check(
        exceptionThrown,
        "Reject zero worker count");
}

void TestWorkerPoolFullQueue()
{
    BlockingTestContext context;

    WorkerPool pool(1, 2);

    Check(
        pool.Start(HandleBlockingWork, &context),
        "Start single worker pool");

    Check(
        pool.Submit(CreateWorkItem(1, 1)),
        "Submit active work item");

    auto deadline =
        std::chrono::steady_clock::now() +
        std::chrono::seconds(5);

    while (!context.entered.load() &&
        std::chrono::steady_clock::now() < deadline)
    {
        std::this_thread::yield();
    }

    Check(
        context.entered.load(),
        "Worker begins processing");

    Check(
        pool.Submit(CreateWorkItem(1, 2)),
        "Fill first queue position");

    Check(
        pool.Submit(CreateWorkItem(1, 3)),
        "Fill second queue position");

    Check(
        pool.GetQueuedCount() == 2,
        "Worker queue is full");

    Check(
        !pool.Submit(CreateWorkItem(1, 4)),
        "Reject work when queue is full");

    context.released.store(true);

    pool.Stop();

    Check(
        context.processed.load() == 3,
        "Process all accepted work items");

    Check(
        pool.GetQueuedCount() == 0,
        "Drain full queue during shutdown");
}

void TestWorkerPoolConcurrency()
{
    WorkerTestContext context;

    WorkerPool pool(4, 128);

    Check(
        pool.Start(HandleTestWork, &context),
        "Start concurrent worker pool");

    std::atomic<bool> submissionFailed{ false };

    std::thread producers[TestProcessCount];

    for (int i = 0; i < TestProcessCount; i++)
    {
        producers[i] = std::thread([&, i]()
            {
                ProcessId processId = i + 1;

                auto deadline =
                    std::chrono::steady_clock::now() +
                    std::chrono::seconds(30);

                for (int j = 1; j <= MessagesPerProcess; j++)
                {
                    WorkItem item =
                        CreateWorkItem(processId, j);

                    while (!pool.Submit(item))
                    {
                        if (std::chrono::steady_clock::now()
                            >= deadline)
                        {
                            submissionFailed.store(true);
                            return;
                        }

                        std::this_thread::yield();
                    }
                }
            });
    }

    for (int i = 0; i < TestProcessCount; i++)
    {
        producers[i].join();
    }

    pool.Stop();

    Check(
        !submissionFailed.load(),
        "Submit all concurrent work items");

    Check(
        context.processed.load() == 10000,
        "Process all 10000 work items");

    Check(
        !context.invalidOrder.load(),
        "Preserve per-process order and worker affinity");

    bool allComplete = true;

    for (int i = 1; i <= TestProcessCount; i++)
    {
        if (context.lastSequence[i] !=
            MessagesPerProcess)
        {
            allComplete = false;
            break;
        }
    }

    Check(
        allComplete,
        "No missing per-process messages");

    Check(
        context.threadIds[1] == context.threadIds[5] &&
        context.threadIds[2] == context.threadIds[6],
        "Matching process partitions use the same worker");

    Check(
        context.threadIds[1] != context.threadIds[2],
        "Different partitions use different workers");

    Check(
        pool.GetQueuedCount() == 0,
        "Concurrent worker queues are empty");
}
