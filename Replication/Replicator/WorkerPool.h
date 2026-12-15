#pragma once

#include "../Common/Protocol.h"
#include "../Common/Types.h"
#include "../Networking/SocketUtils.h"
#include "../DataStructures/RingBuffer.h"

#include <thread>
#include <mutex>
#include <condition_variable>
#include <cstddef>
#include <cstdint>

enum class MessageSource
{
    LOCAL,
    PEER
};

struct WorkItem
{
    Message message;
    MessageSource source;
    SOCKET sourceSocket;
    ConnectionGeneration generation;
};

using WorkHandler = void (*)(
    const WorkItem& item,
    void* context);

class WorkerPool
{
private:
    struct Worker
    {
        RingBuffer<WorkItem> queue;
        std::thread thread;
        std::mutex mutex;
        std::condition_variable condition;
        bool stopping;

        explicit Worker(std::size_t capacity)
            : queue(capacity),
            stopping(false)
        {
        }
    };

    Worker** workers;

    std::size_t workerCount;

    WorkHandler handler;
    void* handlerContext;

    mutable std::mutex lifecycleMutex;

    bool running;

    void WorkerLoop(Worker& worker);

    std::size_t GetWorkerIndex(
        ProcessId processId) const;

public:
    // Creates a fixed-size pool of workers.
    explicit WorkerPool(
        std::size_t workerCount = Config::WORKER_COUNT,
        std::size_t queueCapacity =
        Config::WORKER_QUEUE_CAPACITY);

    // Stops workers and releases allocated resources.
    ~WorkerPool();

    WorkerPool(const WorkerPool&) = delete;
    WorkerPool& operator=(const WorkerPool&) = delete;

    // Starts workers with the specified message handler.
    bool Start(
        WorkHandler handler,
        void* context);

    // Submits a message without waiting for queue space.
    bool Submit(const WorkItem& item);

    // Stops accepting work and processes queued messages.
    void Stop();

    // Checks whether the worker pool accepts new work.
    bool IsRunning() const;

    // Returns the number of configured workers.
    std::size_t GetWorkerCount() const;

    // Returns the total number of queued messages.
    std::size_t GetQueuedCount() const;
};
