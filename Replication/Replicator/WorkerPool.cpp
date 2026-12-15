#include "WorkerPool.h"

#include <functional>
#include <stdexcept>
#include <exception>

WorkerPool::WorkerPool(
    std::size_t workerCount,
    std::size_t queueCapacity)
    : workers(nullptr),
    workerCount(workerCount),
    handler(nullptr),
    handlerContext(nullptr),
    running(false)
{
    if (workerCount == 0 || queueCapacity == 0)
    {
        throw std::invalid_argument(
            "Invalid worker pool configuration.");
    }

    workers = new Worker * [workerCount]();

    try
    {
        for (std::size_t i = 0; i < workerCount; i++)
        {
            workers[i] = new Worker(queueCapacity);
        }
    }
    catch (...)
    {
        for (std::size_t i = 0; i < workerCount; i++)
        {
            delete workers[i];
        }

        delete[] workers;

        throw;
    }
}

WorkerPool::~WorkerPool()
{
    Stop();

    for (std::size_t i = 0; i < workerCount; i++)
    {
        delete workers[i];
    }

    delete[] workers;
}

std::size_t WorkerPool::GetWorkerIndex(
    ProcessId processId) const
{
    return static_cast<std::uint32_t>(
        processId) % workerCount;
}

bool WorkerPool::Start(
    WorkHandler handler,
    void* context)
{
    std::lock_guard<std::mutex> lock(lifecycleMutex);

    if (running || handler == nullptr)
    {
        return false;
    }

    this->handler = handler;
    handlerContext = context;

    for (std::size_t i = 0; i < workerCount; i++)
    {
        workers[i]->stopping = false;
    }

    try
    {
        for (std::size_t i = 0; i < workerCount; i++)
        {
            Worker* worker = workers[i];

            worker->thread = std::thread(
                &WorkerPool::WorkerLoop,
                this,
                std::ref(*worker));
        }
    }
    catch (...)
    {
        for (std::size_t i = 0; i < workerCount; i++)
        {
            Worker& worker = *workers[i];

            {
                std::lock_guard<std::mutex> workerLock(
                    worker.mutex);

                worker.stopping = true;
            }

            worker.condition.notify_all();
        }

        for (std::size_t i = 0; i < workerCount; i++)
        {
            if (workers[i]->thread.joinable())
            {
                workers[i]->thread.join();
            }
        }

        this->handler = nullptr;
        handlerContext = nullptr;

        return false;
    }

    running = true;

    return true;
}

bool WorkerPool::Submit(const WorkItem& item)
{
    std::lock_guard<std::mutex> lock(lifecycleMutex);

    if (!running)
    {
        return false;
    }

    std::size_t index =
        GetWorkerIndex(item.message.header.processId);

    Worker& worker = *workers[index];

    {
        std::lock_guard<std::mutex> workerLock(
            worker.mutex);

        if (worker.stopping ||
            !worker.queue.TryPush(item))
        {
            return false;
        }
    }

    worker.condition.notify_one();

    return true;
}

void WorkerPool::WorkerLoop(Worker& worker)
{
    while (true)
    {
        WorkItem item = {};

        {
            std::unique_lock<std::mutex> lock(
                worker.mutex);

            worker.condition.wait(
                lock,
                [&worker]()
                {
                    return worker.stopping ||
                        !worker.queue.IsEmpty();
                });

            if (worker.stopping &&
                worker.queue.IsEmpty())
            {
                return;
            }

            if (!worker.queue.TryPop(item))
            {
                continue;
            }
        }

        handler(item, handlerContext);
    }
}

void WorkerPool::Stop()
{
    {
        std::lock_guard<std::mutex> lock(
            lifecycleMutex);

        if (!running)
        {
            return;
        }

        running = false;

        for (std::size_t i = 0; i < workerCount; i++)
        {
            Worker& worker = *workers[i];

            {
                std::lock_guard<std::mutex> workerLock(
                    worker.mutex);

                worker.stopping = true;
            }

            worker.condition.notify_all();
        }
    }

    for (std::size_t i = 0; i < workerCount; i++)
    {
        if (workers[i]->thread.joinable())
        {
            workers[i]->thread.join();
        }
    }

    {
        std::lock_guard<std::mutex> lock(
            lifecycleMutex);

        handler = nullptr;
        handlerContext = nullptr;
    }
}

bool WorkerPool::IsRunning() const
{
    std::lock_guard<std::mutex> lock(lifecycleMutex);

    return running;
}

std::size_t WorkerPool::GetWorkerCount() const
{
    return workerCount;
}

std::size_t WorkerPool::GetQueuedCount() const
{
    std::size_t count = 0;

    for (std::size_t i = 0; i < workerCount; i++)
    {
        count += workers[i]->queue.Size();
    }

    return count;
}
