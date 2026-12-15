#include "ProcessRegistry.h"

std::size_t ProcessRegistry::HashProcessId(
    const ProcessId& processId)
{
    return static_cast<std::uint32_t>(processId);
}

ProcessRegistry::ProcessRegistry(
    std::size_t capacity)
    : processes(capacity, HashProcessId)
{
}

ProcessInfo* ProcessRegistry::GetOrCreate(
    ProcessId processId)
{
    ProcessInfo* existing =
        processes.Find(processId);

    if (existing != nullptr)
    {
        return existing;
    }

    ProcessInfo info = {};

    info.processId = processId;
    info.localSocket = INVALID_SOCKET;
    info.localRegistered = false;
    info.remoteRegistered = false;
    info.startRequested = false;
    info.localGeneration = 0;

    if (!processes.Insert(processId, info))
    {
        return nullptr;
    }

    if (!processIds.PushBack(processId))
    {
        processes.Remove(processId);

        return nullptr;
    }

    return processes.Find(processId);
}

bool ProcessRegistry::RegisterLocal(
    ProcessId processId,
    SOCKET socket,
    ConnectionGeneration generation)
{
    if (processId <= 0 ||
        socket == INVALID_SOCKET ||
        generation == 0)
    {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex);

    ProcessInfo* info = GetOrCreate(processId);

    if (info == nullptr ||
        info->localRegistered ||
        generation <= info->localGeneration)
    {
        return false;
    }

    info->localSocket = socket;
    info->localRegistered = true;
    info->localGeneration = generation;

    return true;
}

bool ProcessRegistry::UnregisterLocal(
    ProcessId processId,
    SOCKET socket,
    ConnectionGeneration generation)
{
    std::lock_guard<std::mutex> lock(mutex);

    ProcessInfo* info = processes.Find(processId);

    if (info == nullptr ||
        !info->localRegistered ||
        info->localSocket != socket ||
        info->localGeneration != generation)
    {
        return false;
    }

    info->localSocket = INVALID_SOCKET;
    info->localRegistered = false;
    info->startRequested = false;

    return true;
}

bool ProcessRegistry::SetRemoteRegistered(
    ProcessId processId,
    bool registered)
{
    if (processId <= 0)
    {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex);

    ProcessInfo* info = registered
        ? GetOrCreate(processId)
        : processes.Find(processId);

    if (info == nullptr)
    {
        return false;
    }

    info->remoteRegistered = registered;
    info->startRequested = false;

    return true;
}

bool ProcessRegistry::TryRequestRemoteStart(
    ProcessId processId)
{
    std::lock_guard<std::mutex> lock(mutex);

    ProcessInfo* info = processes.Find(processId);

    if (info == nullptr ||
        !info->localRegistered ||
        info->remoteRegistered ||
        info->startRequested)
    {
        return false;
    }

    info->startRequested = true;

    return true;
}

bool ProcessRegistry::ClearStartRequest(
    ProcessId processId)
{
    std::lock_guard<std::mutex> lock(mutex);

    ProcessInfo* info = processes.Find(processId);

    if (info == nullptr ||
        !info->startRequested)
    {
        return false;
    }

    info->startRequested = false;

    return true;
}

bool ProcessRegistry::Find(
    ProcessId processId,
    ProcessInfo& info) const
{
    std::lock_guard<std::mutex> lock(mutex);

    const ProcessInfo* existing =
        processes.Find(processId);

    if (existing == nullptr)
    {
        return false;
    }

    info = *existing;

    return true;
}

bool ProcessRegistry::IsLocalRegistered(
    ProcessId processId) const
{
    std::lock_guard<std::mutex> lock(mutex);

    const ProcessInfo* info =
        processes.Find(processId);

    return info != nullptr &&
        info->localRegistered;
}

bool ProcessRegistry::IsRemoteRegistered(
    ProcessId processId) const
{
    std::lock_guard<std::mutex> lock(mutex);

    const ProcessInfo* info =
        processes.Find(processId);

    return info != nullptr &&
        info->remoteRegistered;
}

std::size_t ProcessRegistry::GetLocalProcessIds(
    ProcessId* destination,
    std::size_t destinationCapacity) const
{
    if (destination == nullptr ||
        destinationCapacity == 0)
    {
        return 0;
    }

    std::lock_guard<std::mutex> lock(mutex);

    struct Context
    {
        const HashMap<ProcessId, ProcessInfo>* processes;
        ProcessId* destination;
        std::size_t capacity;
        std::size_t count;
    };

    Context context = {
        &processes,
        destination,
        destinationCapacity,
        0
    };

    processIds.ForEach(
        [](const ProcessId& id, void* rawContext)
        {
            Context* context =
                static_cast<Context*>(rawContext);

            if (context->count >= context->capacity)
            {
                return;
            }

            const ProcessInfo* info =
                context->processes->Find(id);

            if (info != nullptr &&
                info->localRegistered)
            {
                context->destination[
                    context->count++] = id;
            }
        },
        &context);

    return context.count;
}

void ProcessRegistry::ResetRemoteState()
{
    std::lock_guard<std::mutex> lock(mutex);

    processIds.ForEach(
        [](const ProcessId& id, void* context)
        {
            auto* map = static_cast<
                HashMap<ProcessId, ProcessInfo>*>(
                    context);

            ProcessInfo* info = map->Find(id);

            if (info != nullptr)
            {
                info->remoteRegistered = false;
                info->startRequested = false;
            }
        },
        &processes);
}

std::size_t ProcessRegistry::Size() const
{
    std::lock_guard<std::mutex> lock(mutex);

    return processes.Size();
}

void ProcessRegistry::Clear()
{
    std::lock_guard<std::mutex> lock(mutex);

    processes.Clear();
    processIds.Clear();
}
