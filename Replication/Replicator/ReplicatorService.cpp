#include "ReplicatorService.h"

#include "../Common/Config.h"

#include <memory>
#include <new>

ReplicatorService::ReplicatorService(
    ReplicatorId replicatorId,
    const std::wstring& processExecutablePath)
    : replicatorId(replicatorId),
    workers(
        Config::WORKER_COUNT,
        Config::WORKER_QUEUE_CAPACITY),
    registrationHandler(
        registry,
        SendLocal,
        SendPeer,
        StartLocalProcess,
        this,
        RegisterLocalProcess),
    replicationHandler(
        replicatorId,
        registry,
        pendingIndex,
        seenIndex,
        holdbackIndex,
        deviceIndex,
        SendLocal,
        SendPeer,
        this),
    queryHandler(
        replicatorId,
        registry,
        requestIndex,
        deviceIndex,
        SendLocal,
        SendPeer,
        this),
    localIO(
        registry,
        workers),
    peerIO(
        replicatorId,
        workers,
        pendingIndex,
        replicationHandler,
        PeerConnectionChanged,
        this),
    supervisor(
        replicatorId,
        registry,
        registrationHandler,
        processExecutablePath),
    running(false),
    nextRegistrationCheck(
        std::chrono::steady_clock::now())
{
}

ReplicatorService::~ReplicatorService()
{
    Stop();
}

bool ReplicatorService::Start()
{
    if (running.load())
    {
        return false;
    }

    if (replicatorId != ReplicatorId::FIRST &&
        replicatorId != ReplicatorId::SECOND)
    {
        return false;
    }

    running.store(true);

    if (!workers.Start(DispatchWork, this))
    {
        Stop();

        return false;
    }

    if (!supervisor.Start())
    {
        Stop();

        return false;
    }

    std::uint16_t localPort =
        replicatorId == ReplicatorId::FIRST
        ? Config::REPLICATOR_1_LOCAL_PORT
        : Config::REPLICATOR_2_LOCAL_PORT;

    if (!localIO.Start(localPort))
    {
        Stop();

        return false;
    }

    if (!peerIO.Start())
    {
        Stop();

        return false;
    }

    nextRegistrationCheck =
        std::chrono::steady_clock::now();

    return true;
}

void ReplicatorService::Stop()
{
    if (!running.exchange(false))
    {
        return;
    }

    peerIO.Stop();

    localIO.Stop();

    workers.Stop();

    supervisor.Stop();

    registry.ResetRemoteState();
}

void ReplicatorService::DispatchWork(
    const WorkItem& item,
    void* context)
{
    auto* service =
        static_cast<ReplicatorService*>(context);

    if (service == nullptr)
    {
        return;
    }

    service->HandleWork(item);
}

bool ReplicatorService::SendLocal(
    SOCKET socket,
    ConnectionGeneration generation,
    const Message& message,
    void* context)
{
    auto* service =
        static_cast<ReplicatorService*>(context);

    if (service == nullptr ||
        !service->running.load())
    {
        return false;
    }

    return service->localIO.QueueResponse(
        socket,
        generation,
        message);
}

bool ReplicatorService::SendPeer(
    const Message& message,
    void* context)
{
    auto* service =
        static_cast<ReplicatorService*>(context);

    if (service == nullptr ||
        !service->running.load())
    {
        return false;
    }

    return service->peerIO.QueueMessage(message);
}

bool ReplicatorService::RegisterLocalProcess(
    const WorkItem& item,
    void* context)
{
    auto* service =
        static_cast<ReplicatorService*>(context);

    if (service == nullptr ||
        !service->running.load())
    {
        return false;
    }

    return service->localIO
        .RegisterCurrentConnection(item);
}

bool ReplicatorService::StartLocalProcess(
    ProcessId processId,
    void* context)
{
    auto* service =
        static_cast<ReplicatorService*>(context);

    if (service == nullptr ||
        !service->running.load())
    {
        return false;
    }

    return service->supervisor.StartProcess(
        processId);
}

void ReplicatorService::PeerConnectionChanged(
    bool connected,
    ConnectionGeneration generation,
    void* context)
{
    auto* service =
        static_cast<ReplicatorService*>(context);

    if (service == nullptr)
    {
        return;
    }

    service->HandlePeerConnection(
        connected,
        generation);
}

void ReplicatorService::HandleWork(
    const WorkItem& item)
{
    if (!running.load() ||
        !Protocol::ValidateHeader(
            item.message.header))
    {
        return;
    }

    MessageType type =
        item.message.header.type;

    if (item.source == MessageSource::LOCAL)
    {
        switch (type)
        {
        case MessageType::REGISTER_PROCESS:
            registrationHandler.Handle(item);
            break;

        case MessageType::SEND_DATA:
            replicationHandler.Handle(item);
            break;

        case MessageType::GET_DEVICE_NUMBERS:
        case MessageType::GET_DATA:
            queryHandler.Handle(item);
            break;

        default:
            break;
        }

        return;
    }

    if (item.source != MessageSource::PEER)
    {
        return;
    }

    std::lock_guard<std::mutex> lock(
        peerStateMutex);

    if (!running.load() ||
        !peerIO.IsConnected() ||
        item.generation == 0 ||
        item.generation != peerIO.GetGeneration())
    {
        return;
    }

    switch (type)
    {
    case MessageType::REGISTER_PROCESS:
    case MessageType::START_PROCESS:
    case MessageType::START_PROCESS_RESULT:
        registrationHandler.Handle(item);
        break;

    case MessageType::DATA:
    case MessageType::DATA_ACK:
        replicationHandler.Handle(item);
        break;

    case MessageType::GET_DEVICE_NUMBERS:
    case MessageType::DEVICE_NUMBERS_RESULT:
    case MessageType::GET_DATA:
    case MessageType::GET_DATA_RESULT:
    case MessageType::ERROR_RESPONSE:
        queryHandler.Handle(item);
        break;

    default:
        break;
    }
}

void ReplicatorService::HandlePeerConnection(
    bool connected,
    ConnectionGeneration generation)
{
    std::lock_guard<std::mutex> lock(
        peerStateMutex);

    if (connected &&
        generation != peerIO.GetGeneration())
    {
        return;
    }

    registry.ResetRemoteState();
}

void ReplicatorService::SynchronizeProcesses()
{
    std::lock_guard<std::mutex> lock(
        peerStateMutex);

    if (!running.load() ||
        !peerIO.IsConnected())
    {
        return;
    }

    std::size_t capacity = registry.Size();

    if (capacity == 0)
    {
        return;
    }

    std::unique_ptr<ProcessId[]> processIds(
        new (std::nothrow) ProcessId[capacity]);

    if (processIds == nullptr)
    {
        return;
    }

    std::size_t count =
        registry.GetLocalProcessIds(
            processIds.get(),
            capacity);

    if (count > capacity)
    {
        return;
    }

    for (std::size_t i = 0; i < count; ++i)
    {
        ProcessId processId = processIds[i];

        if (!registry.IsLocalRegistered(
            processId))
        {
            continue;
        }

        registrationHandler.AnnounceLocalProcess(
            processId);

        if (!registry.IsRemoteRegistered(
            processId))
        {
            registry.ClearStartRequest(
                processId);

            registrationHandler.EnsureRemoteProcess(
                processId);
        }
    }
}

void ReplicatorService::Tick()
{
    if (!running.load())
    {
        return;
    }

    queryHandler.ProcessTimeouts();

    auto now =
        std::chrono::steady_clock::now();

    if (now >= nextRegistrationCheck)
    {
        nextRegistrationCheck =
            now + std::chrono::milliseconds(
                Config::RECONNECT_INTERVAL_MS);

        SynchronizeProcesses();
    }
}

bool ReplicatorService::IsRunning() const
{
    return running.load();
}

bool ReplicatorService::IsPeerConnected() const
{
    return peerIO.IsConnected();
}

ReplicatorId ReplicatorService::GetReplicatorId() const
{
    return replicatorId;
}

std::size_t ReplicatorService::GetLocalConnectionCount() const
{
    return localIO.GetConnectionCount();
}

std::size_t ReplicatorService::GetPendingMessageCount() const
{
    return pendingIndex.Size();
}

std::size_t ReplicatorService::GetManagedProcessCount() const
{
    return supervisor.GetManagedProcessCount();
}

void ReplicatorService::RequestPeerReconnect()
{
    if (running.load())
    {
        peerIO.RequestReconnect();
    }
}

bool ReplicatorService::PausePeerFor(
    int durationMs)
{
    if (!running.load())
    {
        return false;
    }

    return peerIO.PauseConnectionFor(durationMs);
}