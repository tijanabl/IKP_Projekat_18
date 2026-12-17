#include "LocalIO.h"

#include <chrono>
#include <memory>
#include <new>

std::size_t LocalIO::HashSocket(
    const SOCKET& socket)
{
    return static_cast<std::size_t>(socket);
}

LocalIO::LocalIO(
    ProcessRegistry& registry,
    WorkerPool& workers)
    : registry(registry),
    workers(workers),
    listener(INVALID_SOCKET),
    connections(1024, HashSocket),
    running(false),
    nextGeneration(1)
{
}

LocalIO::~LocalIO()
{
    Stop();
}

bool LocalIO::Start(std::uint16_t port)
{
    if (running.load() ||
        port == 0 ||
        !workers.IsRunning())
    {
        return false;
    }

    listener = SocketUtils::CreateListener(
        "127.0.0.1",
        port);

    if (listener == INVALID_SOCKET)
    {
        return false;
    }

    if (!SocketUtils::SetNonBlocking(
        listener, true))
    {
        SocketUtils::CloseSocket(listener);

        return false;
    }

    running.store(true);

    try
    {
        ioThread = std::thread(
            &LocalIO::Run,
            this);
    }
    catch (...)
    {
        running.store(false);

        SocketUtils::CloseSocket(listener);

        return false;
    }

    return true;
}

void LocalIO::Stop()
{
    running.store(false);

    if (ioThread.joinable())
    {
        ioThread.join();
    }

    SocketUtils::CloseSocket(listener);

    std::lock_guard<std::mutex> lock(mutex);

    ClearConnections();
}

bool LocalIO::IsRunning() const
{
    return running.load();
}

std::size_t LocalIO::GetConnectionCount() const
{
    std::lock_guard<std::mutex> lock(mutex);

    return connections.Size();
}

void LocalIO::AcceptConnections()
{
    constexpr std::size_t maxAcceptPerCycle = 32;

    for (std::size_t i = 0;
        i < maxAcceptPerCycle;
        i++)
    {
        SOCKET socket =
            SocketUtils::AcceptClient(listener);

        if (socket == INVALID_SOCKET)
        {
            return;
        }

        if (!SocketUtils::SetNonBlocking(
            socket, true) ||
            !SocketUtils::SetNoDelay(
                socket, true))
        {
            SocketUtils::CloseSocket(socket);

            continue;
        }

        std::unique_ptr<LocalConnection> connection;

        try
        {
            connection =
                std::make_unique<LocalConnection>(
                    socket,
                    nextGeneration++);
        }
        catch (...)
        {
            SocketUtils::CloseSocket(socket);

            continue;
        }

        std::lock_guard<std::mutex> lock(mutex);

        if (!connections.Insert(
            socket,
            connection.get()))
        {
            continue;
        }

        if (!connectionSockets.PushBack(socket))
        {
            connections.Remove(socket);

            continue;
        }

        connection.release();
    }
}

bool LocalIO::ReceiveMessage(
    LocalConnection& connection)
{
    ReceiveFrame& frame =
        connection.GetReceiveFrame();

    FrameResult result =
        frame.Receive(connection.GetSocket());

    if (result == FrameResult::WOULD_BLOCK ||
        result == FrameResult::INCOMPLETE)
    {
        return true;
    }

    if (result != FrameResult::COMPLETE)
    {
        return false;
    }

    WorkItem item = {};

    if (!frame.GetMessage(item.message))
    {
        return false;
    }

    MessageType type =
        item.message.header.type;

    ProcessId processId =
        item.message.header.processId;

    if (processId <= 0)
    {
        return false;
    }

    if (type == MessageType::REGISTER_PROCESS)
    {
        if (item.message.header.payloadSize != 0 ||
            !connection.BindProcess(processId))
        {
            return false;
        }
    }
    else
    {
        if (connection.GetProcessId() != processId)
        {
            return false;
        }

        if (type != MessageType::SEND_DATA &&
            type != MessageType::GET_DEVICE_NUMBERS &&
            type != MessageType::GET_DATA)
        {
            return false;
        }
    }

    item.source = MessageSource::LOCAL;

    item.sourceSocket =
        connection.GetSocket();

    item.generation =
        connection.GetGeneration();

    if (!workers.Submit(item))
    {
        return true;
    }

    frame.Reset();

    return true;
}

void LocalIO::RemoveConnection(SOCKET socket)
{
    LocalConnection** entry =
        connections.Find(socket);

    if (entry == nullptr)
    {
        return;
    }

    LocalConnection* connection = *entry;

    ProcessId processId =
        connection->GetProcessId();

    if (processId > 0)
    {
        registry.UnregisterLocal(
            processId,
            socket,
            connection->GetGeneration());
    }

    connections.Remove(socket);

    connectionSockets.Remove(socket);

    delete connection;
}

void LocalIO::CollectSocket(
    const SOCKET& socket,
    void* context)
{
    auto* sockets =
        static_cast<LinkedList<SOCKET>*>(context);

    sockets->PushBack(socket);
}

void LocalIO::ProcessConnections()
{
    std::lock_guard<std::mutex> lock(mutex);

    LinkedList<SOCKET> sockets;

    connectionSockets.ForEach(
        CollectSocket,
        &sockets);

    SOCKET socket = INVALID_SOCKET;

    while (sockets.PopFront(socket))
    {
        LocalConnection** entry =
            connections.Find(socket);

        if (entry == nullptr)
        {
            continue;
        }

        LocalConnection* connection = *entry;

        if (!ReceiveMessage(*connection))
        {
            RemoveConnection(socket);

            continue;
        }

        if (!connection->HasOutgoing())
        {
            continue;
        }

        FrameResult result =
            connection->FlushOutgoing();

        if (result == FrameResult::CLOSED ||
            result == FrameResult::SOCKET_FAILURE ||
            result == FrameResult::INVALID_FRAME)
        {
            RemoveConnection(socket);
        }
    }
}

void LocalIO::ClearConnections()
{
    SOCKET socket = INVALID_SOCKET;

    while (connectionSockets.PopFront(socket))
    {
        LocalConnection** entry =
            connections.Find(socket);

        if (entry == nullptr)
        {
            continue;
        }

        LocalConnection* connection = *entry;

        ProcessId processId =
            connection->GetProcessId();

        if (processId > 0)
        {
            registry.UnregisterLocal(
                processId,
                socket,
                connection->GetGeneration());
        }

        delete connection;

        connections.Remove(socket);
    }

    connections.Clear();
}

bool LocalIO::RegisterCurrentConnection(
    const WorkItem& item)
{
    std::lock_guard<std::mutex> lock(mutex);

    if (!running.load() ||
        item.source != MessageSource::LOCAL ||
        item.message.header.type !=
        MessageType::REGISTER_PROCESS ||
        item.generation == 0 ||
        item.message.header.payloadSize != 0)
    {
        return false;
    }

    LocalConnection** entry =
        connections.Find(item.sourceSocket);

    if (entry == nullptr || *entry == nullptr)
    {
        return false;
    }

    LocalConnection* connection = *entry;

    ProcessId processId =
        item.message.header.processId;

    if (processId <= 0 ||
        connection->GetGeneration() != item.generation ||
        connection->GetProcessId() != processId)
    {
        return false;
    }

    return registry.RegisterLocal(
        processId,
        item.sourceSocket,
        item.generation);
}

bool LocalIO::QueueResponse(
    SOCKET socket,
    ConnectionGeneration generation,
    const Message& message)
{
    if (!running.load())
    {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex);

    LocalConnection** entry =
        connections.Find(socket);

    if (entry == nullptr)
    {
        return false;
    }

    LocalConnection* connection = *entry;

    if (connection->GetGeneration() != generation)
    {
        return false;
    }

    return connection->QueueResponse(message);
}

void LocalIO::Run()
{
    while (running.load())
    {
        AcceptConnections();

        ProcessConnections();

        std::this_thread::sleep_for(
            std::chrono::milliseconds(1));
    }
}
