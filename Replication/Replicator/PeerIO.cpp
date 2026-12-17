#include "PeerIO.h"

#include <cstdint>

PeerIO::PeerIO(
    ReplicatorId replicatorId,
    WorkerPool& workers,
    PendingIndex& pendingIndex,
    ReplicationHandler& replicationHandler,
    PeerConnectionHandler connectionHandler,
    void* context)
    : replicatorId(replicatorId),
    workers(workers),
    pendingIndex(pendingIndex),
    replicationHandler(replicationHandler),
    connectionHandler(connectionHandler),
    context(context),
    listener(INVALID_SOCKET),
    peerSocket(INVALID_SOCKET),
    outgoing(Config::PEER_QUEUE_CAPACITY),
    acknowledgments(Config::PEER_QUEUE_CAPACITY),
    running(false),
    connected(false),
    reconnectRequested(false),
    generation(0),
    sendingMessageId(0),
    connecting(false),
    nextConnectAttempt(
        std::chrono::steady_clock::now()),
    connectDeadline()
{
}

PeerIO::~PeerIO()
{
    Stop();
}

bool PeerIO::Start()
{
    if (running.load() ||
        !workers.IsRunning())
    {
        return false;
    }

    if (replicatorId != ReplicatorId::FIRST &&
        replicatorId != ReplicatorId::SECOND)
    {
        return false;
    }

    if (replicatorId == ReplicatorId::FIRST)
    {
        listener = SocketUtils::CreateListener(
            "127.0.0.1",
            Config::PEER_PORT);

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
    }

    reconnectRequested.store(false);

    nextConnectAttempt =
        std::chrono::steady_clock::now();

    running.store(true);

    try
    {
        ioThread = std::thread(
            &PeerIO::Run,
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

void PeerIO::Stop()
{
    running.store(false);

    if (ioThread.joinable())
    {
        ioThread.join();
    }

    SocketUtils::CloseSocket(listener);

    outgoing.Clear();
    acknowledgments.Clear();
}

bool PeerIO::IsRunning() const
{
    return running.load();
}

bool PeerIO::IsConnected() const
{
    return connected.load();
}

ConnectionGeneration PeerIO::GetGeneration() const
{
    return generation.load();
}

void PeerIO::RequestReconnect()
{
    reconnectRequested.store(true);
}

bool PeerIO::IsAllowedPeerMessage(
    MessageType type) const
{
    switch (type)
    {
    case MessageType::REGISTER_PROCESS:
    case MessageType::START_PROCESS:
    case MessageType::START_PROCESS_RESULT:
    case MessageType::DATA:
    case MessageType::DATA_ACK:
    case MessageType::GET_DEVICE_NUMBERS:
    case MessageType::DEVICE_NUMBERS_RESULT:
    case MessageType::GET_DATA:
    case MessageType::GET_DATA_RESULT:
    case MessageType::ERROR_RESPONSE:
        return true;

    default:
        return false;
    }
}

bool PeerIO::QueueMessage(
    const Message& message)
{
    if (!running.load() ||
        !connected.load())
    {
        return false;
    }

    if (!Protocol::ValidateHeader(
        message.header))
    {
        return false;
    }

    if (!IsAllowedPeerMessage(
        message.header.type))
    {
        return false;
    }

    if (message.header.type ==
        MessageType::DATA)
    {
        return false;
    }

    if (message.header.type ==
        MessageType::DATA_ACK)
    {
        if (!acknowledgments.TryPush(message.header))
        {
            RequestReconnect();

            return false;
        }

        return true;
    }

    return outgoing.TryPush(message);
}

void PeerIO::TryConnect()
{
    auto now =
        std::chrono::steady_clock::now();

    if (now < nextConnectAttempt)
    {
        return;
    }

    nextConnectAttempt =
        now + std::chrono::milliseconds(
            Config::RECONNECT_INTERVAL_MS);

    peerSocket =
        SocketUtils::CreateTcpSocket();

    if (peerSocket == INVALID_SOCKET)
    {
        return;
    }

    if (!SocketUtils::SetNonBlocking(
        peerSocket, true) ||
        !SocketUtils::SetNoDelay(
            peerSocket, true))
    {
        Disconnect();

        return;
    }

    sockaddr_in address = {};

    address.sin_family = AF_INET;

    address.sin_port =
        htons(Config::PEER_PORT);

    if (inet_pton(
        AF_INET,
        "127.0.0.1",
        &address.sin_addr) != 1)
    {
        Disconnect();

        return;
    }

    int result = connect(
        peerSocket,
        reinterpret_cast<sockaddr*>(&address),
        sizeof(address));

    if (result == 0)
    {
        ActivateConnection();

        return;
    }

    int error = WSAGetLastError();

    if (error == WSAEWOULDBLOCK ||
        error == WSAEINPROGRESS ||
        error == WSAEALREADY)
    {
        connecting = true;

        connectDeadline =
            now + std::chrono::seconds(5);

        return;
    }

    Disconnect();
}

void PeerIO::CheckConnection()
{
    if (!connecting ||
        peerSocket == INVALID_SOCKET)
    {
        return;
    }

    if (std::chrono::steady_clock::now() >=
        connectDeadline)
    {
        Disconnect();

        return;
    }

    fd_set writable;
    fd_set failed;

    FD_ZERO(&writable);
    FD_ZERO(&failed);

    FD_SET(peerSocket, &writable);
    FD_SET(peerSocket, &failed);

    timeval timeout = {};

    int result = select(
        0,
        nullptr,
        &writable,
        &failed,
        &timeout);

    if (result == SOCKET_ERROR)
    {
        Disconnect();

        return;
    }

    if (result == 0)
    {
        return;
    }

    int error = 0;

    int length = sizeof(error);

    if (getsockopt(
        peerSocket,
        SOL_SOCKET,
        SO_ERROR,
        reinterpret_cast<char*>(&error),
        &length) == SOCKET_ERROR ||
        error != 0 ||
        FD_ISSET(peerSocket, &failed))
    {
        Disconnect();

        return;
    }

    if (FD_ISSET(peerSocket, &writable))
    {
        ActivateConnection();
    }
}

void PeerIO::AcceptConnection()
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

        return;
    }

    peerSocket = socket;

    ActivateConnection();
}

void PeerIO::ActivateConnection()
{
    connecting = false;

    receiveFrame.Reset();
    sendFrame.Reset();

    sendingMessageId = 0;

    ConnectionGeneration newGeneration =
        generation.load() + 1;

    replicationHandler.OnPeerConnected(
        newGeneration);

    generation.store(newGeneration);

    connected.store(true);

    if (connectionHandler != nullptr)
    {
        connectionHandler(
            true,
            newGeneration,
            context);
    }
}

void PeerIO::Disconnect()
{
    bool wasConnected =
        connected.exchange(false);

    ConnectionGeneration currentGeneration =
        generation.load();

    if (sendingMessageId != 0)
    {
        pendingIndex.ReturnToQueue(
            sendingMessageId,
            currentGeneration);
    }

    sendingMessageId = 0;

    connecting = false;

    SocketUtils::CloseSocket(peerSocket);

    receiveFrame.Reset();
    sendFrame.Reset();

    outgoing.Clear();
    acknowledgments.Clear();

    nextConnectAttempt =
        std::chrono::steady_clock::now() +
        std::chrono::milliseconds(
            Config::RECONNECT_INTERVAL_MS);

    if (wasConnected &&
        connectionHandler != nullptr)
    {
        connectionHandler(
            false,
            currentGeneration,
            context);
    }
}

bool PeerIO::ReceiveIncoming()
{
    FrameResult result =
        receiveFrame.Receive(peerSocket);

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

    if (!receiveFrame.GetMessage(
        item.message))
    {
        return false;
    }

    if (!IsAllowedPeerMessage(
        item.message.header.type))
    {
        return false;
    }

    item.source = MessageSource::PEER;

    item.sourceSocket = peerSocket;

    item.generation = generation.load();

    if (!workers.Submit(item))
    {
        return true;
    }

    receiveFrame.Reset();

    return true;
}

bool PeerIO::PreparePendingData()
{
    constexpr std::size_t batchCapacity = 32;

    MessageId ids[batchCapacity] = {};

    ConnectionGeneration currentGeneration =
        generation.load();

    std::size_t count =
        pendingIndex.GetQueuedIds(
            currentGeneration,
            ids,
            batchCapacity);

    if (count > batchCapacity)
    {
        return false;
    }

    for (std::size_t i = 0; i < count; i++)
    {
        unsigned char buffer[
            Config::MAX_MESSAGE_SIZE] = {};

            std::size_t dataSize = 0;

            int processId = 0;

            if (!pendingIndex.TryStartSending(
                ids[i],
                currentGeneration,
                buffer,
                sizeof(buffer),
                dataSize,
                processId))
            {
                continue;
            }

            Message message = {};

            if (!Protocol::DeserializeMessage(
                buffer,
                dataSize,
                message) ||
                !sendFrame.Prepare(message))
            {
                pendingIndex.ReturnToQueue(
                    ids[i],
                    currentGeneration);

                return false;
            }

            sendingMessageId = ids[i];

            return true;
    }

    return true;
}

bool PeerIO::PrepareOutgoing()
{
    if (sendFrame.HasPendingData())
    {
        return true;
    }

    Message message = {};

    MessageHeader acknowledgment = {};

    if (acknowledgments.TryPop(acknowledgment))
    {
        message.header = acknowledgment;

        return sendFrame.Prepare(message);
    }

    if (outgoing.TryPop(message))
    {
        return sendFrame.Prepare(message);
    }

    return PreparePendingData();
}

bool PeerIO::FlushOutgoing()
{
    if (!PrepareOutgoing())
    {
        return false;
    }

    if (!sendFrame.HasPendingData())
    {
        return true;
    }

    FrameResult result =
        sendFrame.Send(peerSocket);

    if (result == FrameResult::WOULD_BLOCK ||
        result == FrameResult::INCOMPLETE)
    {
        return true;
    }

    if (result != FrameResult::COMPLETE)
    {
        return false;
    }

    if (sendingMessageId != 0)
    {
        pendingIndex.MarkSent(
            sendingMessageId,
            generation.load());

        sendingMessageId = 0;
    }

    sendFrame.Reset();

    return true;
}

void PeerIO::Run()
{
    auto pauseUntil = std::chrono::steady_clock::time_point{};

    while (running.load())
    {
        int duration = pauseDurationMs.exchange(0);

        if (duration > 0)
        {
            Disconnect();

            pauseUntil =
                std::chrono::steady_clock::now() +
                std::chrono::milliseconds(duration);
        }

        if (std::chrono::steady_clock::now() < pauseUntil)
        {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(1));

            continue;
        }

        if (reconnectRequested.exchange(false))
        {
            Disconnect();
        }

        if (connected.load())
        {
            if (!ReceiveIncoming() ||
                !FlushOutgoing())
            {
                Disconnect();
            }
        }
        else if (connecting)
        {
            CheckConnection();
        }
        else if (
            replicatorId == ReplicatorId::FIRST)
        {
            AcceptConnection();
        }
        else
        {
            TryConnect();
        }

        std::this_thread::sleep_for(
            std::chrono::milliseconds(1));
    }

    Disconnect();
}

bool PeerIO::PauseConnectionFor(int durationMs)
{
    if (!running.load() ||
        replicatorId != ReplicatorId::SECOND ||
        durationMs <= 0)
    {
        return false;
    }

    pauseDurationMs.store(durationMs);

    return true;
}