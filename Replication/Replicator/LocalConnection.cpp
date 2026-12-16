#include "LocalConnection.h"

#include <stdexcept>

LocalConnection::LocalConnection(
    SOCKET socket,
    ConnectionGeneration generation,
    std::size_t queueCapacity)
    : socket(socket),
    generation(generation),
    processId(0),
    outgoing(queueCapacity)
{
    if (socket == INVALID_SOCKET ||
        generation == 0)
    {
        throw std::invalid_argument(
            "Invalid local connection.");
    }
}

LocalConnection::~LocalConnection()
{
    Close();
}

SOCKET LocalConnection::GetSocket() const
{
    return socket;
}

ConnectionGeneration
LocalConnection::GetGeneration() const
{
    return generation;
}

ProcessId LocalConnection::GetProcessId() const
{
    return processId;
}

bool LocalConnection::BindProcess(
    ProcessId processId)
{
    if (processId <= 0)
    {
        return false;
    }

    if (this->processId != 0)
    {
        return this->processId == processId;
    }

    this->processId = processId;

    return true;
}

ReceiveFrame& LocalConnection::GetReceiveFrame()
{
    return receiveFrame;
}

bool LocalConnection::QueueResponse(
    const Message& message)
{
    if (!Protocol::ValidateHeader(
        message.header))
    {
        return false;
    }

    return outgoing.TryPush(message);
}

FrameResult LocalConnection::FlushOutgoing()
{
    if (!sendFrame.HasPendingData())
    {
        Message message = {};

        if (!outgoing.TryPop(message))
        {
            return FrameResult::COMPLETE;
        }

        if (!sendFrame.Prepare(message))
        {
            return FrameResult::INVALID_FRAME;
        }
    }

    FrameResult result =
        sendFrame.Send(socket);

    if (result == FrameResult::COMPLETE)
    {
        sendFrame.Reset();
    }

    return result;
}

bool LocalConnection::HasOutgoing() const
{
    return sendFrame.HasPendingData() ||
        !outgoing.IsEmpty();
}

void LocalConnection::Close()
{
    SocketUtils::CloseSocket(socket);

    receiveFrame.Reset();
    sendFrame.Reset();

    outgoing.Clear();
}
