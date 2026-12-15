#include "MessageFraming.h"

#include <cstring>

ReceiveFrame::ReceiveFrame()
    : buffer{},
    received(0),
    expectedSize(Config::HEADER_SIZE),
    headerDecoded(false),
    complete(false),
    failed(false)
{
}

FrameResult ReceiveFrame::Append(
    const void* data,
    std::size_t dataSize,
    std::size_t& consumed)
{
    consumed = 0;

    if (failed)
    {
        return FrameResult::INVALID_FRAME;
    }

    if (complete)
    {
        return FrameResult::BUSY;
    }

    if (data == nullptr && dataSize > 0)
    {
        failed = true;
        return FrameResult::INVALID_FRAME;
    }

    const unsigned char* bytes =
        static_cast<const unsigned char*>(data);

    while (consumed < dataSize)
    {
        std::size_t available = dataSize - consumed;
        std::size_t needed = expectedSize - received;

        std::size_t copySize =
            available < needed ? available : needed;

        std::memcpy(
            buffer + received,
            bytes + consumed,
            copySize);

        received += copySize;
        consumed += copySize;

        if (received == Config::HEADER_SIZE &&
            !headerDecoded)
        {
            MessageHeader header = {};

            if (!Protocol::DeserializeHeader(
                buffer,
                received,
                header))
            {
                failed = true;
                return FrameResult::INVALID_FRAME;
            }

            expectedSize =
                Protocol::GetMessageSize(header);

            headerDecoded = true;
        }

        if (headerDecoded &&
            received == expectedSize)
        {
            complete = true;

            return FrameResult::COMPLETE;
        }
    }

    return FrameResult::INCOMPLETE;
}

FrameResult ReceiveFrame::Receive(SOCKET socket)
{
    if (failed)
    {
        return FrameResult::INVALID_FRAME;
    }

    if (complete)
    {
        return FrameResult::COMPLETE;
    }

    if (socket == INVALID_SOCKET)
    {
        return FrameResult::SOCKET_FAILURE;
    }

    unsigned char temporary[Config::MAX_MESSAGE_SIZE];

    std::size_t needed =
        expectedSize - received;

    int result = recv(
        socket,
        reinterpret_cast<char*>(temporary),
        static_cast<int>(needed),
        0);

    if (result == 0)
    {
        return FrameResult::CLOSED;
    }

    if (result == SOCKET_ERROR)
    {
        int error = SocketUtils::GetLastErrorCode();

        if (SocketUtils::IsWouldBlock(error))
        {
            return FrameResult::WOULD_BLOCK;
        }

        return FrameResult::SOCKET_FAILURE;
    }

    std::size_t consumed = 0;

    return Append(
        temporary,
        static_cast<std::size_t>(result),
        consumed);
}

bool ReceiveFrame::GetMessage(Message& message) const
{
    if (!complete || failed)
    {
        return false;
    }

    return Protocol::DeserializeMessage(
        buffer,
        received,
        message);
}

bool ReceiveFrame::IsComplete() const
{
    return complete;
}

std::size_t ReceiveFrame::GetReceivedSize() const
{
    return received;
}

void ReceiveFrame::Reset()
{
    received = 0;
    expectedSize = Config::HEADER_SIZE;
    headerDecoded = false;
    complete = false;
    failed = false;
}

SendFrame::SendFrame()
    : buffer{},
    totalSize(0),
    sent(0)
{
}

bool SendFrame::Prepare(const Message& message)
{
    if (HasPendingData())
    {
        return false;
    }

    Reset();

    return Protocol::SerializeMessage(
        message,
        buffer,
        sizeof(buffer),
        totalSize);
}

FrameResult SendFrame::Send(SOCKET socket)
{
    if (socket == INVALID_SOCKET)
    {
        return FrameResult::SOCKET_FAILURE;
    }

    if (!HasPendingData())
    {
        return FrameResult::COMPLETE;
    }

    int result = send(
        socket,
        reinterpret_cast<const char*>(buffer + sent),
        static_cast<int>(totalSize - sent),
        0);

    if (result == 0)
    {
        return FrameResult::CLOSED;
    }

    if (result == SOCKET_ERROR)
    {
        int error = SocketUtils::GetLastErrorCode();

        if (SocketUtils::IsWouldBlock(error))
        {
            return FrameResult::WOULD_BLOCK;
        }

        return FrameResult::SOCKET_FAILURE;
    }

    sent += static_cast<std::size_t>(result);

    if (sent == totalSize)
    {
        return FrameResult::COMPLETE;
    }

    return FrameResult::INCOMPLETE;
}

std::size_t SendFrame::GetRemainingSize() const
{
    return totalSize - sent;
}

bool SendFrame::HasPendingData() const
{
    return sent < totalSize;
}

void SendFrame::Reset()
{
    totalSize = 0;
    sent = 0;
}
