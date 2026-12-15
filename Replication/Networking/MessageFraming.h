#pragma once

#include "SocketUtils.h"
#include "../Common/Protocol.h"

enum class FrameResult
{
    COMPLETE,
    INCOMPLETE,
    WOULD_BLOCK,
    CLOSED,
    INVALID_FRAME,
    SOCKET_FAILURE,
    BUSY
};

class ReceiveFrame
{
private:
    unsigned char buffer[Config::MAX_MESSAGE_SIZE];

    std::size_t received;
    std::size_t expectedSize;

    bool headerDecoded;
    bool complete;
    bool failed;

public:
    // Initializes an empty receive frame.
    ReceiveFrame();

    // Appends bytes and reports how many were consumed.
    FrameResult Append(
        const void* data,
        std::size_t dataSize,
        std::size_t& consumed);

    // Receives available bytes from a non-blocking socket.
    FrameResult Receive(SOCKET socket);

    // Copies the completed message without removing it.
    bool GetMessage(Message& message) const;

    // Checks whether a complete message is available.
    bool IsComplete() const;

    // Returns the number of buffered bytes.
    std::size_t GetReceivedSize() const;

    // Resets the receive frame for the next message.
    void Reset();
};

class SendFrame
{
private:
    unsigned char buffer[Config::MAX_MESSAGE_SIZE];

    std::size_t totalSize;
    std::size_t sent;

public:
    // Initializes an empty send frame.
    SendFrame();

    // Serializes a message into the send buffer.
    bool Prepare(const Message& message);

    // Sends available bytes through a non-blocking socket.
    FrameResult Send(SOCKET socket);

    // Returns the remaining number of bytes.
    std::size_t GetRemainingSize() const;

    // Checks whether a message is waiting to be sent.
    bool HasPendingData() const;

    // Clears the current send frame.
    void Reset();
};
