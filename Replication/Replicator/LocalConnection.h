#pragma once

#include "../Networking/MessageFraming.h"
#include "../Common/Types.h"
#include "../DataStructures/RingBuffer.h"
#include "../DataStructures/OverflowQueue.h"

#include <cstddef>

class LocalConnection
{
private:
    SOCKET socket;

    ConnectionGeneration generation;

    ProcessId processId;

    ReceiveFrame receiveFrame;
    SendFrame sendFrame;

    OverflowQueue<Message> outgoing;

public:
    // Creates a local process connection.
    LocalConnection(
        SOCKET socket,
        ConnectionGeneration generation,
        std::size_t queueCapacity = 128);

    // Closes the owned socket.
    ~LocalConnection();

    LocalConnection(const LocalConnection&) = delete;

    LocalConnection& operator=(
        const LocalConnection&) = delete;

    // Returns the connection socket.
    SOCKET GetSocket() const;

    // Returns the connection generation.
    ConnectionGeneration GetGeneration() const;

    // Returns the associated process identifier.
    ProcessId GetProcessId() const;

    // Associates the connection with one process.
    bool BindProcess(ProcessId processId);

    // Returns the incoming frame.
    ReceiveFrame& GetReceiveFrame();

    // Queues an outgoing message.
    bool QueueResponse(const Message& message);

    // Sends pending outgoing data.
    FrameResult FlushOutgoing();

    // Checks whether outgoing data is pending.
    bool HasOutgoing() const;

    // Closes the connection.
    void Close();
};
