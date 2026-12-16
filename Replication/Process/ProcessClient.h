#pragma once

#include "../Common/Types.h"
#include "../Common/Protocol.h"
#include "../Common/StatusCodes.h"

#include "../Networking/SocketUtils.h"
#include "../Networking/MessageFraming.h"

#include "../DataStructures/LinkedList.h"

#include <cstddef>
#include <chrono>

struct ReceivedDeviceData
{
    MessageId messageId;

    std::size_t dataSize;

    unsigned char data[Config::MAX_PAYLOAD_SIZE];
};

class ProcessClient
{
private:
    ReplicatorId replicatorId;

    ProcessId registeredProcessId;

    SOCKET socket;

    RequestId nextRequestId;

    StatusCode lastStatus;

    ReceiveFrame receiveFrame;

    SendFrame sendFrame;

    RequestId GenerateRequestId();

    bool SendMessage(const Message& message);

    bool ReceiveMessage(
        Message& message,
        std::chrono::steady_clock::time_point deadline);

    bool ReceiveResponse(
        Message& message,
        RequestId requestId,
        MessageType expectedType,
        std::chrono::steady_clock::time_point deadline);

    bool Fail(StatusCode status);

public:
    // Creates a client for the selected replicator.
    explicit ProcessClient(ReplicatorId replicatorId);

    // Closes the client connection.
    ~ProcessClient();

    ProcessClient(const ProcessClient&) = delete;

    ProcessClient& operator=(
        const ProcessClient&) = delete;

    // Connects to the local replicator.
    bool Connect();

    // Disconnects from the local replicator.
    void Disconnect();

    // Checks whether a connection is open.
    bool IsConnected() const;

    // Registers the process with its local replicator.
    bool RegisterProcess(int processId);

    // Sends device data to the paired process.
    bool SendData(
        int processId,
        void* data,
        int dataSize);

    // Sends data for an explicitly selected device.
    bool SendDeviceData(
        DeviceId deviceId,
        const void* data,
        std::size_t dataSize);

    // Retrieves remote device identifiers.
    bool GetDeviceNumbers(
        LinkedList<DeviceId>& deviceIds);

    // Retrieves all stored records for a remote device.
    bool GetData(
        int device,
        LinkedList<ReceivedDeviceData>& records);

    // Returns the status of the last operation.
    StatusCode GetLastStatus() const;

    // Returns the registered process identifier.
    ProcessId GetProcessId() const;
};