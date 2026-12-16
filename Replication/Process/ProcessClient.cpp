#include "ProcessClient.h"

#include <thread>
#include <cstring>
#include <cstdint>
#include <memory>
#include <new>

ProcessClient::ProcessClient(
    ReplicatorId replicatorId)
    : replicatorId(replicatorId),
    registeredProcessId(0),
    socket(INVALID_SOCKET),
    nextRequestId(1),
    lastStatus(StatusCode::SUCCESS)
{
}

ProcessClient::~ProcessClient()
{
    Disconnect();
}

bool ProcessClient::Connect()
{
    if (IsConnected())
    {
        return true;
    }

    std::uint16_t port = 0;

    if (replicatorId == ReplicatorId::FIRST)
    {
        port = Config::REPLICATOR_1_LOCAL_PORT;
    }
    else if (replicatorId == ReplicatorId::SECOND)
    {
        port = Config::REPLICATOR_2_LOCAL_PORT;
    }
    else
    {
        return Fail(StatusCode::INVALID_REQUEST);
    }

    socket = SocketUtils::Connect(
        "127.0.0.1",
        port);

    if (socket == INVALID_SOCKET)
    {
        return Fail(StatusCode::PEER_UNAVAILABLE);
    }

    if (!SocketUtils::SetNonBlocking(
        socket, true) ||
        !SocketUtils::SetNoDelay(
            socket, true))
    {
        Disconnect();

        return Fail(StatusCode::INTERNAL_ERROR);
    }

    lastStatus = StatusCode::SUCCESS;

    return true;
}

void ProcessClient::Disconnect()
{
    SocketUtils::CloseSocket(socket);

    registeredProcessId = 0;

    receiveFrame.Reset();
    sendFrame.Reset();
}

bool ProcessClient::IsConnected() const
{
    return socket != INVALID_SOCKET;
}

ProcessId ProcessClient::GetProcessId() const
{
    return registeredProcessId;
}

StatusCode ProcessClient::GetLastStatus() const
{
    return lastStatus;
}

bool ProcessClient::Fail(StatusCode status)
{
    lastStatus = status;

    return false;
}

RequestId ProcessClient::GenerateRequestId()
{
    RequestId requestId = nextRequestId++;

    if (requestId == 0)
    {
        requestId = nextRequestId++;
    }

    return requestId;
}

bool ProcessClient::SendMessage(
    const Message& message)
{
    if (!IsConnected())
    {
        return Fail(StatusCode::PEER_UNAVAILABLE);
    }

    if (!sendFrame.Prepare(message))
    {
        return Fail(StatusCode::INVALID_MESSAGE);
    }

    auto deadline =
        std::chrono::steady_clock::now() +
        std::chrono::milliseconds(
            Config::REQUEST_TIMEOUT_MS);

    while (std::chrono::steady_clock::now() <
        deadline)
    {
        FrameResult result =
            sendFrame.Send(socket);

        if (result == FrameResult::COMPLETE)
        {
            sendFrame.Reset();

            return true;
        }

        if (result != FrameResult::WOULD_BLOCK &&
            result != FrameResult::INCOMPLETE)
        {
            Disconnect();

            return Fail(
                StatusCode::PEER_UNAVAILABLE);
        }

        std::this_thread::sleep_for(
            std::chrono::milliseconds(1));
    }

    Disconnect();

    return Fail(StatusCode::TIMEOUT);
}

bool ProcessClient::ReceiveMessage(
    Message& message,
    std::chrono::steady_clock::time_point deadline)
{
    if (!IsConnected())
    {
        return Fail(StatusCode::PEER_UNAVAILABLE);
    }

    while (std::chrono::steady_clock::now() <
        deadline)
    {
        FrameResult result =
            receiveFrame.Receive(socket);

        if (result == FrameResult::COMPLETE)
        {
            if (!receiveFrame.GetMessage(message))
            {
                Disconnect();

                return Fail(
                    StatusCode::INVALID_MESSAGE);
            }

            receiveFrame.Reset();

            return true;
        }

        if (result != FrameResult::WOULD_BLOCK &&
            result != FrameResult::INCOMPLETE)
        {
            Disconnect();

            return Fail(
                StatusCode::PEER_UNAVAILABLE);
        }

        std::this_thread::sleep_for(
            std::chrono::milliseconds(1));
    }

    Disconnect();

    return Fail(StatusCode::TIMEOUT);
}

bool ProcessClient::ReceiveResponse(
    Message& message,
    RequestId requestId,
    MessageType expectedType,
    std::chrono::steady_clock::time_point deadline)
{
    if (!ReceiveMessage(message, deadline))
    {
        return false;
    }

    if (message.header.requestId != requestId)
    {
        Disconnect();

        return Fail(StatusCode::INVALID_MESSAGE);
    }

    if (registeredProcessId != 0 &&
        message.header.processId != registeredProcessId)
    {
        Disconnect();

        return Fail(StatusCode::INVALID_MESSAGE);
    }

    if (message.header.type != expectedType &&
        message.header.type !=
        MessageType::ERROR_RESPONSE)
    {
        Disconnect();

        return Fail(StatusCode::INVALID_MESSAGE);
    }

    lastStatus = message.header.status;

    if (message.header.type ==
        MessageType::ERROR_RESPONSE &&
        lastStatus == StatusCode::SUCCESS)
    {
        Disconnect();

        return Fail(StatusCode::INVALID_MESSAGE);
    }

    return lastStatus == StatusCode::SUCCESS;
}

bool ProcessClient::RegisterProcess(
    int processId)
{
    if (processId <= 0)
    {
        return Fail(StatusCode::INVALID_REQUEST);
    }

    if (registeredProcessId != 0 &&
        registeredProcessId != processId)
    {
        return Fail(
            StatusCode::PROCESS_ALREADY_REGISTERED);
    }

    if (!Connect())
    {
        return false;
    }

    Message request = {};

    Protocol::InitializeMessage(
        request,
        MessageType::REGISTER_PROCESS);

    request.header.processId = processId;

    request.header.requestId =
        GenerateRequestId();

    if (!SendMessage(request))
    {
        return false;
    }

    auto deadline =
        std::chrono::steady_clock::now() +
        std::chrono::milliseconds(
            Config::REQUEST_TIMEOUT_MS + 1000);

    Message response = {};

    if (!ReceiveResponse(
        response,
        request.header.requestId,
        MessageType::REGISTER_RESULT,
        deadline))
    {
        Disconnect();

        return false;
    }

    if (response.header.processId != processId)
    {
        Disconnect();

        return Fail(StatusCode::INVALID_MESSAGE);
    }

    registeredProcessId = processId;

    return true;
}

bool ProcessClient::SendData(
    int processId,
    void* data,
    int dataSize)
{
    if (processId <= 0 ||
        processId != registeredProcessId)
    {
        return Fail(
            StatusCode::PROCESS_NOT_REGISTERED);
    }

    if (data == nullptr ||
        dataSize <= static_cast<int>(
            sizeof(DeviceId)))
    {
        return Fail(StatusCode::INVALID_REQUEST);
    }

    std::size_t payloadSize =
        static_cast<std::size_t>(dataSize) -
        sizeof(DeviceId);

    if (payloadSize > Config::MAX_PAYLOAD_SIZE)
    {
        return Fail(StatusCode::INVALID_REQUEST);
    }

    DeviceId deviceId = 0;

    std::memcpy(
        &deviceId,
        data,
        sizeof(deviceId));

    const auto* bytes =
        static_cast<const unsigned char*>(data);

    return SendDeviceData(
        deviceId,
        bytes + sizeof(DeviceId),
        payloadSize);
}

bool ProcessClient::SendDeviceData(
    DeviceId deviceId,
    const void* data,
    std::size_t dataSize)
{
    if (registeredProcessId <= 0)
    {
        return Fail(
            StatusCode::PROCESS_NOT_REGISTERED);
    }

    if (deviceId <= 0 ||
        data == nullptr ||
        dataSize == 0 ||
        dataSize > Config::MAX_PAYLOAD_SIZE)
    {
        return Fail(StatusCode::INVALID_REQUEST);
    }

    Message request = {};

    Protocol::InitializeMessage(
        request,
        MessageType::SEND_DATA);

    request.header.processId =
        registeredProcessId;

    request.header.deviceId = deviceId;

    request.header.requestId =
        GenerateRequestId();

    if (!Protocol::SetPayload(
        request,
        data,
        dataSize))
    {
        return Fail(StatusCode::INVALID_REQUEST);
    }

    if (!SendMessage(request))
    {
        return false;
    }

    auto deadline =
        std::chrono::steady_clock::now() +
        std::chrono::milliseconds(
            Config::REQUEST_TIMEOUT_MS + 1000);

    Message response = {};

    return ReceiveResponse(
        response,
        request.header.requestId,
        MessageType::SEND_DATA_RESULT,
        deadline);
}

bool ProcessClient::GetDeviceNumbers(
    LinkedList<DeviceId>& deviceIds)
{
    deviceIds.Clear();

    if (registeredProcessId <= 0)
    {
        return Fail(
            StatusCode::PROCESS_NOT_REGISTERED);
    }

    Message request = {};

    Protocol::InitializeMessage(
        request,
        MessageType::GET_DEVICE_NUMBERS);

    request.header.processId =
        registeredProcessId;

    request.header.requestId =
        GenerateRequestId();

    if (!SendMessage(request))
    {
        return false;
    }

    auto deadline =
        std::chrono::steady_clock::now() +
        std::chrono::milliseconds(
            Config::REQUEST_TIMEOUT_MS + 1000);

    SequenceNumber expectedPart = 1;

    while (true)
    {
        Message response = {};

        if (!ReceiveResponse(
            response,
            request.header.requestId,
            MessageType::DEVICE_NUMBERS_RESULT,
            deadline))
        {
            deviceIds.Clear();

            return false;
        }

        std::size_t size =
            response.header.payloadSize;

        if (response.header.sequenceNumber !=
            expectedPart ||
            size > Config::MAX_PAYLOAD_SIZE ||
            size % sizeof(std::uint32_t) != 0)
        {
            deviceIds.Clear();

            Disconnect();

            return Fail(StatusCode::INVALID_MESSAGE);
        }

        for (std::size_t offset = 0;
            offset + sizeof(std::uint32_t) <= size;
            offset += sizeof(std::uint32_t))
        {
            std::uint32_t value = 0;

            std::memcpy(
                &value,
                response.payload + offset,
                sizeof(value));

            DeviceId deviceId =
                static_cast<DeviceId>(ntohl(value));

            if (deviceId <= 0)
            {
                deviceIds.Clear();

                Disconnect();

                return Fail(
                    StatusCode::INVALID_MESSAGE);
            }

            if (!deviceIds.PushBack(deviceId))
            {
                deviceIds.Clear();

                Disconnect();

                return Fail(
                    StatusCode::INTERNAL_ERROR);
            }
        }

        if (response.header.flags ==
            MessageFlags::FINAL_PART)
        {
            return true;
        }

        expectedPart++;
    }
}

bool ProcessClient::GetData(
    int device,
    LinkedList<ReceivedDeviceData>& records)
{
    records.Clear();

    if (registeredProcessId <= 0)
    {
        return Fail(
            StatusCode::PROCESS_NOT_REGISTERED);
    }

    if (device <= 0)
    {
        return Fail(StatusCode::INVALID_REQUEST);
    }

    std::unique_ptr<ReceivedDeviceData> record(
        new(std::nothrow) ReceivedDeviceData{});

    if (!record)
    {
        return Fail(StatusCode::INTERNAL_ERROR);
    }

    Message request = {};

    Protocol::InitializeMessage(
        request,
        MessageType::GET_DATA);

    request.header.processId =
        registeredProcessId;

    request.header.deviceId = device;

    request.header.requestId =
        GenerateRequestId();

    if (!SendMessage(request))
    {
        return false;
    }

    auto deadline =
        std::chrono::steady_clock::now() +
        std::chrono::milliseconds(
            Config::REQUEST_TIMEOUT_MS + 1000);

    SequenceNumber expectedPart = 1;

    while (true)
    {
        Message response = {};

        if (!ReceiveResponse(
            response,
            request.header.requestId,
            MessageType::GET_DATA_RESULT,
            deadline))
        {
            records.Clear();

            return false;
        }

        std::size_t size =
            response.header.payloadSize;

        if (response.header.deviceId != device ||
            response.header.sequenceNumber !=
            expectedPart ||
            size > Config::MAX_PAYLOAD_SIZE)
        {
            records.Clear();

            Disconnect();

            return Fail(StatusCode::INVALID_MESSAGE);
        }

        if (size > 0)
        {
            if (response.header.messageId == 0)
            {
                records.Clear();

                Disconnect();

                return Fail(
                    StatusCode::INVALID_MESSAGE);
            }

            record->messageId =
                response.header.messageId;

            record->dataSize = size;

            std::memcpy(
                record->data,
                response.payload,
                size);

            if (!records.PushBack(*record))
            {
                records.Clear();

                Disconnect();

                return Fail(
                    StatusCode::INTERNAL_ERROR);
            }
        }
        else if (response.header.flags !=
            MessageFlags::FINAL_PART)
        {
            records.Clear();

            Disconnect();

            return Fail(StatusCode::INVALID_MESSAGE);
        }

        if (response.header.flags ==
            MessageFlags::FINAL_PART)
        {
            return true;
        }

        expectedPart++;
    }
}