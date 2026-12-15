#include "../Networking/MessageFraming.h"
#include "TestUtils.h"
#include "Tests.h"

#include <cstring>
#include <chrono>
#include <thread>

void TestMessageFraming()
{
    Message original = {};

    Protocol::InitializeMessage(
        original,
        MessageType::DATA);

    original.header.processId = 5;
    original.header.messageId = 100;
    original.header.sequenceNumber = 1;

    const char payload[] = "Replication data";

    Check(
        Protocol::SetPayload(
            original,
            payload,
            sizeof(payload)),
        "Prepare framing test payload");

    unsigned char bytes[Config::MAX_MESSAGE_SIZE];

    std::size_t written = 0;

    Check(
        Protocol::SerializeMessage(
            original,
            bytes,
            sizeof(bytes),
            written),
        "Serialize framing test message");

    ReceiveFrame receiver;

    std::size_t consumed = 0;

    Check(
        receiver.Append(bytes, 10, consumed) ==
        FrameResult::INCOMPLETE &&
        consumed == 10,
        "Receive partial header");

    Check(
        receiver.GetReceivedSize() == 10,
        "Preserve partial header");

    Check(
        receiver.Append(
            bytes + 10,
            Config::HEADER_SIZE - 10,
            consumed) == FrameResult::INCOMPLETE,
        "Complete header without payload");

    Check(
        receiver.Append(
            bytes + Config::HEADER_SIZE,
            3,
            consumed) == FrameResult::INCOMPLETE,
        "Receive partial payload");

    Check(
        receiver.Append(
            bytes + Config::HEADER_SIZE + 3,
            written - Config::HEADER_SIZE - 3,
            consumed) == FrameResult::COMPLETE,
        "Complete fragmented message");

    Check(
        receiver.IsComplete(),
        "Receiver contains complete message");

    Message decoded = {};

    Check(
        receiver.GetMessage(decoded),
        "Extract completed message");

    Check(
        decoded.header.messageId == 100 &&
        decoded.header.processId == 5 &&
        decoded.header.sequenceNumber == 1,
        "Preserve framed message metadata");

    Check(
        std::memcmp(
            decoded.payload,
            payload,
            sizeof(payload)) == 0,
        "Preserve fragmented payload");

    Check(
        receiver.GetMessage(decoded),
        "Keep message until receiver is reset");

    Check(
        receiver.Append(bytes, written, consumed) ==
        FrameResult::BUSY &&
        consumed == 0,
        "Do not overwrite completed message");

    receiver.Reset();

    Check(
        !receiver.IsComplete() &&
        receiver.GetReceivedSize() == 0,
        "Reset receive frame");

    Check(
        !receiver.GetMessage(decoded),
        "Cannot extract incomplete message");

    bool byteByByte = true;

    for (std::size_t i = 0; i < written; i++)
    {
        FrameResult result =
            receiver.Append(bytes + i, 1, consumed);

        FrameResult expected =
            i + 1 == written
            ? FrameResult::COMPLETE
            : FrameResult::INCOMPLETE;

        if (result != expected || consumed != 1)
        {
            byteByByte = false;
            break;
        }
    }

    Check(
        byteByByte && receiver.IsComplete(),
        "Receive message one byte at a time");

    receiver.Reset();

    unsigned char combined[
        Config::MAX_MESSAGE_SIZE * 2];

    std::memcpy(combined, bytes, written);

    std::memcpy(
        combined + written,
        bytes,
        written);

    Check(
        receiver.Append(
            combined,
            written * 2,
            consumed) == FrameResult::COMPLETE &&
        consumed == written,
        "Extract first of two combined messages");

    receiver.Reset();

    Check(
        receiver.Append(
            combined + written,
            written,
            consumed) == FrameResult::COMPLETE,
        "Extract second combined message");

    receiver.Reset();

    bytes[0] = 0;

    Check(
        receiver.Append(
            bytes,
            written,
            consumed) == FrameResult::INVALID_FRAME,
        "Reject invalid frame header");

    Check(
        receiver.Append(
            bytes,
            written,
            consumed) == FrameResult::INVALID_FRAME,
        "Reject further data after invalid frame");

    receiver.Reset();

    Protocol::InitializeMessage(
        original,
        MessageType::DATA_ACK);

    original.header.messageId = 100;

    Check(
        Protocol::SerializeMessage(
            original,
            bytes,
            sizeof(bytes),
            written),
        "Serialize empty payload frame");

    Check(
        receiver.Append(
            bytes,
            written,
            consumed) == FrameResult::COMPLETE,
        "Complete header-only frame");

    Check(
        receiver.GetMessage(decoded) &&
        decoded.header.type == MessageType::DATA_ACK,
        "Extract acknowledgment frame");

    SendFrame sender;

    Check(
        !sender.HasPendingData(),
        "New send frame is empty");

    Check(
        sender.Prepare(original),
        "Prepare outgoing frame");

    Check(
        sender.HasPendingData() &&
        sender.GetRemainingSize() == written,
        "Track pending outgoing bytes");

    Check(
        !sender.Prepare(original),
        "Do not overwrite pending outgoing frame");

    sender.Reset();

    Check(
        !sender.HasPendingData() &&
        sender.GetRemainingSize() == 0,
        "Reset outgoing frame");
}

void TestMessageFramingCommunication()
{
    Check(
        SocketUtils::Initialize(),
        "Initialize WinSock for framing");

    SOCKET listener =
        SocketUtils::CreateListener("127.0.0.1", 0);

    Check(
        listener != INVALID_SOCKET,
        "Create framing listener");

    sockaddr_in endpoint = {};
    int endpointSize = sizeof(endpoint);

    Check(
        getsockname(
            listener,
            reinterpret_cast<sockaddr*>(&endpoint),
            &endpointSize) == 0,
        "Get framing listener port");

    SOCKET client = SocketUtils::Connect(
        "127.0.0.1",
        ntohs(endpoint.sin_port));

    Check(
        client != INVALID_SOCKET,
        "Connect framing client");

    SOCKET server =
        SocketUtils::AcceptClient(listener);

    Check(
        server != INVALID_SOCKET,
        "Accept framing client");

    Check(
        SocketUtils::SetNonBlocking(client, true) &&
        SocketUtils::SetNonBlocking(server, true),
        "Configure non-blocking framing sockets");

    ReceiveFrame receiver;
    SendFrame sender;

    Check(
        receiver.Receive(server) ==
        FrameResult::WOULD_BLOCK,
        "Receive does not wait on empty socket");

    Message original = {};

    Protocol::InitializeMessage(
        original,
        MessageType::DATA);

    original.header.processId = 10;
    original.header.deviceId = 20;
    original.header.messageId = 12345;

    unsigned char payload[Config::MAX_PAYLOAD_SIZE];

    for (std::size_t i = 0; i < sizeof(payload); i++)
    {
        payload[i] =
            static_cast<unsigned char>(i % 256);
    }

    Check(
        Protocol::SetPayload(
            original,
            payload,
            sizeof(payload)),
        "Prepare maximum network frame");

    Check(
        sender.Prepare(original),
        "Prepare frame for network transmission");

    auto deadline =
        std::chrono::steady_clock::now() +
        std::chrono::seconds(5);

    bool valid = true;

    while (std::chrono::steady_clock::now() < deadline)
    {
        if (sender.HasPendingData())
        {
            FrameResult result = sender.Send(client);

            if (result != FrameResult::COMPLETE &&
                result != FrameResult::INCOMPLETE &&
                result != FrameResult::WOULD_BLOCK)
            {
                valid = false;
                break;
            }
        }

        FrameResult result = receiver.Receive(server);

        if (result == FrameResult::COMPLETE)
        {
            break;
        }

        if (result != FrameResult::INCOMPLETE &&
            result != FrameResult::WOULD_BLOCK)
        {
            valid = false;
            break;
        }

        std::this_thread::yield();
    }

    Check(
        valid &&
        receiver.IsComplete() &&
        !sender.HasPendingData(),
        "Transmit complete frame over TCP");

    Message decoded = {};

    Check(
        receiver.GetMessage(decoded),
        "Decode received network frame");

    Check(
        decoded.header.messageId == 12345 &&
        decoded.header.processId == 10 &&
        decoded.header.deviceId == 20,
        "Preserve network frame metadata");

    Check(
        decoded.header.payloadSize == sizeof(payload) &&
        std::memcmp(
            decoded.payload,
            payload,
            sizeof(payload)) == 0,
        "Preserve maximum network frame payload");

    receiver.Reset();

    SocketUtils::ShutdownSocket(client);
    SocketUtils::CloseSocket(client);

    deadline =
        std::chrono::steady_clock::now() +
        std::chrono::seconds(5);

    bool closed = false;

    while (std::chrono::steady_clock::now() < deadline)
    {
        FrameResult result = receiver.Receive(server);

        if (result == FrameResult::CLOSED)
        {
            closed = true;
            break;
        }

        if (result != FrameResult::WOULD_BLOCK)
        {
            break;
        }

        std::this_thread::yield();
    }

    Check(
        closed,
        "Detect disconnected framing socket");

    SocketUtils::ShutdownSocket(server);
    SocketUtils::CloseSocket(server);
    SocketUtils::CloseSocket(listener);

    SocketUtils::Cleanup();
}
