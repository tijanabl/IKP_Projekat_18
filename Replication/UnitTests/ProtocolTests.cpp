#include "TestUtils.h"
#include "Tests.h"
#include "../Common/Protocol.h"

#include <cstring>

void TestProtocol()
{
    Message original = {};

    Protocol::InitializeMessage(
        original,
        MessageType::DATA);

    Check(
        Protocol::ValidateHeader(original.header),
        "Valid initialized header");

    original.header.processId = 7;
    original.header.deviceId = 23;
    original.header.messageId = 5001;
    original.header.requestId = 9001;
    original.header.sequenceNumber = 15;

    unsigned char data[] = { 10, 20, 30, 40, 50 };

    Check(
        Protocol::SetPayload(
            original, data, sizeof(data)),
        "Set message payload");

    Check(
        original.header.payloadSize == sizeof(data),
        "Correct payload size");

    unsigned char buffer[Config::MAX_MESSAGE_SIZE] = {};

    std::size_t written = 0;

    Check(
        Protocol::SerializeMessage(
            original,
            buffer,
            sizeof(buffer),
            written),
        "Serialize complete message");

    Check(
        written == Config::HEADER_SIZE + sizeof(data),
        "Correct serialized size");

    Check(
        buffer[0] == 0x52 &&
        buffer[1] == 0x45 &&
        buffer[2] == 0x50 &&
        buffer[3] == 0x4C,
        "Correct network byte order");

    Message decoded = {};

    Check(
        Protocol::DeserializeMessage(
            buffer, written, decoded),
        "Deserialize complete message");

    Check(
        decoded.header.type == MessageType::DATA &&
        decoded.header.processId == 7 &&
        decoded.header.deviceId == 23 &&
        decoded.header.messageId == 5001 &&
        decoded.header.requestId == 9001 &&
        decoded.header.sequenceNumber == 15,
        "Preserve message metadata");

    Check(
        std::memcmp(
            decoded.payload,
            data,
            sizeof(data)) == 0,
        "Preserve payload data");

    MessageHeader header = {};

    Check(
        Protocol::DeserializeHeader(
            buffer,
            Config::HEADER_SIZE,
            header),
        "Deserialize header separately");

    Check(
        header.payloadSize == sizeof(data),
        "Header contains correct payload size");

    Check(
        !Protocol::DeserializeMessage(
            buffer, written - 1, decoded),
        "Reject incomplete message");

    Check(
        !Protocol::DeserializeMessage(
            buffer, written + 1, decoded),
        "Reject unexpected trailing bytes");

    Check(
        !Protocol::DeserializeHeader(
            buffer, Config::HEADER_SIZE - 1, header),
        "Reject incomplete header");

    std::size_t smallWritten = 0;

    Check(
        !Protocol::SerializeMessage(
            original,
            buffer,
            10,
            smallWritten),
        "Reject small destination buffer");

    Check(
        !Protocol::SetPayload(
            original,
            data,
            Config::MAX_PAYLOAD_SIZE + 1),
        "Reject oversized payload");

    Check(
        !Protocol::SetPayload(
            original, nullptr, 10),
        "Reject null payload");

    buffer[0] = 0;

    Check(
        !Protocol::DeserializeHeader(
            buffer, written, header),
        "Reject invalid protocol magic");

    original.header.version = 999;

    Check(
        !Protocol::ValidateHeader(original.header),
        "Reject unsupported protocol version");

    original.header.version = Config::PROTOCOL_VERSION;

    original.header.type =
        static_cast<MessageType>(999);

    Check(
        !Protocol::ValidateHeader(original.header),
        "Reject unknown message type");

    Protocol::InitializeMessage(
        original,
        MessageType::DATA_ACK);

    original.header.messageId = 5001;

    Check(
        Protocol::SerializeMessage(
            original,
            buffer,
            sizeof(buffer),
            written),
        "Serialize acknowledgment");

    Check(
        written == Config::HEADER_SIZE,
        "Acknowledgment has no payload");

    Check(
        Protocol::DeserializeMessage(
            buffer, written, decoded),
        "Deserialize acknowledgment");

    Check(
        decoded.header.type == MessageType::DATA_ACK &&
        decoded.header.messageId == 5001,
        "Preserve acknowledgment metadata");
}


void TestProtocolMaximumPayload()
{
    Message original = {};

    Protocol::InitializeMessage(
        original,
        MessageType::DATA);

    unsigned char data[Config::MAX_PAYLOAD_SIZE];

    for (std::size_t i = 0; i < sizeof(data); i++)
    {
        data[i] =
            static_cast<unsigned char>(i % 256);
    }

    Check(
        Protocol::SetPayload(
            original, data, sizeof(data)),
        "Accept maximum payload");

    original.header.messageId = 0x123456789ABCDEF0ULL;
    original.header.processId = 10;
    original.header.deviceId = -1;

    unsigned char buffer[Config::MAX_MESSAGE_SIZE];

    std::size_t written = 0;

    Check(
        Protocol::SerializeMessage(
            original,
            buffer,
            sizeof(buffer),
            written),
        "Serialize maximum message");

    Check(
        written == Config::MAX_MESSAGE_SIZE,
        "Maximum message size is correct");

    Message decoded = {};

    Check(
        Protocol::DeserializeMessage(
            buffer, written, decoded),
        "Deserialize maximum message");

    Check(
        decoded.header.messageId ==
        0x123456789ABCDEF0ULL,
        "Preserve 64-bit message ID");

    Check(
        decoded.header.deviceId == -1,
        "Preserve signed device ID");

    Check(
        std::memcmp(
            decoded.payload,
            data,
            sizeof(data)) == 0,
        "Preserve maximum payload");

    decoded.header.payloadSize =
        static_cast<std::uint32_t>(
            Config::MAX_PAYLOAD_SIZE + 1);

    Check(
        !Protocol::ValidateHeader(decoded.header),
        "Reject invalid payload size in header");
}

