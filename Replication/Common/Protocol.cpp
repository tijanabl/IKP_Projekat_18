
#include "Protocol.h"

#include <cstring>
#include <limits>

namespace
{
    void WriteUnsigned(
        unsigned char*& destination,
        std::uint64_t value,
        std::size_t byteCount)
    {
        for (std::size_t i = 0; i < byteCount; i++)
        {
            std::size_t shift =
                (byteCount - i - 1) * 8;

            *destination++ =
                static_cast<unsigned char>(value >> shift);
        }
    }

    std::uint64_t ReadUnsigned(
        const unsigned char*& source,
        std::size_t byteCount)
    {
        std::uint64_t value = 0;

        for (std::size_t i = 0; i < byteCount; i++)
        {
            value = (value << 8) | *source++;
        }

        return value;
    }

    std::int32_t DecodeSigned(std::uint32_t value)
    {
        if (value <= 0x7FFFFFFFu)
        {
            return static_cast<std::int32_t>(value);
        }

        return static_cast<std::int32_t>(
            static_cast<std::int64_t>(value) -
            0x100000000LL);
    }
}

void Protocol::InitializeMessage(
    Message& message,
    MessageType type)
{
    message = {};

    message.header.magic = Config::PROTOCOL_MAGIC;
    message.header.version = Config::PROTOCOL_VERSION;
    message.header.type = type;
    message.header.status = StatusCode::SUCCESS;
    message.header.flags = MessageFlags::NONE;
}

bool Protocol::IsValidMessageType(MessageType type)
{
    std::uint16_t value =
        static_cast<std::uint16_t>(type);

    return value >=
        static_cast<std::uint16_t>(
            MessageType::PEER_HELLO) &&
        value <=
        static_cast<std::uint16_t>(
            MessageType::ERROR_RESPONSE);
}

bool Protocol::ValidateHeader(
    const MessageHeader& header)
{
    if (header.magic != Config::PROTOCOL_MAGIC ||
        header.version != Config::PROTOCOL_VERSION)
    {
        return false;
    }

    if (!IsValidMessageType(header.type))
    {
        return false;
    }

    if (header.payloadSize > Config::MAX_PAYLOAD_SIZE)
    {
        return false;
    }

    if (static_cast<std::uint16_t>(header.status) >
        static_cast<std::uint16_t>(
            StatusCode::INVALID_MESSAGE))
    {
        return false;
    }

    if (header.flags != MessageFlags::NONE &&
        header.flags != MessageFlags::FINAL_PART)
    {
        return false;
    }

    return true;
}

bool Protocol::SetPayload(
    Message& message,
    const void* data,
    std::size_t dataSize)
{
    if (dataSize > Config::MAX_PAYLOAD_SIZE)
    {
        return false;
    }

    if (dataSize > 0 && data == nullptr)
    {
        return false;
    }

    if (dataSize > 0)
    {
        std::memmove(
            message.payload,
            data,
            dataSize);
    }

    message.header.payloadSize =
        static_cast<std::uint32_t>(dataSize);

    return true;
}

bool Protocol::SerializeHeader(
    const MessageHeader& header,
    void* destination,
    std::size_t destinationCapacity)
{
    if (destination == nullptr ||
        destinationCapacity < Config::HEADER_SIZE ||
        !ValidateHeader(header))
    {
        return false;
    }

    unsigned char* output =
        static_cast<unsigned char*>(destination);

    WriteUnsigned(output, header.magic, 4);
    WriteUnsigned(output, header.version, 2);

    WriteUnsigned(
        output,
        static_cast<std::uint16_t>(header.type),
        2);

    WriteUnsigned(output, header.payloadSize, 4);

    WriteUnsigned(
        output,
        static_cast<std::uint32_t>(header.processId),
        4);

    WriteUnsigned(
        output,
        static_cast<std::uint32_t>(header.deviceId),
        4);

    WriteUnsigned(output, header.messageId, 8);
    WriteUnsigned(output, header.requestId, 8);
    WriteUnsigned(output, header.sequenceNumber, 8);

    WriteUnsigned(
        output,
        static_cast<std::uint16_t>(header.status),
        2);

    WriteUnsigned(
        output,
        static_cast<std::uint16_t>(header.flags),
        2);

    return true;
}

bool Protocol::DeserializeHeader(
    const void* source,
    std::size_t sourceSize,
    MessageHeader& header)
{
    if (source == nullptr ||
        sourceSize < Config::HEADER_SIZE)
    {
        return false;
    }

    const unsigned char* input =
        static_cast<const unsigned char*>(source);

    MessageHeader decoded = {};

    decoded.magic = static_cast<std::uint32_t>(
        ReadUnsigned(input, 4));

    decoded.version = static_cast<std::uint16_t>(
        ReadUnsigned(input, 2));

    decoded.type = static_cast<MessageType>(
        ReadUnsigned(input, 2));

    decoded.payloadSize = static_cast<std::uint32_t>(
        ReadUnsigned(input, 4));

    decoded.processId = DecodeSigned(
        static_cast<std::uint32_t>(
            ReadUnsigned(input, 4)));

    decoded.deviceId = DecodeSigned(
        static_cast<std::uint32_t>(
            ReadUnsigned(input, 4)));

    decoded.messageId = ReadUnsigned(input, 8);
    decoded.requestId = ReadUnsigned(input, 8);
    decoded.sequenceNumber = ReadUnsigned(input, 8);

    decoded.status = static_cast<StatusCode>(
        ReadUnsigned(input, 2));

    decoded.flags = static_cast<MessageFlags>(
        ReadUnsigned(input, 2));

    if (!ValidateHeader(decoded))
    {
        return false;
    }

    header = decoded;

    return true;
}

bool Protocol::SerializeMessage(
    const Message& message,
    void* destination,
    std::size_t destinationCapacity,
    std::size_t& written)
{
    written = 0;

    std::size_t totalSize =
        GetMessageSize(message.header);

    if (destination == nullptr ||
        totalSize == 0 ||
        destinationCapacity < totalSize)
    {
        return false;
    }

    if (!SerializeHeader(
        message.header,
        destination,
        destinationCapacity))
    {
        return false;
    }

    unsigned char* output =
        static_cast<unsigned char*>(destination);

    if (message.header.payloadSize > 0)
    {
        std::memcpy(
            output + Config::HEADER_SIZE,
            message.payload,
            message.header.payloadSize);
    }

    written = totalSize;

    return true;
}

bool Protocol::DeserializeMessage(
    const void* source,
    std::size_t sourceSize,
    Message& message)
{
    MessageHeader header = {};

    if (!DeserializeHeader(
        source,
        sourceSize,
        header))
    {
        return false;
    }

    std::size_t totalSize =
        GetMessageSize(header);

    if (sourceSize != totalSize)
    {
        return false;
    }

    message.header = header;

    const unsigned char* input =
        static_cast<const unsigned char*>(source);

    if (header.payloadSize > 0)
    {
        std::memcpy(
            message.payload,
            input + Config::HEADER_SIZE,
            header.payloadSize);
    }

    return true;
}

std::size_t Protocol::GetMessageSize(
    const MessageHeader& header)
{
    if (!ValidateHeader(header))
    {
        return 0;
    }

    return Config::HEADER_SIZE + header.payloadSize;
}
