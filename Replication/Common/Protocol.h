#pragma once

#include "Config.h"
#include "Types.h"
#include "StatusCodes.h"

enum class MessageType : std::uint16_t
{
    PEER_HELLO = 1,
    REGISTER_PROCESS = 2,
    REGISTER_RESULT = 3,
    START_PROCESS = 4,
    START_PROCESS_RESULT = 5,
    SEND_DATA = 6,
    SEND_DATA_RESULT = 7,
    DATA = 8,
    DATA_ACK = 9,
    GET_DEVICE_NUMBERS = 10,
    DEVICE_NUMBERS_RESULT = 11,
    GET_DATA = 12,
    GET_DATA_RESULT = 13,
    ERROR_RESPONSE = 14
};

enum class MessageFlags : std::uint16_t
{
    NONE = 0,
    FINAL_PART = 1
};

struct MessageHeader
{
    std::uint32_t magic;
    std::uint16_t version;

    MessageType type;

    std::uint32_t payloadSize;

    ProcessId processId;
    DeviceId deviceId;

    MessageId messageId;
    RequestId requestId;
    SequenceNumber sequenceNumber;

    StatusCode status;
    MessageFlags flags;
};

struct Message
{
    MessageHeader header;

    unsigned char payload[Config::MAX_PAYLOAD_SIZE];
};

namespace Protocol
{
    // Initializes an empty message of the specified type.
    void InitializeMessage(
        Message& message,
        MessageType type);

    // Checks whether the message type is supported.
    bool IsValidMessageType(MessageType type);

    // Validates the common message header fields.
    bool ValidateHeader(const MessageHeader& header);

    // Copies data into the message payload.
    bool SetPayload(
        Message& message,
        const void* data,
        std::size_t dataSize);

    // Encodes a header into its network representation.
    bool SerializeHeader(
        const MessageHeader& header,
        void* destination,
        std::size_t destinationCapacity);

    // Decodes a header from its network representation.
    bool DeserializeHeader(
        const void* source,
        std::size_t sourceSize,
        MessageHeader& header);

    // Encodes a complete message into a byte buffer.
    bool SerializeMessage(
        const Message& message,
        void* destination,
        std::size_t destinationCapacity,
        std::size_t& written);

    // Decodes a complete message from a byte buffer.
    bool DeserializeMessage(
        const void* source,
        std::size_t sourceSize,
        Message& message);

    // Returns the encoded size of a message.
    std::size_t GetMessageSize(
        const MessageHeader& header);
}
