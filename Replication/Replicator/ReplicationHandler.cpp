
#include "ReplicationHandler.h"

#include <stdexcept>

std::size_t ReplicationHandler::HashProcessId(
    const ProcessId& processId)
{
    return static_cast<std::uint32_t>(processId);
}

ReplicationHandler::ReplicationHandler(
    ReplicatorId replicatorId,
    ProcessRegistry& registry,
    PendingIndex& pendingIndex,
    SeenIndex& seenIndex,
    HoldbackIndex& holdbackIndex,
    ProcessDeviceIndex& deviceIndex,
    ReplicationLocalSender localSender,
    ReplicationPeerSender peerSender,
    void* context)
    : replicatorId(replicatorId),
    registry(registry),
    pendingIndex(pendingIndex),
    seenIndex(seenIndex),
    holdbackIndex(holdbackIndex),
    deviceIndex(deviceIndex),
    localSender(localSender),
    peerSender(peerSender),
    context(context),
    nextMessageId(1),
    peerGeneration(0),
    outgoingSequences(1024, HashProcessId),
    incomingSequences(1024, HashProcessId)
{
    if (localSender == nullptr ||
        peerSender == nullptr ||
        (replicatorId != ReplicatorId::FIRST &&
            replicatorId != ReplicatorId::SECOND))
    {
        throw std::invalid_argument(
            "Invalid replication handler dependencies.");
    }
}

SequenceNumber* ReplicationHandler::GetSequence(
    HashMap<ProcessId, SequenceNumber>& sequences,
    ProcessId processId)
{
    SequenceNumber* sequence =
        sequences.Find(processId);

    if (sequence != nullptr)
    {
        return sequence;
    }

    if (!sequences.Insert(processId, 1))
    {
        return nullptr;
    }

    return sequences.Find(processId);
}

MessageId ReplicationHandler::GenerateMessageId()
{
    MessageId counter =
        nextMessageId.fetch_add(1);

    return
        (static_cast<MessageId>(replicatorId) << 56)
        | counter;
}

bool ReplicationHandler::SendLocalResult(
    const WorkItem& item,
    StatusCode status,
    MessageId messageId)
{
    Message response = {};

    Protocol::InitializeMessage(
        response,
        MessageType::SEND_DATA_RESULT);

    response.header.processId =
        item.message.header.processId;

    response.header.requestId =
        item.message.header.requestId;

    response.header.messageId = messageId;
    response.header.status = status;

    return localSender(
        item.sourceSocket,
        item.generation,
        response,
        context);
}

bool ReplicationHandler::SendAcknowledgment(
    const Message& message)
{
    Message acknowledgment = {};

    Protocol::InitializeMessage(
        acknowledgment,
        MessageType::DATA_ACK);

    acknowledgment.header.processId =
        message.header.processId;

    acknowledgment.header.messageId =
        message.header.messageId;

    acknowledgment.header.sequenceNumber =
        message.header.sequenceNumber;

    return peerSender(acknowledgment, context);
}

bool ReplicationHandler::HandleSendData(
    const WorkItem& item)
{
    const Message& request = item.message;

    ProcessId processId =
        request.header.processId;

    if (processId <= 0 ||
        request.header.deviceId <= 0 ||
        request.header.payloadSize == 0)
    {
        return SendLocalResult(
            item,
            StatusCode::INVALID_REQUEST);
    }

    ProcessInfo info = {};

    if (!registry.Find(processId, info) ||
        !info.localRegistered ||
        info.localSocket != item.sourceSocket ||
        info.localGeneration != item.generation)
    {
        return SendLocalResult(
            item,
            StatusCode::PROCESS_NOT_REGISTERED);
    }

    Message data = request;

    data.header.type = MessageType::DATA;
    data.header.messageId = GenerateMessageId();
    data.header.status = StatusCode::SUCCESS;
    data.header.flags = MessageFlags::NONE;

    StatusCode status = StatusCode::INTERNAL_ERROR;

    {
        std::lock_guard<std::mutex> lock(mutex);

        SequenceNumber* sequence =
            GetSequence(
                outgoingSequences,
                processId);

        if (sequence != nullptr)
        {
            data.header.sequenceNumber = *sequence;

            unsigned char bytes[
                Config::MAX_MESSAGE_SIZE];

            std::size_t written = 0;

            if (Protocol::SerializeMessage(
                data,
                bytes,
                sizeof(bytes),
                written) &&
                pendingIndex.Add(
                    data.header.messageId,
                    processId,
                    bytes,
                    written,
                    peerGeneration.load()))
            {
                (*sequence)++;

                status = StatusCode::SUCCESS;
            }
        }
    }

    return SendLocalResult(
        item,
        status,
        status == StatusCode::SUCCESS
        ? data.header.messageId
        : 0);
}


bool ReplicationHandler::StoreData(
    const Message& message)
{
    MessageId messageId =
        message.header.messageId;

    if (seenIndex.Contains(messageId))
    {
        return true;
    }

    if (!seenIndex.MarkSeen(messageId))
    {
        return false;
    }

    if (!deviceIndex.AddData(
        message.header.processId,
        message.header.deviceId,
        messageId,
        message.payload,
        message.header.payloadSize))
    {
        seenIndex.UnmarkSeen(messageId);

        return false;
    }

    return true;
}


bool ReplicationHandler::DrainHoldback(
    ProcessId processId,
    SequenceNumber& expected)
{
    while (holdbackIndex.Contains(
        processId, expected))
    {
        unsigned char bytes[
            Config::MAX_MESSAGE_SIZE];

        std::size_t dataSize = 0;

        MessageId messageId = 0;

        if (!holdbackIndex.Peek(
            processId,
            expected,
            bytes,
            sizeof(bytes),
            dataSize,
            messageId))
        {
            return false;
        }

        Message message = {};

        if (!Protocol::DeserializeMessage(
            bytes,
            dataSize,
            message))
        {
            return false;
        }

        if (message.header.processId != processId ||
            message.header.sequenceNumber != expected ||
            message.header.messageId != messageId ||
            message.header.type != MessageType::DATA)
        {
            return false;
        }

        if (!StoreData(message))
        {
            return false;
        }

        if (!holdbackIndex.Remove(
            processId,
            expected,
            messageId))
        {
            return false;
        }

        expected++;

        SendAcknowledgment(message);
    }

    return true;
}

bool ReplicationHandler::HandleData(
    const WorkItem& item)
{
    const Message& message = item.message;

    ProcessId processId =
        message.header.processId;

    MessageId messageId =
        message.header.messageId;

    SequenceNumber sequence =
        message.header.sequenceNumber;

    if (processId <= 0 ||
        message.header.deviceId <= 0 ||
        messageId == 0 ||
        sequence == 0 ||
        message.header.payloadSize == 0)
    {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex);

    if (item.generation != peerGeneration.load() ||
        item.generation == 0)
    {
        return false;
    }

    if (seenIndex.Contains(messageId))
    {
        return SendAcknowledgment(message);
    }

    SequenceNumber* expected =
        GetSequence(
            incomingSequences,
            processId);

    if (expected == nullptr)
    {
        return false;
    }

    if (sequence < *expected)
    {
        return false;
    }

    if (sequence > *expected)
    {
        if (holdbackIndex.Contains(
            processId, sequence))
        {
            return true;
        }

        unsigned char bytes[
            Config::MAX_MESSAGE_SIZE];

        std::size_t written = 0;

        if (!Protocol::SerializeMessage(
            message,
            bytes,
            sizeof(bytes),
            written))
        {
            return false;
        }

        return holdbackIndex.Add(
            processId,
            sequence,
            messageId,
            bytes,
            written);
    }

    if (holdbackIndex.Contains(
        processId,
        sequence))
    {
        return DrainHoldback(
            processId,
            *expected);
    }

    if (!StoreData(message))
    {
        return false;
    }

    (*expected)++;

    SendAcknowledgment(message);

    return DrainHoldback(
        processId,
        *expected);
}

bool ReplicationHandler::HandleAcknowledgment(
    const WorkItem& item)
{
    const MessageHeader& header =
        item.message.header;

    if (header.processId <= 0 ||
        header.messageId == 0 ||
        header.sequenceNumber == 0 ||
        header.payloadSize != 0 ||
        header.status != StatusCode::SUCCESS ||
        header.flags != MessageFlags::NONE)
    {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex);

    if (item.generation == 0 ||
        item.generation != peerGeneration.load())
    {
        return false;
    }

    return pendingIndex.AcknowledgeValidated(
        header.messageId,
        header.processId,
        header.sequenceNumber,
        item.generation);
}
bool ReplicationHandler::Handle(
    const WorkItem& item)
{
    if (!Protocol::ValidateHeader(
        item.message.header))
    {
        return false;
    }

    switch (item.message.header.type)
    {
    case MessageType::SEND_DATA:
    {
        return item.source ==
            MessageSource::LOCAL &&
            HandleSendData(item);
    }

    case MessageType::DATA:
    {
        return item.source ==
            MessageSource::PEER &&
            HandleData(item);
    }

    case MessageType::DATA_ACK:
    {
        return item.source ==
            MessageSource::PEER &&
            HandleAcknowledgment(item);
    }

    default:
    {
        return false;
    }
    }
}

std::size_t ReplicationHandler::OnPeerConnected(
    ConnectionGeneration generation)
{
    std::lock_guard<std::mutex> lock(mutex);

    if (generation == 0 ||
        generation <= peerGeneration.load())
    {
        return 0;
    }

    std::size_t prepared =
        pendingIndex.PrepareForReconnect(
            generation);

    peerGeneration.store(generation);

    return prepared;
}

ConnectionGeneration
ReplicationHandler::GetPeerGeneration() const
{
    return peerGeneration.load();
}
