#include "../Replicator/ReplicationHandler.h"
#include "TestUtils.h"
#include "Tests.h"

#include <cstring>
#include <memory>

namespace
{
    struct ReplicationTestContext
    {
        Message localMessages[16] = {};
        Message peerMessages[16] = {};

        std::size_t localCount = 0;
        std::size_t peerCount = 0;

        bool peerAvailable = true;
    };

    bool CaptureLocalResult(
        SOCKET socket,
        ConnectionGeneration generation,
        const Message& message,
        void* rawContext)
    {
        auto* context =
            static_cast<ReplicationTestContext*>(
                rawContext);

        if (context->localCount >= 16)
        {
            return false;
        }

        context->localMessages[
            context->localCount++] = message;

        return true;
    }

    bool CapturePeerResult(
        const Message& message,
        void* rawContext)
    {
        auto* context =
            static_cast<ReplicationTestContext*>(
                rawContext);

        if (!context->peerAvailable ||
            context->peerCount >= 16)
        {
            return false;
        }

        context->peerMessages[
            context->peerCount++] = message;

        return true;
    }

    struct ReplicationFixture
    {
        ProcessRegistry registry;
        PendingIndex pending;
        SeenIndex seen;
        HoldbackIndex holdback;
        ProcessDeviceIndex devices;

        ReplicationTestContext context;

        ReplicationHandler handler;

        ReplicationFixture()
            : handler(
                ReplicatorId::FIRST,
                registry,
                pending,
                seen,
                holdback,
                devices,
                CaptureLocalResult,
                CapturePeerResult,
                &context)
        {
        }
    };

    WorkItem CreateDataItem(
        MessageType type,
        MessageSource source,
        ProcessId processId,
        MessageId messageId,
        SequenceNumber sequence,
        int value,
        ConnectionGeneration generation = 1)
    {
        WorkItem item = {};

        Protocol::InitializeMessage(
            item.message,
            type);

        item.message.header.processId = processId;
        item.message.header.deviceId = 10;
        item.message.header.messageId = messageId;
        item.message.header.sequenceNumber = sequence;
        item.message.header.requestId = 50;

        Protocol::SetPayload(
            item.message,
            &value,
            sizeof(value));

        item.source = source;

        item.sourceSocket =
            static_cast<SOCKET>(100);

        item.generation = generation;

        return item;
    }

    WorkItem CreateAcknowledgment(
        ProcessId processId,
        MessageId messageId,
        ConnectionGeneration generation,
        SequenceNumber sequenceNumber = 1)
    {
        WorkItem item = {};

        Protocol::InitializeMessage(
            item.message,
            MessageType::DATA_ACK);

        item.message.header.processId = processId;

        item.message.header.messageId = messageId;

        item.message.header.sequenceNumber =
            sequenceNumber;

        item.source = MessageSource::PEER;

        item.generation = generation;

        return item;
    }

    struct StoredValues
    {
        int values[8] = {};
        std::size_t count = 0;
        bool valid = true;
    };

    void CollectStoredValue(
        std::uint64_t messageId,
        const void* data,
        std::size_t dataSize,
        void* rawContext)
    {
        auto* context =
            static_cast<StoredValues*>(rawContext);

        if (context->count >= 8 ||
            dataSize != sizeof(int))
        {
            context->valid = false;
            return;
        }

        std::memcpy(
            &context->values[context->count++],
            data,
            sizeof(int));
    }
}

void TestReplicationHandlerSendData()
{
    auto fixtureStorage = std::make_unique<ReplicationFixture>();
    ReplicationFixture& fixture = *fixtureStorage;

    WorkItem item = CreateDataItem(
        MessageType::SEND_DATA,
        MessageSource::LOCAL,
        1, 0, 0, 100);

    Check(
        fixture.handler.Handle(item) &&
        fixture.context.localMessages[0]
        .header.status ==
        StatusCode::PROCESS_NOT_REGISTERED,
        "Reject data from unregistered process");

    Check(
        fixture.pending.Size() == 0,
        "Unregistered data is not stored");

    Check(
        fixture.registry.RegisterLocal(
            1,
            static_cast<SOCKET>(100),
            1),
        "Register replication test process");

    fixture.context.peerAvailable = false;

    Check(
        fixture.handler.Handle(item),
        "Accept data while peer is unavailable");

    Check(
        fixture.context.localMessages[1]
        .header.status == StatusCode::SUCCESS,
        "Return successful data acceptance");

    Check(
        fixture.pending.Size() == 1,
        "Preserve unacknowledged data");

    MessageId firstId =
        fixture.context.localMessages[1]
        .header.messageId;

    Check(
        firstId != 0,
        "Generate unique message identifier");

    Check(
        fixture.handler.Handle(item),
        "Accept second data request");

    MessageId secondId =
        fixture.context.localMessages[2]
        .header.messageId;

    Check(
        firstId != secondId &&
        fixture.pending.Size() == 2,
        "Assign different message identifiers");

    Check(
        fixture.handler.OnPeerConnected(1) == 2,
        "Prepare pending messages after reconnect");

    auto bytes = std::make_unique<unsigned char[]>(
        Config::MAX_MESSAGE_SIZE);

    std::size_t dataSize = 0;
    int processId = 0;

    Check(
        fixture.pending.TryStartSending(
            firstId,
            1,
            bytes.get(),
            Config::MAX_MESSAGE_SIZE,
            dataSize,
            processId),
        "Retrieve first pending replication frame");

    auto decoded = std::make_unique<Message>();

    Check(
        Protocol::DeserializeMessage(
            bytes.get(),
            dataSize,
            *decoded),
        "Decode pending replication frame");

    Check(
        decoded->header.type == MessageType::DATA &&
        decoded->header.sequenceNumber == 1 &&
        decoded->header.messageId == firstId &&
        processId == 1,
        "Preserve outgoing replication metadata");

    Check(
        fixture.pending.MarkSent(firstId, 1),
        "Mark replication frame as sent");

    Check(
        fixture.pending.TryStartSending(
            secondId,
            1,
            bytes.get(),
            Config::MAX_MESSAGE_SIZE,
            dataSize,
            processId),
        "Retrieve second pending replication frame");

    Check(
        Protocol::DeserializeMessage(
            bytes.get(),
            dataSize,
            *decoded) &&
        decoded->header.sequenceNumber == 2,
        "Assign increasing sequence numbers");

    Check(
        fixture.pending.MarkSent(secondId, 1),
        "Mark second replication frame as sent");

    WorkItem wrongAck =
        CreateAcknowledgment(2, firstId, 1);

    Check(
        !fixture.handler.Handle(wrongAck) &&
        fixture.pending.Size() == 2,
        "Reject acknowledgment for wrong process");

    wrongAck = CreateAcknowledgment(
        1, firstId, 1, 999);

    Check(
        !fixture.handler.Handle(wrongAck),
        "Reject acknowledgment with incorrect sequence");

    Check(
        fixture.pending.Contains(firstId),
        "Preserve message after incorrect acknowledgment");

    wrongAck.message.header.sequenceNumber = 0;

    Check(
        !fixture.handler.Handle(wrongAck),
        "Reject acknowledgment without sequence number");

    WorkItem acknowledgment =
        CreateAcknowledgment(1, firstId, 1);

    Check(
        fixture.handler.Handle(acknowledgment),
        "Handle valid acknowledgment");

    Check(
        !fixture.pending.Contains(firstId) &&
        fixture.pending.Contains(secondId),
        "Remove only acknowledged message");

    Check(
        fixture.handler.OnPeerConnected(2) == 1,
        "Reschedule remaining unacknowledged message");

    PendingState state;
    std::uint64_t generation = 0;

    Check(
        fixture.pending.GetState(
            secondId, state, generation) &&
        state == PendingState::QUEUED &&
        generation == 2,
        "Preserve pending data in new generation");

    acknowledgment =
        CreateAcknowledgment(1, secondId, 1, 2);

    Check(
        !fixture.handler.Handle(acknowledgment),
        "Reject acknowledgment from old connection");

    Check(
        fixture.pending.Contains(secondId),
        "Old acknowledgment cannot remove pending data");

    Check(
        fixture.handler.OnPeerConnected(2) == 0,
        "Do not reschedule the same generation");

    acknowledgment =
        CreateAcknowledgment(1, secondId, 2, 2);

    Check(
        !fixture.handler.Handle(acknowledgment),
        "Reject acknowledgment for queued message");

    Check(
        fixture.pending.Contains(secondId),
        "Preserve message that has not been sent");

    Check(
        fixture.pending.TryStartSending(
            secondId,
            2,
            bytes.get(),
            Config::MAX_MESSAGE_SIZE,
            dataSize,
            processId),
        "Prepare message for retransmission");

    Check(
        !fixture.handler.Handle(acknowledgment),
        "Reject acknowledgment while sending");

    Check(
        fixture.pending.MarkSent(secondId, 2),
        "Mark retransmitted message as sent");

    Check(
        fixture.handler.Handle(acknowledgment),
        "Accept valid acknowledgment after retransmission");

    Check(
        fixture.pending.Size() == 0,
        "Remove all successfully acknowledged messages");

    Check(
        !fixture.handler.Handle(acknowledgment),
        "Reject repeated acknowledgment");
}

void TestReplicationHandlerReceiveData()
{
    auto fixtureStorage = std::make_unique<ReplicationFixture>();
    ReplicationFixture& fixture = *fixtureStorage;

    fixture.handler.OnPeerConnected(1);

    WorkItem item = CreateDataItem(
        MessageType::DATA,
        MessageSource::PEER,
        1, 100, 1, 500);

    Check(
        fixture.handler.Handle(item),
        "Receive replication data");

    Check(
        fixture.seen.Contains(100),
        "Mark received message as seen");

    std::size_t count = 0;

    Check(
        fixture.devices.GetRecordCount(
            1, 10, count) &&
        count == 1,
        "Store received device data");

    Check(
        fixture.context.peerCount == 1 &&
        fixture.context.peerMessages[0]
        .header.type == MessageType::DATA_ACK &&
        fixture.context.peerMessages[0]
        .header.messageId == 100,
        "Send acknowledgment for stored data");

    Check(
        fixture.handler.Handle(item),
        "Handle duplicate replication message");

    Check(
        fixture.devices.GetRecordCount(
            1, 10, count) &&
        count == 1,
        "Do not store duplicate device data");

    Check(
        fixture.context.peerCount == 2,
        "Acknowledge duplicate message again");

    fixture.handler.OnPeerConnected(2);

    Check(
        !fixture.handler.Handle(item),
        "Reject data from stale peer generation");

    item.generation = 2;

    Check(
        fixture.handler.Handle(item),
        "Recognize duplicate after reconnect");

    Check(
        fixture.devices.GetRecordCount(
            1, 10, count) &&
        count == 1,
        "Preserve duplicate protection after reconnect");
}

void TestReplicationHandlerOrdering()
{
    auto fixtureStorage = std::make_unique<ReplicationFixture>();
    ReplicationFixture& fixture = *fixtureStorage;

    fixture.handler.OnPeerConnected(1);

    WorkItem third = CreateDataItem(
        MessageType::DATA,
        MessageSource::PEER,
        1, 103, 3, 300);

    WorkItem second = CreateDataItem(
        MessageType::DATA,
        MessageSource::PEER,
        1, 102, 2, 200);

    WorkItem first = CreateDataItem(
        MessageType::DATA,
        MessageSource::PEER,
        1, 101, 1, 100);

    Check(
        fixture.handler.Handle(third),
        "Buffer third message before first");

    Check(
        fixture.handler.Handle(second),
        "Buffer second message before first");

    Check(
        fixture.holdback.Size() == 2 &&
        fixture.devices.GetDeviceCount(1) == 0,
        "Do not store out-of-order messages prematurely");

    Check(
        fixture.context.peerCount == 0,
        "Do not acknowledge unprocessed messages");

    Check(
        fixture.handler.Handle(second) &&
        fixture.holdback.Size() == 2,
        "Do not duplicate buffered messages");

    Check(
        fixture.handler.Handle(first),
        "Process missing first message");

    Check(
        fixture.holdback.Size() == 0,
        "Drain buffered messages in sequence");

    StoredValues values;

    Check(
        fixture.devices.GetData(
            1, 10,
            CollectStoredValue,
            &values),
        "Retrieve replicated device history");

    Check(
        values.valid &&
        values.count == 3 &&
        values.values[0] == 100 &&
        values.values[1] == 200 &&
        values.values[2] == 300,
        "Preserve original message order");

    Check(
        fixture.context.peerCount == 3 &&
        fixture.context.peerMessages[0]
        .header.messageId == 101 &&
        fixture.context.peerMessages[1]
        .header.messageId == 102 &&
        fixture.context.peerMessages[2]
        .header.messageId == 103,
        "Acknowledge messages in processing order");
}

void TestReplicationHandlerLostAcknowledgment()
{
    auto fixtureStorage = std::make_unique<ReplicationFixture>();
    ReplicationFixture& fixture = *fixtureStorage;

    fixture.handler.OnPeerConnected(1);

    fixture.context.peerAvailable = false;

    WorkItem item = CreateDataItem(
        MessageType::DATA,
        MessageSource::PEER,
        1, 500, 1, 123);

    Check(
        fixture.handler.Handle(item),
        "Store data when acknowledgment cannot be queued");

    Check(
        fixture.seen.Contains(500) &&
        fixture.context.peerCount == 0,
        "Preserve processed state without acknowledgment");

    fixture.handler.OnPeerConnected(2);

    fixture.context.peerAvailable = true;

    item.generation = 2;

    Check(
        fixture.handler.Handle(item),
        "Handle retransmitted data after reconnect");

    std::size_t count = 0;

    Check(
        fixture.devices.GetRecordCount(
            1, 10, count) &&
        count == 1,
        "Retransmission does not duplicate stored data");

    Check(
        fixture.context.peerCount == 1 &&
        fixture.context.peerMessages[0]
        .header.messageId == 500,
        "Acknowledge retransmitted data");
}


void TestReplicationHandlerProcessIsolation()
{
    auto fixtureStorage = std::make_unique<ReplicationFixture>();
    ReplicationFixture& fixture = *fixtureStorage;

    fixture.handler.OnPeerConnected(1);

    WorkItem first = CreateDataItem(
        MessageType::DATA,
        MessageSource::PEER,
        1, 100, 1, 100);

    WorkItem second = CreateDataItem(
        MessageType::DATA,
        MessageSource::PEER,
        2, 200, 1, 200);

    Check(
        fixture.handler.Handle(first),
        "Replicate data for first process");

    Check(
        fixture.handler.Handle(second),
        "Replicate data for second process");

    std::size_t firstCount = 0;
    std::size_t secondCount = 0;

    Check(
        fixture.devices.GetRecordCount(
            1, 10, firstCount) &&
        firstCount == 1,
        "Store first process record separately");

    Check(
        fixture.devices.GetRecordCount(
            2, 10, secondCount) &&
        secondCount == 1,
        "Store second process record separately");

    Check(
        fixture.devices.GetProcessCount() == 2,
        "Maintain independent replicated process data");

    Check(
        fixture.handler.Handle(first),
        "Handle duplicate first process message");

    Check(
        fixture.devices.GetRecordCount(
            1, 10, firstCount) &&
        firstCount == 1,
        "Do not duplicate isolated process data");
}

