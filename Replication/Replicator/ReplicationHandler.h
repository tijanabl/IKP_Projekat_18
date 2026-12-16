#pragma once

#include "WorkerPool.h"
#include "ProcessRegistry.h"
#include "PendingIndex.h"
#include "SeenIndex.h"
#include "HoldbackIndex.h"
#include "ProcessDeviceIndex.h"

#include "../DataStructures/HashMap.h"

#include <atomic>
#include <mutex>

using ReplicationLocalSender = bool (*)(
    SOCKET socket,
    ConnectionGeneration generation,
    const Message& message,
    void* context);

using ReplicationPeerSender = bool (*)(
    const Message& message,
    void* context);

class ReplicationHandler
{
private:
    ReplicatorId replicatorId;

    ProcessRegistry& registry;
    PendingIndex& pendingIndex;
    SeenIndex& seenIndex;
    HoldbackIndex& holdbackIndex;
    ProcessDeviceIndex& deviceIndex;

    ReplicationLocalSender localSender;
    ReplicationPeerSender peerSender;

    void* context;

    std::atomic<MessageId> nextMessageId;
    std::atomic<ConnectionGeneration> peerGeneration;

    HashMap<ProcessId, SequenceNumber> outgoingSequences;
    HashMap<ProcessId, SequenceNumber> incomingSequences;

    std::mutex mutex;

    static std::size_t HashProcessId(
        const ProcessId& processId);

    SequenceNumber* GetSequence(
        HashMap<ProcessId, SequenceNumber>& sequences,
        ProcessId processId);

    MessageId GenerateMessageId();

    bool SendLocalResult(
        const WorkItem& item,
        StatusCode status,
        MessageId messageId = 0);

    bool SendAcknowledgment(const Message& message);

    bool HandleSendData(const WorkItem& item);

    bool HandleData(const WorkItem& item);

    bool HandleAcknowledgment(const WorkItem& item);

    bool StoreData(const Message& message);

    bool DrainHoldback(
        ProcessId processId,
        SequenceNumber& expected);

public:
    // Creates a replication handler with its dependencies.
    ReplicationHandler(
        ReplicatorId replicatorId,
        ProcessRegistry& registry,
        PendingIndex& pendingIndex,
        SeenIndex& seenIndex,
        HoldbackIndex& holdbackIndex,
        ProcessDeviceIndex& deviceIndex,
        ReplicationLocalSender localSender,
        ReplicationPeerSender peerSender,
        void* context);

    // Handles local data requests and peer replication messages.
    bool Handle(const WorkItem& item);

    // Updates the peer connection generation after reconnect.
    std::size_t OnPeerConnected(
        ConnectionGeneration generation);

    // Returns the current peer connection generation.
    ConnectionGeneration GetPeerGeneration() const;
};
