#pragma once

#include "WorkerPool.h"
#include "ProcessRegistry.h"
#include "RequestIndex.h"
#include "ProcessDeviceIndex.h"

#include "../DataStructures/HashMap.h"

#include <atomic>
#include <mutex>

using QueryLocalSender = bool (*)(
    SOCKET socket,
    ConnectionGeneration generation,
    const Message& message,
    void* context);

using QueryPeerSender = bool (*)(
    const Message& message,
    void* context);

class QueryHandler
{
private:
    struct QueryRoute
    {
        SOCKET socket;
        ConnectionGeneration generation;
        RequestId originalRequestId;
        SequenceNumber nextPart;
    };

    struct DataResponseContext
    {
        LinkedList<Message>* responses;
        MessageHeader requestHeader;
        bool successful;
    };

    ReplicatorId replicatorId;

    ProcessRegistry& registry;
    RequestIndex& requestIndex;
    ProcessDeviceIndex& deviceIndex;

    QueryLocalSender localSender;
    QueryPeerSender peerSender;

    void* context;

    std::atomic<RequestId> nextRequestId;

    HashMap<RequestId, QueryRoute> routes;

    std::mutex mutex;

    static std::size_t HashRequestId(
        const RequestId& requestId);

    static MessageType GetResponseType(
        MessageType requestType);

    static void CollectData(
        std::uint64_t messageId,
        const void* data,
        std::size_t dataSize,
        void* context);

    RequestId GenerateRequestId();

    bool SendLocalError(
        const WorkItem& item,
        StatusCode status);

    bool SendPeerError(
        const Message& request,
        StatusCode status);

    bool HandleLocalRequest(
        const WorkItem& item);

    bool HandlePeerRequest(
        const WorkItem& item);

    bool HandlePeerResponse(
        const WorkItem& item);

    bool SendDeviceNumbers(
        const Message& request);

    bool SendDeviceData(
        const Message& request);

public:
    // Creates a handler with query dependencies.
    QueryHandler(
        ReplicatorId replicatorId,
        ProcessRegistry& registry,
        RequestIndex& requestIndex,
        ProcessDeviceIndex& deviceIndex,
        QueryLocalSender localSender,
        QueryPeerSender peerSender,
        void* context);

    // Handles local queries and peer query messages.
    bool Handle(const WorkItem& item);

    // Completes expired requests and notifies clients.
    std::size_t ProcessTimeouts();
};
