#include "QueryHandler.h"

#include <stdexcept>
#include <chrono>
#include <new>
#include <cstring>

std::size_t QueryHandler::HashRequestId(
    const RequestId& requestId)
{
    return static_cast<std::size_t>(
        requestId ^ (requestId >> 32));
}

QueryHandler::QueryHandler(
    ReplicatorId replicatorId,
    ProcessRegistry& registry,
    RequestIndex& requestIndex,
    ProcessDeviceIndex& deviceIndex,
    QueryLocalSender localSender,
    QueryPeerSender peerSender,
    void* context)
    : replicatorId(replicatorId),
    registry(registry),
    requestIndex(requestIndex),
    deviceIndex(deviceIndex),
    localSender(localSender),
    peerSender(peerSender),
    context(context),
    nextRequestId(1),
    routes(1024, HashRequestId)
{
    if (localSender == nullptr ||
        peerSender == nullptr ||
        (replicatorId != ReplicatorId::FIRST &&
            replicatorId != ReplicatorId::SECOND))
    {
        throw std::invalid_argument(
            "Invalid query handler dependencies.");
    }
}

RequestId QueryHandler::GenerateRequestId()
{
    return
        (static_cast<RequestId>(replicatorId) << 56)
        | nextRequestId.fetch_add(1);
}

MessageType QueryHandler::GetResponseType(
    MessageType requestType)
{
    if (requestType ==
        MessageType::GET_DEVICE_NUMBERS)
    {
        return MessageType::DEVICE_NUMBERS_RESULT;
    }

    return MessageType::GET_DATA_RESULT;
}

bool QueryHandler::SendLocalError(
    const WorkItem& item,
    StatusCode status)
{
    Message response = {};

    Protocol::InitializeMessage(
        response,
        GetResponseType(item.message.header.type));

    response.header.processId =
        item.message.header.processId;

    response.header.deviceId =
        item.message.header.deviceId;

    response.header.requestId =
        item.message.header.requestId;

    response.header.status = status;
    response.header.flags = MessageFlags::FINAL_PART;

    return localSender(
        item.sourceSocket,
        item.generation,
        response,
        context);
}

bool QueryHandler::SendPeerError(
    const Message& request,
    StatusCode status)
{
    Message response = {};

    Protocol::InitializeMessage(
        response,
        GetResponseType(request.header.type));

    response.header.processId =
        request.header.processId;

    response.header.deviceId =
        request.header.deviceId;

    response.header.requestId =
        request.header.requestId;

    response.header.status = status;
    response.header.flags = MessageFlags::FINAL_PART;

    if (status == StatusCode::SUCCESS)
    {
        response.header.sequenceNumber = 1;
    }

    return peerSender(response, context);
}

bool QueryHandler::HandleLocalRequest(
    const WorkItem& item)
{
    const Message& request = item.message;

    ProcessId processId =
        request.header.processId;

    if (processId <= 0 ||
        request.header.payloadSize != 0 ||
        request.header.requestId == 0 ||
        (request.header.type == MessageType::GET_DATA &&
            request.header.deviceId <= 0))
    {
        return SendLocalError(
            item,
            StatusCode::INVALID_REQUEST);
    }

    ProcessInfo info = {};

    if (!registry.Find(processId, info) ||
        !info.localRegistered ||
        info.localSocket != item.sourceSocket ||
        info.localGeneration != item.generation)
    {
        return SendLocalError(
            item,
            StatusCode::PROCESS_NOT_REGISTERED);
    }

    RequestId requestId = GenerateRequestId();

    RequestType type =
        request.header.type ==
        MessageType::GET_DEVICE_NUMBERS
        ? RequestType::GET_DEVICE_NUMBERS
        : RequestType::GET_DATA;

    QueryRoute route = {
    item.sourceSocket,
    item.generation,
    request.header.requestId,
    1
    };

    bool registered = false;

    {
        std::lock_guard<std::mutex> lock(mutex);

        if (requestIndex.Add(
            requestId,
            processId,
            type,
            request.header.deviceId,
            std::chrono::milliseconds(
                Config::REQUEST_TIMEOUT_MS)))
        {
            if (routes.Insert(requestId, route))
            {
                registered = true;
            }
            else
            {
                requestIndex.Cancel(requestId);
            }
        }
    }

    if (!registered)
    {
        return SendLocalError(
            item,
            StatusCode::INTERNAL_ERROR);
    }

    Message forwarded = request;

    forwarded.header.requestId = requestId;

    if (!peerSender(forwarded, context))
    {
        {
            std::lock_guard<std::mutex> lock(mutex);

            requestIndex.Cancel(requestId);
            routes.Remove(requestId);
        }

        return SendLocalError(
            item,
            StatusCode::PEER_UNAVAILABLE);
    }

    return true;
}

bool QueryHandler::SendDeviceNumbers(
    const Message& request)
{
    std::size_t capacity =
        deviceIndex.GetDeviceCount(
            request.header.processId);

    int* deviceIds = nullptr;

    if (capacity > 0)
    {
        deviceIds =
            new (std::nothrow) int[capacity];

        if (deviceIds == nullptr)
        {
            return SendPeerError(
                request,
                StatusCode::INTERNAL_ERROR);
        }
    }

    std::size_t count =
        deviceIndex.GetDeviceNumbers(
            request.header.processId,
            deviceIds,
            capacity);

    if (count > capacity ||
        (count > 0 && deviceIds == nullptr))
    {
        delete[] deviceIds;

        return SendPeerError(
            request,
            StatusCode::INTERNAL_ERROR);
    }

    std::size_t offset = 0;

    constexpr std::size_t idsPerMessage =
        Config::MAX_PAYLOAD_SIZE /
        sizeof(std::uint32_t);

    SequenceNumber part = 1;

    do
    {
        Message response = {};

        Protocol::InitializeMessage(
            response,
            MessageType::DEVICE_NUMBERS_RESULT);

        response.header.processId =
            request.header.processId;

        response.header.deviceId =
            request.header.deviceId;

        response.header.requestId =
            request.header.requestId;

        response.header.sequenceNumber = part++;

        std::size_t remaining = count - offset;

        std::size_t chunk =
            remaining < idsPerMessage
            ? remaining
            : idsPerMessage;

        unsigned char payload[
            Config::MAX_PAYLOAD_SIZE];


        for (std::size_t i = 0; i < chunk; i++)
        {
            if (deviceIds == nullptr ||
                offset + i >= capacity)
            {
                delete[] deviceIds;

                return SendPeerError(
                    request,
                    StatusCode::INTERNAL_ERROR);
            }

            std::uint32_t id =
                static_cast<std::uint32_t>(
                    deviceIds[offset + i]);

            payload[i * 4] =
                static_cast<unsigned char>(id >> 24);

            payload[i * 4 + 1] =
                static_cast<unsigned char>(id >> 16);

            payload[i * 4 + 2] =
                static_cast<unsigned char>(id >> 8);

            payload[i * 4 + 3] =
                static_cast<unsigned char>(id);
        }

        Protocol::SetPayload(
            response,
            payload,
            chunk * sizeof(std::uint32_t));

        offset += chunk;

        if (offset == count)
        {
            response.header.flags =
                MessageFlags::FINAL_PART;
        }

        if (!peerSender(response, context))
        {
            delete[] deviceIds;

            return false;
        }

    } while (offset < count);

    delete[] deviceIds;

    return true;
}

void QueryHandler::CollectData(
    std::uint64_t messageId,
    const void* data,
    std::size_t dataSize,
    void* rawContext)
{
    auto* context =
        static_cast<DataResponseContext*>(
            rawContext);

    if (!context->successful)
    {
        return;
    }

    Message response = {};

    Protocol::InitializeMessage(
        response,
        MessageType::GET_DATA_RESULT);

    response.header.processId =
        context->requestHeader.processId;

    response.header.deviceId =
        context->requestHeader.deviceId;

    response.header.requestId =
        context->requestHeader.requestId;

    response.header.messageId = messageId;

    if (!Protocol::SetPayload(
        response,
        data,
        dataSize) ||
        !context->responses->PushBack(response))
    {
        context->successful = false;
    }
}

bool QueryHandler::SendDeviceData(
    const Message& request)
{
    LinkedList<Message> responses;

    DataResponseContext dataContext = {
        &responses,
        request.header,
        true
    };

    if (!deviceIndex.GetData(
        request.header.processId,
        request.header.deviceId,
        CollectData,
        &dataContext))
    {
        return SendPeerError(
            request,
            StatusCode::DEVICE_NOT_FOUND);
    }

    if (!dataContext.successful)
    {
        return SendPeerError(
            request,
            StatusCode::INTERNAL_ERROR);
    }

    if (responses.IsEmpty())
    {
        return SendPeerError(
            request,
            StatusCode::SUCCESS);
    }

    Message response = {};

    SequenceNumber part = 1;

    while (responses.PopFront(response))
    {
        response.header.sequenceNumber = part++;

        if (responses.IsEmpty())
        {
            response.header.flags =
                MessageFlags::FINAL_PART;
        }

        if (!peerSender(response, context))
        {
            return false;
        }
    }

    return true;
}

bool QueryHandler::HandlePeerRequest(
    const WorkItem& item)
{
    const Message& request = item.message;

    if (request.header.processId <= 0 ||
        request.header.requestId == 0 ||
        request.header.payloadSize != 0 ||
        (request.header.type == MessageType::GET_DATA &&
            request.header.deviceId <= 0))
    {
        return SendPeerError(
            request,
            StatusCode::INVALID_REQUEST);
    }

    if (!registry.IsLocalRegistered(
        request.header.processId))
    {
        return SendPeerError(
            request,
            StatusCode::PROCESS_NOT_REGISTERED);
    }

    if (request.header.type ==
        MessageType::GET_DEVICE_NUMBERS)
    {
        return SendDeviceNumbers(request);
    }

    return SendDeviceData(request);
}

bool QueryHandler::HandlePeerResponse(
    const WorkItem& item)
{
    const MessageHeader& header =
        item.message.header;

    std::lock_guard<std::mutex> lock(mutex);

    PendingRequest pending = {};

    if (!requestIndex.Find(
        header.requestId,
        pending))
    {
        return false;
    }

    if (pending.deadline <=
        std::chrono::steady_clock::now())
    {
        return false;
    }

    if (pending.processId != header.processId ||
        pending.deviceId != header.deviceId)
    {
        return false;
    }

    MessageType expectedType =
        pending.type == RequestType::GET_DATA
        ? MessageType::GET_DATA_RESULT
        : MessageType::DEVICE_NUMBERS_RESULT;

    if (header.type != expectedType)
    {
        return false;
    }

    bool finalPart =
        header.flags == MessageFlags::FINAL_PART;

    if (header.status != StatusCode::SUCCESS &&
        (!finalPart || header.payloadSize != 0))
    {
        return false;
    }

    if (header.type ==
        MessageType::DEVICE_NUMBERS_RESULT &&
        header.payloadSize % sizeof(std::uint32_t) != 0)
    {
        return false;
    }

    QueryRoute* route =
        routes.Find(header.requestId);

    if (route == nullptr)
    {
        return false;
    }

    if (header.status == StatusCode::SUCCESS &&
        header.sequenceNumber != route->nextPart)
    {
        return false;
    }

    QueryRoute destination = *route;

    ProcessInfo info = {};

    if (!registry.Find(
        pending.processId, info) ||
        !info.localRegistered ||
        info.localSocket != destination.socket ||
        info.localGeneration != destination.generation)
    {
        requestIndex.Cancel(header.requestId);
        routes.Remove(header.requestId);

        return false;
    }

    Message response = item.message;

    response.header.requestId =
        destination.originalRequestId;

    if (!localSender(
        destination.socket,
        destination.generation,
        response,
        context))
    {
        return false;
    }

    if (finalPart)
    {
        requestIndex.Cancel(header.requestId);
        routes.Remove(header.requestId);
    }
    else
    {
        route->nextPart++;
    }

    return true;
}

std::size_t QueryHandler::ProcessTimeouts()
{
    std::lock_guard<std::mutex> lock(mutex);

    constexpr std::size_t batchSize = 128;

    RequestId expired[batchSize] = {};

    std::size_t count =
        requestIndex.GetExpiredIds(
            expired,
            batchSize);

    std::size_t processed = 0;

    for (std::size_t i = 0; i < count; i++)
    {
        PendingRequest pending = {};

        if (!requestIndex.TakeExpired(
            expired[i], pending))
        {
            continue;
        }

        QueryRoute* route =
            routes.Find(expired[i]);

        if (route == nullptr)
        {
            continue;
        }

        QueryRoute destination = *route;

        routes.Remove(expired[i]);

        Message response = {};

        Protocol::InitializeMessage(
            response,
            pending.type == RequestType::GET_DATA
            ? MessageType::GET_DATA_RESULT
            : MessageType::DEVICE_NUMBERS_RESULT);

        response.header.processId =
            pending.processId;

        response.header.deviceId =
            pending.deviceId;

        response.header.requestId =
            destination.originalRequestId;

        response.header.status = StatusCode::TIMEOUT;

        response.header.flags =
            MessageFlags::FINAL_PART;

        localSender(
            destination.socket,
            destination.generation,
            response,
            context);

        processed++;
    }

    return processed;
}

bool QueryHandler::Handle(const WorkItem& item)
{
    if (!Protocol::ValidateHeader(
        item.message.header))
    {
        return false;
    }

    switch (item.message.header.type)
    {
    case MessageType::GET_DEVICE_NUMBERS:
    case MessageType::GET_DATA:
    {
        if (item.source == MessageSource::LOCAL)
        {
            return HandleLocalRequest(item);
        }

        if (item.source == MessageSource::PEER)
        {
            return HandlePeerRequest(item);
        }

        return false;
    }

    case MessageType::DEVICE_NUMBERS_RESULT:
    case MessageType::GET_DATA_RESULT:
    {
        return item.source == MessageSource::PEER &&
            HandlePeerResponse(item);
    }

    default:
    {
        return false;
    }
    }
}
