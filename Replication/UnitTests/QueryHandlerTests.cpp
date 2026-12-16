#include "../Replicator/QueryHandler.h"
#include "TestUtils.h"
#include "Tests.h"

#include <chrono>
#include <thread>
#include <cstring>
#include <memory>

namespace
{
    struct QueryTestContext
    {
        Message localMessages[16] = {};
        Message peerMessages[16] = {};

        std::size_t localCount = 0;
        std::size_t peerCount = 0;

        SOCKET lastSocket = INVALID_SOCKET;

        ConnectionGeneration lastGeneration = 0;

        bool peerAvailable = true;
    };

    bool CaptureLocalQuery(
        SOCKET socket,
        ConnectionGeneration generation,
        const Message& message,
        void* rawContext)
    {
        auto* context =
            static_cast<QueryTestContext*>(
                rawContext);

        if (context->localCount >= 16)
        {
            return false;
        }

        context->lastSocket = socket;
        context->lastGeneration = generation;

        context->localMessages[
            context->localCount++] = message;

        return true;
    }

    bool CapturePeerQuery(
        const Message& message,
        void* rawContext)
    {
        auto* context =
            static_cast<QueryTestContext*>(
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

    struct QueryFixture
    {
        ProcessRegistry registry;
        RequestIndex requests;
        ProcessDeviceIndex devices;

        QueryTestContext context;

        QueryHandler handler;

        QueryFixture()
            : handler(
                ReplicatorId::FIRST,
                registry,
                requests,
                devices,
                CaptureLocalQuery,
                CapturePeerQuery,
                &context)
        {
        }

        void RegisterProcess()
        {
            registry.RegisterLocal(
                1,
                static_cast<SOCKET>(100),
                1);
        }
    };

    WorkItem CreateQuery(
        MessageType type,
        MessageSource source,
        DeviceId deviceId = 0)
    {
        WorkItem item = {};

        Protocol::InitializeMessage(
            item.message,
            type);

        item.message.header.processId = 1;
        item.message.header.deviceId = deviceId;
        item.message.header.requestId = 50;

        item.source = source;

        item.sourceSocket =
            static_cast<SOCKET>(100);

        item.generation = 1;

        return item;
    }

    WorkItem CreateQueryResponse(
        MessageType type,
        RequestId requestId,
        DeviceId deviceId,
        bool finalPart)
    {
        WorkItem item =
            CreateQuery(
                type,
                MessageSource::PEER,
                deviceId);

        item.message.header.requestId = requestId;

        item.message.header.flags =
            finalPart
            ? MessageFlags::FINAL_PART
            : MessageFlags::NONE;

        item.message.header.sequenceNumber = 1;

        return item;
    }

    std::uint32_t DecodeDeviceId(
        const unsigned char* data)
    {
        return
            (static_cast<std::uint32_t>(data[0]) << 24) |
            (static_cast<std::uint32_t>(data[1]) << 16) |
            (static_cast<std::uint32_t>(data[2]) << 8) |
            static_cast<std::uint32_t>(data[3]);
    }
}

void TestQueryHandlerLocalRequest()
{
    auto fixtureStorage = std::make_unique<QueryFixture>();
    QueryFixture& fixture = *fixtureStorage;

    WorkItem request =
        CreateQuery(
            MessageType::GET_DEVICE_NUMBERS,
            MessageSource::LOCAL);

    Check(
        fixture.handler.Handle(request),
        "Handle unregistered query request");

    Check(
        fixture.context.localMessages[0]
        .header.status ==
        StatusCode::PROCESS_NOT_REGISTERED,
        "Reject query from unregistered process");

    fixture.RegisterProcess();

    Check(
        fixture.handler.Handle(request),
        "Forward registered process query");

    Check(
        fixture.requests.Size() == 1,
        "Track pending query request");

    Check(
        fixture.context.peerCount == 1 &&
        fixture.context.peerMessages[0]
        .header.type ==
        MessageType::GET_DEVICE_NUMBERS,
        "Forward device number request");

    RequestId forwardedId =
        fixture.context.peerMessages[0]
        .header.requestId;

    Check(
        forwardedId != 50 &&
        forwardedId != 0,
        "Assign internal query identifier");

    WorkItem wrongResponse =
        CreateQueryResponse(
            MessageType::GET_DATA_RESULT,
            forwardedId,
            0,
            true);

    Check(
        !fixture.handler.Handle(wrongResponse) &&
        fixture.requests.Size() == 1,
        "Reject mismatched query response type");

    WorkItem response =
        CreateQueryResponse(
            MessageType::DEVICE_NUMBERS_RESULT,
            forwardedId,
            0,
            true);

    unsigned char payload[4] = {
        0, 0, 0, 10
    };

    Protocol::SetPayload(
        response.message,
        payload,
        sizeof(payload));

    Check(
        fixture.handler.Handle(response),
        "Handle valid peer query response");

    Check(
        fixture.requests.Size() == 0,
        "Complete query after final response");

    Check(
        fixture.context.localCount == 2 &&
        fixture.context.localMessages[1]
        .header.requestId == 50,
        "Restore original client request identifier");

    Check(
        fixture.context.lastSocket ==
        static_cast<SOCKET>(100) &&
        fixture.context.lastGeneration == 1,
        "Route response to original connection");

    Check(
        !fixture.handler.Handle(response),
        "Reject response for completed query");
}

void TestQueryHandlerDeviceNumbers()
{
    auto fixtureStorage = std::make_unique<QueryFixture>();
    QueryFixture& fixture = *fixtureStorage;

    fixture.RegisterProcess();

    int value = 100;

    Check(
        fixture.devices.AddData(
            1, 10, 1, &value, sizeof(value)),
        "Store first device");

    Check(
        fixture.devices.AddData(
            1, 20, 2, &value, sizeof(value)),
        "Store second device");

    WorkItem request =
        CreateQuery(
            MessageType::GET_DEVICE_NUMBERS,
            MessageSource::PEER);

    Check(
        fixture.handler.Handle(request),
        "Handle peer device number request");

    Check(
        fixture.context.peerCount == 1,
        "Return device numbers response");

    const Message& response =
        fixture.context.peerMessages[0];

    Check(
        response.header.type ==
        MessageType::DEVICE_NUMBERS_RESULT &&
        response.header.status ==
        StatusCode::SUCCESS &&
        response.header.flags ==
        MessageFlags::FINAL_PART,
        "Return successful final device list");

    Check(
        response.header.payloadSize == 8,
        "Encode two device identifiers");

    Check(
        DecodeDeviceId(response.payload) == 10 &&
        DecodeDeviceId(response.payload + 4) == 20,
        "Return correct device identifiers");

    fixture.devices.Clear();

    Check(
        fixture.handler.Handle(request),
        "Handle empty device list");

    Check(
        fixture.context.peerMessages[1]
        .header.payloadSize == 0 &&
        fixture.context.peerMessages[1]
        .header.flags == MessageFlags::FINAL_PART,
        "Return empty final device list");
}

void TestQueryHandlerDeviceData()
{
    auto fixtureStorage = std::make_unique<QueryFixture>();
    QueryFixture& fixture = *fixtureStorage;

    fixture.RegisterProcess();

    int first = 100;
    int second = 200;
    int third = 300;

    Check(
        fixture.devices.AddData(
            1, 10, 1, &first, sizeof(first)) &&
        fixture.devices.AddData(
            1, 10, 2, &second, sizeof(second)) &&
        fixture.devices.AddData(
            1, 10, 3, &third, sizeof(third)),
        "Store device history for query");

    WorkItem request =
        CreateQuery(
            MessageType::GET_DATA,
            MessageSource::PEER,
            10);

    Check(
        fixture.handler.Handle(request),
        "Handle peer device data request");

    Check(
        fixture.context.peerCount == 3,
        "Return all device history records");

    Check(
        fixture.context.peerMessages[0]
        .header.flags == MessageFlags::NONE &&
        fixture.context.peerMessages[1]
        .header.flags == MessageFlags::NONE &&
        fixture.context.peerMessages[2]
        .header.flags == MessageFlags::FINAL_PART,
        "Mark only last history record as final");

    bool correctValues = true;

    for (int i = 0; i < 3; i++)
    {
        int value = 0;

        const Message& response =
            fixture.context.peerMessages[i];

        if (response.header.payloadSize != sizeof(int))
        {
            correctValues = false;
            break;
        }

        std::memcpy(
            &value,
            response.payload,
            sizeof(value));

        if (value != (i + 1) * 100 ||
            response.header.sequenceNumber != i + 1)
        {
            correctValues = false;
            break;
        }
    }

    Check(
        correctValues,
        "Preserve device history values and order");

    request.message.header.deviceId = 999;

    Check(
        fixture.handler.Handle(request),
        "Handle unknown device request");

    Check(
        fixture.context.peerMessages[3]
        .header.status ==
        StatusCode::DEVICE_NOT_FOUND,
        "Return device not found status");
}

void TestQueryHandlerMultipartResponse()
{
    auto fixtureStorage = std::make_unique<QueryFixture>();
    QueryFixture& fixture = *fixtureStorage;

    fixture.RegisterProcess();

    WorkItem request =
        CreateQuery(
            MessageType::GET_DATA,
            MessageSource::LOCAL,
            10);

    Check(
        fixture.handler.Handle(request),
        "Submit multipart query request");

    RequestId id =
        fixture.context.peerMessages[0]
        .header.requestId;

    WorkItem response =
        CreateQueryResponse(
            MessageType::GET_DATA_RESULT,
            id,
            10,
            false);

    int value = 100;

    Protocol::SetPayload(
        response.message,
        &value,
        sizeof(value));

    response.message.header.sequenceNumber = 1;

    Check(
        fixture.handler.Handle(response),
        "Handle first query response part");

    Check(
        fixture.requests.Size() == 1,
        "Keep request pending before final part");

    response.message.header.flags =
        MessageFlags::FINAL_PART;

    response.message.header.sequenceNumber = 2;

    Check(
        fixture.handler.Handle(response),
        "Handle final query response part");

    Check(
        fixture.requests.Size() == 0 &&
        fixture.context.localCount == 2,
        "Complete multipart request");

    Check(
        fixture.context.localMessages[0]
        .header.requestId == 50 &&
        fixture.context.localMessages[1]
        .header.requestId == 50,
        "Preserve client request ID across all parts");
}

void TestQueryHandlerUnavailableAndTimeout()
{
    auto fixtureStorage = std::make_unique<QueryFixture>();
    QueryFixture& fixture = *fixtureStorage;

    fixture.RegisterProcess();

    WorkItem request =
        CreateQuery(
            MessageType::GET_DATA,
            MessageSource::LOCAL,
            10);

    fixture.context.peerAvailable = false;

    Check(
        fixture.handler.Handle(request),
        "Handle query during peer outage");

    Check(
        fixture.context.localMessages[0]
        .header.status ==
        StatusCode::PEER_UNAVAILABLE,
        "Return peer unavailable status");

    Check(
        fixture.requests.Size() == 0,
        "Remove unsent query request");

    fixture.context.peerAvailable = true;

    Check(
        fixture.handler.Handle(request),
        "Submit query for timeout test");

    Check(
        fixture.handler.ProcessTimeouts() == 0,
        "Do not expire active query");

    std::this_thread::sleep_for(
        std::chrono::milliseconds(
            Config::REQUEST_TIMEOUT_MS + 100));

    Check(
        fixture.handler.ProcessTimeouts() == 1,
        "Process expired query");

    Check(
        fixture.requests.Size() == 0,
        "Remove expired query request");

    Check(
        fixture.context.localMessages[1]
        .header.status == StatusCode::TIMEOUT &&
        fixture.context.localMessages[1]
        .header.requestId == 50,
        "Notify original process about timeout");

    Check(
        fixture.handler.ProcessTimeouts() == 0,
        "Do not repeat timeout notification");
}

void TestQueryHandlerLargeDeviceList()
{
    auto fixtureStorage = std::make_unique<QueryFixture>();
    QueryFixture& fixture = *fixtureStorage;

    fixture.RegisterProcess();

    constexpr int deviceCount = 1100;

    int value = 1;

    bool inserted = true;

    for (int i = 1; i <= deviceCount; i++)
    {
        if (!fixture.devices.AddData(
            1, i, i, &value, sizeof(value)))
        {
            inserted = false;
            break;
        }
    }

    Check(
        inserted,
        "Store large device list");

    WorkItem request =
        CreateQuery(
            MessageType::GET_DEVICE_NUMBERS,
            MessageSource::PEER);

    Check(
        fixture.handler.Handle(request),
        "Handle large device number request");

    Check(
        fixture.context.peerCount == 2,
        "Split large device list into multiple frames");

    Check(
        fixture.context.peerMessages[0]
        .header.flags == MessageFlags::NONE &&
        fixture.context.peerMessages[1]
        .header.flags == MessageFlags::FINAL_PART,
        "Mark final device list frame");

    int expectedId = 1;

    bool correct = true;

    for (std::size_t i = 0;
        i < fixture.context.peerCount;
        i++)
    {
        const Message& message =
            fixture.context.peerMessages[i];

        for (std::size_t offset = 0;
            offset < message.header.payloadSize;
            offset += 4)
        {
            if (DecodeDeviceId(
                message.payload + offset) !=
                static_cast<std::uint32_t>(expectedId))
            {
                correct = false;
            }

            expectedId++;
        }
    }

    Check(
        correct &&
        expectedId == deviceCount + 1,
        "Return all device IDs without truncation");
}


void TestQueryHandlerProcessIsolation()
{
    auto fixtureStorage =
        std::make_unique<QueryFixture>();

    QueryFixture& fixture = *fixtureStorage;

    fixture.RegisterProcess();

    fixture.registry.RegisterLocal(
        2,
        static_cast<SOCKET>(200),
        1);

    int first = 100;
    int second = 200;

    Check(
        fixture.devices.AddData(
            1, 10, 1, &first, sizeof(first)) &&
        fixture.devices.AddData(
            2, 10, 2, &second, sizeof(second)) &&
        fixture.devices.AddData(
            2, 20, 3, &second, sizeof(second)),
        "Store independent process device histories");

    WorkItem request = CreateQuery(
        MessageType::GET_DEVICE_NUMBERS,
        MessageSource::PEER);

    Check(
        fixture.handler.Handle(request),
        "Query first process device list");

    Check(
        fixture.context.peerMessages[0]
        .header.payloadSize == 4 &&
        DecodeDeviceId(
            fixture.context.peerMessages[0]
            .payload) == 10,
        "Return only devices of requesting process");

    request.message.header.processId = 2;

    Check(
        fixture.handler.Handle(request),
        "Query second process device list");

    Check(
        fixture.context.peerMessages[1]
        .header.payloadSize == 8,
        "Return separate second process device list");

    request = CreateQuery(
        MessageType::GET_DATA,
        MessageSource::PEER,
        10);

    Check(
        fixture.handler.Handle(request),
        "Query first process device history");

    int value = 0;

    std::memcpy(
        &value,
        fixture.context.peerMessages[2].payload,
        sizeof(value));

    Check(
        value == 100,
        "Return only first process device data");

    request.message.header.processId = 2;

    Check(
        fixture.handler.Handle(request),
        "Query second process device history");

    std::memcpy(
        &value,
        fixture.context.peerMessages[3].payload,
        sizeof(value));

    Check(
        value == 200,
        "Return only second process device data");

    request.message.header.processId = 1;
    request.message.header.deviceId = 20;

    Check(
        fixture.handler.Handle(request),
        "Handle query for another process device");

    Check(
        fixture.context.peerMessages[4]
        .header.status ==
        StatusCode::DEVICE_NOT_FOUND,
        "Prevent reading another process device");
}


void TestQueryHandlerResponseOrdering()
{
    auto fixtureStorage =
        std::make_unique<QueryFixture>();

    QueryFixture& fixture = *fixtureStorage;

    fixture.RegisterProcess();

    WorkItem request = CreateQuery(
        MessageType::GET_DATA,
        MessageSource::LOCAL,
        10);

    Check(
        fixture.handler.Handle(request),
        "Submit ordered query request");

    RequestId id =
        fixture.context.peerMessages[0]
        .header.requestId;

    WorkItem response = CreateQueryResponse(
        MessageType::GET_DATA_RESULT,
        id,
        10,
        false);

    int value = 100;

    Protocol::SetPayload(
        response.message,
        &value,
        sizeof(value));

    response.message.header.sequenceNumber = 2;

    Check(
        !fixture.handler.Handle(response),
        "Reject response part before first part");

    Check(
        fixture.context.localCount == 0,
        "Do not forward out-of-order response");

    response.message.header.sequenceNumber = 1;

    Check(
        fixture.handler.Handle(response),
        "Accept first response part");

    Check(
        !fixture.handler.Handle(response),
        "Reject duplicate response part");

    response.message.header.sequenceNumber = 2;

    response.message.header.flags =
        MessageFlags::FINAL_PART;

    Check(
        fixture.handler.Handle(response),
        "Accept final response in correct order");

    Check(
        fixture.context.localCount == 2 &&
        fixture.requests.Size() == 0,
        "Complete correctly ordered query");
}

