#include "../Process/ProcessClient.h"
#include "../Replicator/LocalIO.h"

#include "TestUtils.h"
#include "Tests.h"

#include <memory>
#include <cstring>

namespace
{
    struct ClientTestContext
    {
        LocalIO* localIO = nullptr;

        ProcessRegistry* registry = nullptr;
    };

    void HandleClientTestRequest(
        const WorkItem& item,
        void* rawContext)
    {
        auto* context =
            static_cast<ClientTestContext*>(
                rawContext);

        if (context == nullptr ||
            context->localIO == nullptr ||
            context->registry == nullptr)
        {
            return;
        }

        const Message& request = item.message;

        Message response = {};

        MessageType responseType =
            MessageType::ERROR_RESPONSE;

        switch (request.header.type)
        {
        case MessageType::REGISTER_PROCESS:
            responseType =
                MessageType::REGISTER_RESULT;
            break;

        case MessageType::SEND_DATA:
            responseType =
                MessageType::SEND_DATA_RESULT;
            break;

        case MessageType::GET_DEVICE_NUMBERS:
            responseType =
                MessageType::DEVICE_NUMBERS_RESULT;
            break;

        case MessageType::GET_DATA:
            responseType =
                MessageType::GET_DATA_RESULT;
            break;

        default:
            break;
        }

        Protocol::InitializeMessage(
            response,
            responseType);

        response.header.processId =
            request.header.processId;

        response.header.requestId =
            request.header.requestId;

        response.header.deviceId =
            request.header.deviceId;

        response.header.flags =
            MessageFlags::FINAL_PART;

        response.header.sequenceNumber = 1;

        response.header.status =
            StatusCode::SUCCESS;

        switch (request.header.type)
        {
        case MessageType::REGISTER_PROCESS:
            if (!context->registry->RegisterLocal(
                request.header.processId,
                item.sourceSocket,
                item.generation))
            {
                response.header.status =
                    StatusCode::PROCESS_ALREADY_REGISTERED;
            }
            break;

        case MessageType::SEND_DATA:
        {
            int value = 0;

            if (request.header.deviceId != 10 ||
                request.header.payloadSize !=
                sizeof(value))
            {
                response.header.status =
                    StatusCode::INVALID_REQUEST;

                break;
            }

            std::memcpy(
                &value,
                request.payload,
                sizeof(value));

            if (value != 250)
            {
                response.header.status =
                    StatusCode::INVALID_REQUEST;
            }
            else
            {
                response.header.messageId = 101;
            }

            break;
        }

        case MessageType::GET_DEVICE_NUMBERS:
        {
            std::uint32_t ids[2] =
            {
                htonl(10),
                htonl(20)
            };

            response.header.flags =
                MessageFlags::NONE;

            if (!Protocol::SetPayload(
                response,
                ids,
                sizeof(std::uint32_t)))
            {
                return;
            }

            if (!context->localIO->QueueResponse(
                item.sourceSocket,
                item.generation,
                response))
            {
                return;
            }

            response.header.sequenceNumber = 2;

            response.header.flags =
                MessageFlags::FINAL_PART;

            if (!Protocol::SetPayload(
                response,
                &ids[1],
                sizeof(std::uint32_t)))
            {
                return;
            }

            break;
        }

        case MessageType::GET_DATA:
        {
            if (request.header.deviceId != 10)
            {
                response.header.status =
                    StatusCode::DEVICE_NOT_FOUND;

                break;
            }

            int value = 250;

            response.header.messageId = 101;

            response.header.flags =
                MessageFlags::NONE;

            if (!Protocol::SetPayload(
                response,
                &value,
                sizeof(value)))
            {
                return;
            }

            if (!context->localIO->QueueResponse(
                item.sourceSocket,
                item.generation,
                response))
            {
                return;
            }

            value = 350;

            response.header.messageId = 102;

            response.header.sequenceNumber = 2;

            response.header.flags =
                MessageFlags::FINAL_PART;

            if (!Protocol::SetPayload(
                response,
                &value,
                sizeof(value)))
            {
                return;
            }

            break;
        }

        default:
            response.header.status =
                StatusCode::INVALID_REQUEST;
            break;
        }

        context->localIO->QueueResponse(
            item.sourceSocket,
            item.generation,
            response);
    }

    struct ClientTestFixture
    {
        ProcessRegistry registry;

        WorkerPool workers;

        LocalIO localIO;

        ClientTestContext context;

        ProcessClient client;

        ClientTestFixture()
            : workers(2, 64),
            localIO(registry, workers),
            client(ReplicatorId::FIRST)
        {
            context.localIO = &localIO;

            context.registry = &registry;
        }

        bool Start()
        {
            if (!workers.Start(
                HandleClientTestRequest,
                &context))
            {
                return false;
            }

            if (!localIO.Start(
                Config::REPLICATOR_1_LOCAL_PORT))
            {
                workers.Stop();

                return false;
            }

            return true;
        }

        ~ClientTestFixture()
        {
            client.Disconnect();

            localIO.Stop();

            workers.Stop();
        }
    };
}

void TestProcessClientRegistration()
{
    Check(
        SocketUtils::Initialize(),
        "Initialize sockets for client registration");

    {
        auto fixture =
            std::make_unique<ClientTestFixture>();

        Check(
            fixture->Start(),
            "Start local server for client registration");

        Check(
            !fixture->client.IsConnected(),
            "Client initially disconnected");

        Check(
            !fixture->client.RegisterProcess(0),
            "Reject invalid process identifier");

        Check(
            fixture->client.RegisterProcess(5),
            "Register process over TCP");

        Check(
            fixture->client.IsConnected(),
            "Client connected after registration");

        Check(
            fixture->client.GetProcessId() == 5,
            "Store registered process identifier");

        Check(
            fixture->registry.IsLocalRegistered(5),
            "Register process on server side");

        Check(
            !fixture->client.RegisterProcess(6),
            "Reject changing registered process identifier");

        fixture->client.Disconnect();

        Check(
            !fixture->client.IsConnected(),
            "Disconnect process client");

        Check(
            fixture->client.GetProcessId() == 0,
            "Clear process identifier after disconnect");
    }

    SocketUtils::Cleanup();
}

void TestProcessClientSendData()
{
    Check(
        SocketUtils::Initialize(),
        "Initialize sockets for client data transfer");

    {
        auto fixture =
            std::make_unique<ClientTestFixture>();

        Check(
            fixture->Start(),
            "Start local server for data transfer");

        int value = 250;

        Check(
            !fixture->client.SendDeviceData(
                10,
                &value,
                sizeof(value)),
            "Reject data from unregistered client");

        Check(
            fixture->client.RegisterProcess(5),
            "Register process before sending data");

        Check(
            !fixture->client.SendDeviceData(
                0,
                &value,
                sizeof(value)),
            "Reject invalid device identifier");

        Check(
            !fixture->client.SendDeviceData(
                10,
                nullptr,
                sizeof(value)),
            "Reject null device data");

        Check(
            fixture->client.SendDeviceData(
                10,
                &value,
                sizeof(value)),
            "Send device data over TCP");

        struct DeviceReading
        {
            DeviceId deviceId;

            int value;
        };

        DeviceReading reading = { 10, 250 };

        Check(
            !fixture->client.SendData(
                6,
                &reading,
                static_cast<int>(sizeof(reading))),
            "Reject incorrect process identifier");

        Check(
            fixture->client.SendData(
                5,
                &reading,
                static_cast<int>(sizeof(reading))),
            "Send data using required service interface");

        Check(
            fixture->client.GetLastStatus() ==
            StatusCode::SUCCESS,
            "Receive successful data acceptance status");
    }

    SocketUtils::Cleanup();
}

void TestProcessClientDeviceNumbers()
{
    Check(
        SocketUtils::Initialize(),
        "Initialize sockets for device number query");

    {
        auto fixture =
            std::make_unique<ClientTestFixture>();

        Check(
            fixture->Start(),
            "Start local server for device number query");

        Check(
            fixture->client.RegisterProcess(5),
            "Register process before device number query");

        LinkedList<DeviceId> deviceIds;

        Check(
            fixture->client.GetDeviceNumbers(
                deviceIds),
            "Receive multipart device number response");

        Check(
            deviceIds.Size() == 2,
            "Receive both remote device identifiers");

        DeviceId first = 0;

        DeviceId second = 0;

        Check(
            deviceIds.PopFront(first),
            "Read first device identifier");

        Check(
            deviceIds.PopFront(second),
            "Read second device identifier");

        Check(
            first == 10 && second == 20,
            "Decode device identifiers in correct order");
    }

    SocketUtils::Cleanup();
}

void TestProcessClientDeviceData()
{
    Check(
        SocketUtils::Initialize(),
        "Initialize sockets for device data query");

    {
        auto fixture =
            std::make_unique<ClientTestFixture>();

        Check(
            fixture->Start(),
            "Start local server for device data query");

        Check(
            fixture->client.RegisterProcess(5),
            "Register process before device data query");

        LinkedList<ReceivedDeviceData> records;

        Check(
            fixture->client.GetData(10, records),
            "Receive multipart device history");

        Check(
            records.Size() == 2,
            "Receive both device records");

        auto record =
            std::make_unique<ReceivedDeviceData>();

        Check(
            records.PopFront(*record),
            "Read first device record");

        Check(
            record->messageId == 101 &&
            record->dataSize == sizeof(int),
            "Validate first record metadata");

        int value = 0;

        std::memcpy(
            &value,
            record->data,
            sizeof(value));

        Check(
            value == 250,
            "Validate first record value");

        Check(
            records.PopFront(*record),
            "Read second device record");

        Check(
            record->messageId == 102 &&
            record->dataSize == sizeof(int),
            "Validate second record metadata");

        std::memcpy(
            &value,
            record->data,
            sizeof(value));

        Check(
            value == 350,
            "Validate second record value");

        Check(
            !fixture->client.GetData(99, records),
            "Reject query for nonexistent device");

        Check(
            fixture->client.GetLastStatus() ==
            StatusCode::DEVICE_NOT_FOUND,
            "Receive device not found status");

        Check(
            records.IsEmpty(),
            "Keep result empty after failed query");

        Check(
            fixture->client.GetData(10, records),
            "Continue communication after failed query");

        Check(
            records.Size() == 2,
            "Receive complete history after previous error");
    }

    SocketUtils::Cleanup();
}