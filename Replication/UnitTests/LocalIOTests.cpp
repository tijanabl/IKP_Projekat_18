#include "../Replicator/LocalIO.h"
#include "TestUtils.h"
#include "Tests.h"

#include <atomic>
#include <chrono>
#include <thread>
#include <memory>

namespace
{
    constexpr std::uint16_t TEST_PORT = 15001;

    struct LocalIOTestContext
    {
        LocalIO* localIO = nullptr;
        ProcessRegistry* registry = nullptr;

        std::atomic<int> receivedCount{ 0 };
        std::atomic<bool> responseQueued{ false };
        std::atomic<bool> delayRegistration{ false };
        std::atomic<bool> registrationEntered{ false };
        std::atomic<bool> releaseRegistration{ false };
        std::atomic<bool> registrationSucceeded{ false };
    };

    template <typename Predicate>
    bool WaitUntil(Predicate predicate)
    {
        auto deadline =
            std::chrono::steady_clock::now() +
            std::chrono::seconds(5);

        while (std::chrono::steady_clock::now() <
            deadline)
        {
            if (predicate())
            {
                return true;
            }

            std::this_thread::sleep_for(
                std::chrono::milliseconds(5));
        }

        return predicate();
    }

    void HandleLocalTestMessage(
        const WorkItem& item,
        void* rawContext)
    {
        auto* context =
            static_cast<LocalIOTestContext*>(
                rawContext);

        Message response = {};

        if (item.message.header.type ==
            MessageType::REGISTER_PROCESS)
        {
            if (context->delayRegistration.load())
            {
                context->registrationEntered.store(true);

                if (!WaitUntil([&]()
                    {
                        return context->releaseRegistration.load();
                    }))
                {
                    return;
                }
            }

            bool registered =
                context->localIO
                ->RegisterCurrentConnection(item);

            context->registrationSucceeded.store(registered);

            Protocol::InitializeMessage(
                response,
                MessageType::REGISTER_RESULT);

            response.header.status =
                registered
                ? StatusCode::SUCCESS
                : StatusCode::PROCESS_ALREADY_REGISTERED;
        }
        else
        {
            Protocol::InitializeMessage(
                response,
                MessageType::SEND_DATA_RESULT);

            response.header.status =
                StatusCode::SUCCESS;
        }

        response.header.processId =
            item.message.header.processId;

        response.header.requestId =
            item.message.header.requestId;

        bool queued =
            context->localIO->QueueResponse(
                item.sourceSocket,
                item.generation,
                response);

        context->responseQueued.store(queued);

        context->receivedCount.fetch_add(1);
    }

    struct LocalIOFixture
    {
        ProcessRegistry registry;

        WorkerPool workers;

        LocalIOTestContext context;

        LocalIO localIO;

        LocalIOFixture()
            : workers(2, 32),
            localIO(registry, workers)
        {
            context.localIO = &localIO;
            context.registry = &registry;
        }

        bool Start()
        {
            if (!workers.Start(
                HandleLocalTestMessage,
                &context))
            {
                return false;
            }

            if (!localIO.Start(TEST_PORT))
            {
                workers.Stop();

                return false;
            }

            return true;
        }

        ~LocalIOFixture()
        {
            localIO.Stop();
            workers.Stop();
        }
    };

    SOCKET ConnectTestClient()
    {
        SOCKET socket =
            SocketUtils::Connect(
                "127.0.0.1",
                TEST_PORT);

        if (socket == INVALID_SOCKET)
        {
            return INVALID_SOCKET;
        }

        if (!SocketUtils::SetNonBlocking(
            socket, true))
        {
            SocketUtils::CloseSocket(socket);

            return INVALID_SOCKET;
        }

        return socket;
    }

    bool SendTestMessage(
        SOCKET socket,
        const Message& message)
    {
        SendFrame frame;

        if (!frame.Prepare(message))
        {
            return false;
        }

        bool successful = false;

        WaitUntil([&]()
            {
                FrameResult result =
                    frame.Send(socket);

                if (result == FrameResult::COMPLETE)
                {
                    successful = true;

                    return true;
                }

                return result != FrameResult::WOULD_BLOCK &&
                    result != FrameResult::INCOMPLETE;
            });

        return successful;
    }

    bool ReceiveTestMessage(
        SOCKET socket,
        Message& message)
    {
        ReceiveFrame frame;

        bool successful = false;

        WaitUntil([&]()
            {
                FrameResult result =
                    frame.Receive(socket);

                if (result == FrameResult::COMPLETE)
                {
                    successful =
                        frame.GetMessage(message);

                    return true;
                }

                return result != FrameResult::WOULD_BLOCK &&
                    result != FrameResult::INCOMPLETE;
            });

        return successful;
    }

    Message CreateLocalMessage(
        MessageType type,
        ProcessId processId,
        RequestId requestId)
    {
        Message message = {};

        Protocol::InitializeMessage(
            message,
            type);

        message.header.processId = processId;
        message.header.requestId = requestId;

        return message;
    }

    bool RegisterTestClient(
        SOCKET socket,
        ProcessId processId)
    {
        Message request =
            CreateLocalMessage(
                MessageType::REGISTER_PROCESS,
                processId,
                1);

        Message response = {};

        return SendTestMessage(socket, request) &&
            ReceiveTestMessage(socket, response) &&
            response.header.type ==
            MessageType::REGISTER_RESULT &&
            response.header.status ==
            StatusCode::SUCCESS &&
            response.header.processId == processId &&
            response.header.requestId == 1;
    }
}

void TestLocalIOCommunication()
{
    Check(
        SocketUtils::Initialize(),
        "Initialize sockets for local communication");

    {
        auto fixture =
            std::make_unique<LocalIOFixture>();

        Check(
            fixture->Start(),
            "Start local communication service");

        Check(
            fixture->localIO.IsRunning(),
            "Local communication service is running");

        SOCKET client = ConnectTestClient();

        Check(
            client != INVALID_SOCKET,
            "Connect local process over TCP");

        Check(
            WaitUntil([&]()
                {
                    return fixture->localIO
                        .GetConnectionCount() == 1;
                }),
            "Accept local process connection");

        Check(
            RegisterTestClient(client, 1),
            "Register local process through TCP");

        Check(
            fixture->registry.IsLocalRegistered(1),
            "Store registered process in registry");

        Message request =
            CreateLocalMessage(
                MessageType::SEND_DATA,
                1,
                2);

        request.header.deviceId = 10;

        int value = 100;

        Check(
            Protocol::SetPayload(
                request,
                &value,
                sizeof(value)),
            "Prepare local process data");

        Check(
            SendTestMessage(client, request),
            "Send local process data through TCP");

        Message response = {};

        Check(
            ReceiveTestMessage(client, response),
            "Receive worker response through TCP");

        Check(
            response.header.type ==
            MessageType::SEND_DATA_RESULT &&
            response.header.status ==
            StatusCode::SUCCESS &&
            response.header.requestId == 2,
            "Return correct local process response");

        Check(
            WaitUntil([&]()
                {
                    return fixture->context
                        .receivedCount.load() == 2;
                }),
            "Dispatch both messages to worker pool");

        Check(
            fixture->context.responseQueued.load(),
            "Queue worker response successfully");

        SocketUtils::CloseSocket(client);

        Check(
            WaitUntil([&]()
                {
                    return fixture->localIO
                        .GetConnectionCount() == 0;
                }),
            "Remove disconnected local process");

        Check(
            !fixture->registry.IsLocalRegistered(1),
            "Unregister disconnected process");

        fixture->localIO.Stop();

        Check(
            !fixture->localIO.IsRunning(),
            "Stop local communication service");
    }

    SocketUtils::Cleanup();
}

void TestLocalIOMultipleConnections()
{
    Check(
        SocketUtils::Initialize(),
        "Initialize sockets for multiple connections");

    {
        auto fixture =
            std::make_unique<LocalIOFixture>();

        Check(
            fixture->Start(),
            "Start service for multiple processes");

        SOCKET first = ConnectTestClient();
        SOCKET second = ConnectTestClient();

        Check(
            first != INVALID_SOCKET &&
            second != INVALID_SOCKET,
            "Connect two local processes");

        Check(
            RegisterTestClient(first, 1),
            "Register first local process");

        Check(
            RegisterTestClient(second, 2),
            "Register second local process");

        Check(
            fixture->localIO.GetConnectionCount() == 2,
            "Maintain two independent connections");

        Message request =
            CreateLocalMessage(
                MessageType::SEND_DATA,
                2,
                10);

        request.header.deviceId = 10;

        int value = 200;

        Protocol::SetPayload(
            request,
            &value,
            sizeof(value));

        Check(
            SendTestMessage(first, request),
            "Send request with mismatched process ID");

        Check(
            WaitUntil([&]()
                {
                    return fixture->localIO
                        .GetConnectionCount() == 1;
                }),
            "Close connection using another process ID");

        Check(
            !fixture->registry.IsLocalRegistered(1) &&
            fixture->registry.IsLocalRegistered(2),
            "Preserve unaffected process registration");

        Check(
            SendTestMessage(second, request),
            "Send valid request from second process");

        Message response = {};

        Check(
            ReceiveTestMessage(second, response),
            "Receive response on correct connection");

        Check(
            response.header.processId == 2 &&
            response.header.requestId == 10,
            "Route response to correct process");

        SocketUtils::CloseSocket(first);
        SocketUtils::CloseSocket(second);

        Check(
            WaitUntil([&]()
                {
                    return fixture->localIO
                        .GetConnectionCount() == 0;
                }),
            "Remove all disconnected clients");
    }

    SocketUtils::Cleanup();
}

void TestLocalIOConnectionGeneration()
{
    Check(
        SocketUtils::Initialize(),
        "Initialize sockets for reconnection test");

    {
        auto fixture =
            std::make_unique<LocalIOFixture>();

        Check(
            fixture->Start(),
            "Start service for reconnection test");

        SOCKET first = ConnectTestClient();

        Check(
            first != INVALID_SOCKET &&
            RegisterTestClient(first, 1),
            "Register initial process connection");

        ProcessInfo oldInfo = {};

        Check(
            fixture->registry.Find(1, oldInfo),
            "Read initial connection generation");

        SocketUtils::CloseSocket(first);

        Check(
            WaitUntil([&]()
                {
                    return fixture->localIO
                        .GetConnectionCount() == 0;
                }),
            "Remove initial process connection");

        SOCKET second = ConnectTestClient();

        Check(
            second != INVALID_SOCKET &&
            RegisterTestClient(second, 1),
            "Register process after reconnection");

        ProcessInfo newInfo = {};

        Check(
            fixture->registry.Find(1, newInfo),
            "Read new connection generation");

        Check(
            newInfo.localGeneration >
            oldInfo.localGeneration,
            "Assign newer connection generation");

        Message response =
            CreateLocalMessage(
                MessageType::SEND_DATA_RESULT,
                1,
                10);

        Check(
            !fixture->localIO.QueueResponse(
                newInfo.localSocket,
                oldInfo.localGeneration,
                response),
            "Reject response for stale generation");

        Check(
            fixture->localIO.QueueResponse(
                newInfo.localSocket,
                newInfo.localGeneration,
                response),
            "Accept response for current generation");

        Message received = {};

        Check(
            ReceiveTestMessage(second, received) &&
            received.header.requestId == 10,
            "Deliver response to reconnected process");

        SocketUtils::CloseSocket(second);
    }

    SocketUtils::Cleanup();
}

void TestLocalIOStaleRegistration()
{
    Check(
        SocketUtils::Initialize(),
        "Initialize sockets for stale registration test");

    {
        auto fixture =
            std::make_unique<LocalIOFixture>();

        fixture->context.delayRegistration.store(true);

        Check(
            fixture->Start(),
            "Start service for stale registration test");

        SOCKET client = ConnectTestClient();

        Check(
            client != INVALID_SOCKET,
            "Connect client before delayed registration");

        auto request =
            std::make_unique<Message>();

        *request = CreateLocalMessage(
            MessageType::REGISTER_PROCESS,
            5,
            1);

        Check(
            SendTestMessage(client, *request),
            "Send delayed registration request");

        Check(
            WaitUntil([&]()
                {
                    return fixture->context
                        .registrationEntered.load();
                }),
            "Worker received registration request");

        SocketUtils::CloseSocket(client);

        Check(
            WaitUntil([&]()
                {
                    return fixture->localIO
                        .GetConnectionCount() == 0;
                }),
            "Remove connection before registration");

        fixture->context.releaseRegistration.store(true);

        Check(
            WaitUntil([&]()
                {
                    return fixture->context
                        .receivedCount.load() == 1;
                }),
            "Finish processing delayed registration");

        Check(
            !fixture->context.registrationSucceeded.load(),
            "Reject registration from closed connection");

        Check(
            !fixture->registry.IsLocalRegistered(5),
            "Do not register disconnected process");

        fixture->context.delayRegistration.store(false);

        SOCKET second = ConnectTestClient();

        Check(
            second != INVALID_SOCKET,
            "Connect replacement process");

        Check(
            RegisterTestClient(second, 5),
            "Allow registration on new connection");

        Check(
            fixture->registry.IsLocalRegistered(5),
            "Register process on current connection");

        SocketUtils::CloseSocket(second);
    }

    SocketUtils::Cleanup();
}