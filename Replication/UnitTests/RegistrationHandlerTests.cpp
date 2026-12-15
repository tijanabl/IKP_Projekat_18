#include "../Replicator/RegistrationHandler.h"
#include "TestUtils.h"
#include "Tests.h"

namespace
{
    struct RegistrationTestContext
    {
        Message localMessages[32] = {};
        Message peerMessages[32] = {};

        std::size_t localCount = 0;
        std::size_t peerCount = 0;

        int startCount = 0;

        ProcessId lastStartedId = 0;

        SOCKET lastLocalSocket = INVALID_SOCKET;

        ConnectionGeneration lastGeneration = 0;

        bool peerAvailable = true;
        bool startSuccessful = true;
    };

    bool CaptureLocalMessage(
        SOCKET socket,
        ConnectionGeneration generation,
        const Message& message,
        void* rawContext)
    {
        auto* context =
            static_cast<RegistrationTestContext*>(
                rawContext);

        if (context->localCount >= 32)
        {
            return false;
        }

        context->lastLocalSocket = socket;
        context->lastGeneration = generation;

        context->localMessages[
            context->localCount++] = message;

        return true;
    }

    bool CapturePeerMessage(
        const Message& message,
        void* rawContext)
    {
        auto* context =
            static_cast<RegistrationTestContext*>(
                rawContext);

        if (!context->peerAvailable ||
            context->peerCount >= 32)
        {
            return false;
        }

        context->peerMessages[
            context->peerCount++] = message;

        return true;
    }

    bool CaptureProcessStart(
        ProcessId processId,
        void* rawContext)
    {
        auto* context =
            static_cast<RegistrationTestContext*>(
                rawContext);

        context->startCount++;

        context->lastStartedId = processId;

        return context->startSuccessful;
    }

    WorkItem CreateRegistrationItem(
        MessageType type,
        ProcessId processId,
        MessageSource source,
        SOCKET socket = INVALID_SOCKET,
        ConnectionGeneration generation = 1)
    {
        WorkItem item = {};

        Protocol::InitializeMessage(
            item.message,
            type);

        item.message.header.processId = processId;
        item.message.header.requestId = 100;

        item.source = source;
        item.sourceSocket = socket;
        item.generation = generation;

        return item;
    }
}

void TestRegistrationHandler()
{
    ProcessRegistry registry;

    RegistrationTestContext context;

    RegistrationHandler handler(
        registry,
        CaptureLocalMessage,
        CapturePeerMessage,
        CaptureProcessStart,
        &context);

    SOCKET socket1 = static_cast<SOCKET>(100);

    WorkItem registration =
        CreateRegistrationItem(
            MessageType::REGISTER_PROCESS,
            5,
            MessageSource::LOCAL,
            socket1);

    Check(
        handler.Handle(registration),
        "Handle local process registration");

    Check(
        registry.IsLocalRegistered(5),
        "Store registered local process");

    Check(
        context.localCount == 1 &&
        context.localMessages[0].header.type ==
        MessageType::REGISTER_RESULT &&
        context.localMessages[0].header.status ==
        StatusCode::SUCCESS,
        "Return successful registration result");

    Check(
        context.localMessages[0].header.requestId == 100 &&
        context.lastLocalSocket == socket1 &&
        context.lastGeneration == 1,
        "Preserve registration response routing");

    Check(
        context.peerCount == 2 &&
        context.peerMessages[0].header.type ==
        MessageType::REGISTER_PROCESS &&
        context.peerMessages[1].header.type ==
        MessageType::START_PROCESS,
        "Announce process and request remote pair");

    Check(
        !handler.EnsureRemoteProcess(5),
        "Prevent duplicate pending start request");

    Check(
        context.peerCount == 2,
        "Do not send duplicate start message");

    Check(
        handler.Handle(registration) &&
        context.localMessages[1].header.status ==
        StatusCode::SUCCESS,
        "Repeated registration on same connection succeeds");

    WorkItem duplicate = registration;

    duplicate.sourceSocket =
        static_cast<SOCKET>(200);

    duplicate.generation = 2;

    Check(
        handler.Handle(duplicate) &&
        context.localMessages[2].header.status ==
        StatusCode::PROCESS_ALREADY_REGISTERED,
        "Reject duplicate process connection");

    WorkItem remote =
        CreateRegistrationItem(
            MessageType::REGISTER_PROCESS,
            5,
            MessageSource::PEER);

    Check(
        handler.Handle(remote),
        "Handle remote registration announcement");

    Check(
        registry.IsRemoteRegistered(5),
        "Store remote registration");

    std::size_t previousCount = context.peerCount;

    Check(
        handler.EnsureRemoteProcess(5) &&
        context.peerCount == previousCount,
        "Do not start an existing remote process");

    WorkItem invalid =
        CreateRegistrationItem(
            MessageType::REGISTER_PROCESS,
            0,
            MessageSource::LOCAL,
            socket1);

    Check(
        handler.Handle(invalid) &&
        context.localMessages[3].header.status ==
        StatusCode::INVALID_REQUEST,
        "Reject invalid process registration");

    WorkItem invalidSource =
        CreateRegistrationItem(
            MessageType::START_PROCESS,
            7,
            MessageSource::LOCAL,
            socket1);

    Check(
        !handler.Handle(invalidSource),
        "Reject local remote-start command");

    Check(
        context.startCount == 0,
        "Do not launch process from invalid command");
}

void TestRegistrationHandlerRemoteStart()
{
    ProcessRegistry registry;

    RegistrationTestContext context;

    RegistrationHandler handler(
        registry,
        CaptureLocalMessage,
        CapturePeerMessage,
        CaptureProcessStart,
        &context);

    WorkItem request =
        CreateRegistrationItem(
            MessageType::START_PROCESS,
            10,
            MessageSource::PEER);

    Check(
        handler.Handle(request),
        "Handle remote process start request");

    Check(
        context.startCount == 1 &&
        context.lastStartedId == 10,
        "Start missing local process");

    Check(
        registry.IsRemoteRegistered(10),
        "Track requesting remote process");

    Check(
        !registry.IsLocalRegistered(10),
        "Starting process is not yet registered");

    Check(
        context.peerMessages[0].header.type ==
        MessageType::START_PROCESS_RESULT &&
        context.peerMessages[0].header.status ==
        StatusCode::SUCCESS,
        "Return successful process start result");

    Check(
        handler.Handle(request) &&
        context.startCount == 1,
        "Prevent duplicate process launch");

    WorkItem registration =
        CreateRegistrationItem(
            MessageType::REGISTER_PROCESS,
            10,
            MessageSource::LOCAL,
            static_cast<SOCKET>(300));

    Check(
        handler.Handle(registration),
        "Register newly started process");

    Check(
        registry.IsLocalRegistered(10),
        "Started process becomes registered");

    Check(
        handler.Handle(request) &&
        context.startCount == 1,
        "Do not launch an already registered process");

    context.startSuccessful = false;

    WorkItem failingRequest =
        CreateRegistrationItem(
            MessageType::START_PROCESS,
            20,
            MessageSource::PEER);

    Check(
        handler.Handle(failingRequest),
        "Handle unsuccessful process launch");

    Check(
        context.peerMessages[
            context.peerCount - 1].header.status ==
        StatusCode::PROCESS_START_FAILED,
                "Return process start failure");

    context.startSuccessful = true;

    Check(
        handler.Handle(failingRequest),
        "Retry failed process launch");

    Check(
        context.startCount == 3 &&
        context.lastStartedId == 20,
        "Launch retry succeeds");

    handler.NotifyProcessStartFinished(20);

    Check(
        handler.Handle(failingRequest) &&
        context.startCount == 4,
        "Retry process that exited before registration");
}

void TestRegistrationHandlerPeerUnavailable()
{
    ProcessRegistry registry;

    RegistrationTestContext context;

    context.peerAvailable = false;

    RegistrationHandler handler(
        registry,
        CaptureLocalMessage,
        CapturePeerMessage,
        CaptureProcessStart,
        &context);

    WorkItem registration =
        CreateRegistrationItem(
            MessageType::REGISTER_PROCESS,
            30,
            MessageSource::LOCAL,
            static_cast<SOCKET>(400));

    Check(
        handler.Handle(registration),
        "Register process while peer is unavailable");

    Check(
        registry.IsLocalRegistered(30),
        "Preserve local registration during peer outage");

    Check(
        context.localMessages[0].header.status ==
        StatusCode::SUCCESS,
        "Local registration succeeds without peer");

    ProcessInfo info = {};

    Check(
        registry.Find(30, info) &&
        !info.startRequested,
        "Clear unsent remote start reservation");

    Check(
        context.peerCount == 0,
        "No peer messages accepted during outage");

    context.peerAvailable = true;

    Check(
        handler.AnnounceLocalProcess(30),
        "Announce local process after reconnect");

    Check(
        handler.EnsureRemoteProcess(30),
        "Request remote process after reconnect");

    Check(
        context.peerCount == 2,
        "Send registration and start after reconnect");

    WorkItem result =
        CreateRegistrationItem(
            MessageType::START_PROCESS_RESULT,
            30,
            MessageSource::PEER);

    result.message.header.status =
        StatusCode::PROCESS_START_FAILED;

    Check(
        handler.Handle(result),
        "Handle remote start failure");

    Check(
        registry.Find(30, info) &&
        !info.startRequested,
        "Clear failed remote start reservation");

    Check(
        handler.EnsureRemoteProcess(30),
        "Retry remote start after failure");

    result.message.header.status =
        StatusCode::SUCCESS;

    Check(
        handler.Handle(result),
        "Handle successful remote start result");

    Check(
        !registry.IsRemoteRegistered(30),
        "Wait for actual remote registration");

    WorkItem remote =
        CreateRegistrationItem(
            MessageType::REGISTER_PROCESS,
            30,
            MessageSource::PEER);

    Check(
        handler.Handle(remote) &&
        registry.IsRemoteRegistered(30),
        "Confirm actual remote process registration");
}
