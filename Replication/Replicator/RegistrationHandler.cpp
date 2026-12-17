#include "RegistrationHandler.h"

#include <stdexcept>

std::size_t RegistrationHandler::HashProcessId(
    const ProcessId& processId)
{
    return static_cast<std::uint32_t>(processId);
}

RegistrationHandler::RegistrationHandler(
    ProcessRegistry& registry,
    RegistrationLocalSender localSender,
    RegistrationPeerSender peerSender,
    RegistrationProcessStarter processStarter,
    void* context,
    RegistrationLocalRegistrar localRegistrar)
    : registry(registry),
    localSender(localSender),
    peerSender(peerSender),
    processStarter(processStarter),
    localRegistrar(localRegistrar),
    context(context),
    startingProcesses(1024, HashProcessId)
{
    if (localSender == nullptr ||
        peerSender == nullptr ||
        processStarter == nullptr)
    {
        throw std::invalid_argument(
            "Invalid registration handler dependencies.");
    }
}

bool RegistrationHandler::SendLocalResult(
    const WorkItem& item,
    StatusCode status)
{
    Message response = {};

    Protocol::InitializeMessage(
        response,
        MessageType::REGISTER_RESULT);

    response.header.processId =
        item.message.header.processId;

    response.header.requestId =
        item.message.header.requestId;

    response.header.status = status;

    return localSender(
        item.sourceSocket,
        item.generation,
        response,
        context);
}

bool RegistrationHandler::SendPeerResult(
    const Message& request,
    StatusCode status)
{
    Message response = {};

    Protocol::InitializeMessage(
        response,
        MessageType::START_PROCESS_RESULT);

    response.header.processId =
        request.header.processId;

    response.header.requestId =
        request.header.requestId;

    response.header.status = status;

    return peerSender(response, context);
}

bool RegistrationHandler::HandleRegister(
    const WorkItem& item)
{
    ProcessId id = item.message.header.processId;

    if (id <= 0 ||
        item.sourceSocket == INVALID_SOCKET ||
        item.generation == 0 ||
        item.message.header.payloadSize != 0)
    {
        return SendLocalResult(
            item,
            StatusCode::INVALID_REQUEST);
    }

    bool registered =
        localRegistrar != nullptr
        ? localRegistrar(item, context)
        : registry.RegisterLocal(
            id,
            item.sourceSocket,
            item.generation);

    if (!registered)
    {
        ProcessInfo info = {};

        if (registry.Find(id, info) &&
            info.localRegistered)
        {
            if (info.localSocket == item.sourceSocket &&
                info.localGeneration == item.generation)
            {
                bool sent = SendLocalResult(
                    item,
                    StatusCode::SUCCESS);

                AnnounceLocalProcess(id);
                EnsureRemoteProcess(id);

                return sent;
            }

            return SendLocalResult(
                item,
                StatusCode::PROCESS_ALREADY_REGISTERED);
        }

        return SendLocalResult(
            item,
            StatusCode::INTERNAL_ERROR);
    }

    NotifyProcessStartFinished(id);

    bool sent = SendLocalResult(
        item,
        StatusCode::SUCCESS);

    AnnounceLocalProcess(id);

    EnsureRemoteProcess(id);

    return sent;
}

bool RegistrationHandler::AnnounceLocalProcess(
    ProcessId processId)
{
    if (!registry.IsLocalRegistered(processId))
    {
        return false;
    }

    Message announcement = {};

    Protocol::InitializeMessage(
        announcement,
        MessageType::REGISTER_PROCESS);

    announcement.header.processId = processId;

    return peerSender(announcement, context);
}

bool RegistrationHandler::EnsureRemoteProcess(
    ProcessId processId)
{
    if (!registry.IsLocalRegistered(processId))
    {
        return false;
    }

    if (registry.IsRemoteRegistered(processId))
    {
        return true;
    }

    if (!registry.TryRequestRemoteStart(processId))
    {
        return false;
    }

    Message request = {};

    Protocol::InitializeMessage(
        request,
        MessageType::START_PROCESS);

    request.header.processId = processId;

    if (!peerSender(request, context))
    {
        registry.ClearStartRequest(processId);

        return false;
    }

    return true;
}

bool RegistrationHandler::HandleRemoteRegistration(
    const WorkItem& item)
{
    ProcessId id = item.message.header.processId;

    if (id <= 0 ||
        item.message.header.payloadSize != 0)
    {
        return false;
    }

    return registry.SetRemoteRegistered(id, true);
}

bool RegistrationHandler::HandleStartRequest(
    const WorkItem& item)
{
    ProcessId id = item.message.header.processId;

    if (id <= 0 ||
        item.message.header.payloadSize != 0)
    {
        return SendPeerResult(
            item.message,
            StatusCode::INVALID_REQUEST);
    }

    if (!registry.SetRemoteRegistered(id, true))
    {
        return SendPeerResult(
            item.message,
            StatusCode::INTERNAL_ERROR);
    }

    bool alreadyRegistered = false;
    bool alreadyStarting = false;
    bool reserved = false;

    {
        std::lock_guard<std::mutex> lock(startMutex);

        alreadyRegistered =
            registry.IsLocalRegistered(id);

        if (!alreadyRegistered)
        {
            alreadyStarting =
                startingProcesses.Contains(id);

            if (!alreadyStarting)
            {
                reserved =
                    startingProcesses.Insert(id, true);
            }
        }
    }

    if (alreadyRegistered)
    {
        AnnounceLocalProcess(id);

        return SendPeerResult(
            item.message,
            StatusCode::SUCCESS);
    }

    if (alreadyStarting)
    {
        return SendPeerResult(
            item.message,
            StatusCode::SUCCESS);
    }

    if (!reserved)
    {
        return SendPeerResult(
            item.message,
            StatusCode::INTERNAL_ERROR);
    }

    if (!processStarter(id, context))
    {
        NotifyProcessStartFinished(id);

        return SendPeerResult(
            item.message,
            StatusCode::PROCESS_START_FAILED);
    }

    return SendPeerResult(
        item.message,
        StatusCode::SUCCESS);
}

bool RegistrationHandler::HandleStartResult(
    const WorkItem& item)
{
    ProcessId id = item.message.header.processId;

    if (id <= 0 ||
        item.message.header.payloadSize != 0 ||
        !registry.IsLocalRegistered(id))
    {
        return false;
    }

    if (item.message.header.status !=
        StatusCode::SUCCESS)
    {
        registry.ClearStartRequest(id);
    }

    return true;
}

void RegistrationHandler::NotifyProcessStartFinished(
    ProcessId processId)
{
    std::lock_guard<std::mutex> lock(startMutex);

    startingProcesses.Remove(processId);
}

bool RegistrationHandler::Handle(
    const WorkItem& item)
{
    if (!Protocol::ValidateHeader(
        item.message.header))
    {
        return false;
    }

    switch (item.message.header.type)
    {
    case MessageType::REGISTER_PROCESS:
    {
        if (item.source == MessageSource::LOCAL)
        {
            return HandleRegister(item);
        }

        if (item.source == MessageSource::PEER)
        {
            return HandleRemoteRegistration(item);
        }

        return false;
    }

    case MessageType::START_PROCESS:
    {
        if (item.source != MessageSource::PEER)
        {
            return false;
        }

        return HandleStartRequest(item);
    }

    case MessageType::START_PROCESS_RESULT:
    {
        if (item.source != MessageSource::PEER)
        {
            return false;
        }

        return HandleStartResult(item);
    }

    default:
    {
        return false;
    }
    }
}
