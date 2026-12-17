#pragma once

#include "ProcessRegistry.h"
#include "WorkerPool.h"

#include <mutex>

using RegistrationLocalSender = bool (*)(
    SOCKET socket,
    ConnectionGeneration generation,
    const Message& message,
    void* context);

using RegistrationPeerSender = bool (*)(
    const Message& message,
    void* context);

using RegistrationProcessStarter = bool (*)(
    ProcessId processId,
    void* context);

using RegistrationLocalRegistrar = bool (*)(
    const WorkItem& item,
    void* context);

class RegistrationHandler
{
private:
    ProcessRegistry& registry;

    RegistrationLocalSender localSender;
    RegistrationPeerSender peerSender;
    RegistrationProcessStarter processStarter;
    RegistrationLocalRegistrar localRegistrar;

    void* context;

    HashMap<ProcessId, bool> startingProcesses;
    std::mutex startMutex;

    static std::size_t HashProcessId(
        const ProcessId& processId);

    bool SendLocalResult(
        const WorkItem& item,
        StatusCode status);

    bool SendPeerResult(
        const Message& request,
        StatusCode status);

    bool HandleRegister(const WorkItem& item);

    bool HandleStartRequest(const WorkItem& item);

    bool HandleStartResult(const WorkItem& item);

    bool HandleRemoteRegistration(
        const WorkItem& item);

public:
    // Creates a handler with registration dependencies.
    RegistrationHandler(
        ProcessRegistry& registry,
        RegistrationLocalSender localSender,
        RegistrationPeerSender peerSender,
        RegistrationProcessStarter processStarter,
        void* context,
        RegistrationLocalRegistrar localRegistrar = nullptr);

    // Handles local and peer registration messages.
    bool Handle(const WorkItem& item);

    // Requests the missing remote process.
    bool EnsureRemoteProcess(ProcessId processId);

    // Announces a local process to the remote replicator.
    bool AnnounceLocalProcess(ProcessId processId);

    // Clears a completed or failed local start attempt.
    void NotifyProcessStartFinished(ProcessId processId);
};
