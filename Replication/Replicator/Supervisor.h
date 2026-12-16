#pragma once

#include "ProcessRegistry.h"
#include "RegistrationHandler.h"

#include "../Common/Types.h"
#include "../DataStructures/HashMap.h"
#include "../DataStructures/LinkedList.h"

#include <Windows.h>
#include <atomic>
#include <thread>
#include <mutex>
#include <chrono>
#include <string>

class Supervisor
{
private:
    struct ManagedProcess
    {
        HANDLE processHandle;

        HANDLE shutdownEvent;

        DWORD systemProcessId;

        std::chrono::steady_clock::time_point
            startedAt;

        bool registered;
    };

    ReplicatorId replicatorId;

    ProcessRegistry& registry;

    RegistrationHandler& registrationHandler;

    std::wstring executablePath;

    HashMap<ProcessId, ManagedProcess> processes;

    LinkedList<ProcessId> processIds;

    mutable std::mutex mutex;

    std::atomic<bool> running;

    std::thread supervisorThread;

    static std::size_t HashProcessId(
        const ProcessId& processId);

    void Run();

    void CheckProcesses();

    void ClearProcesses();

    static void CollectProcessId(
        const ProcessId& processId,
        void* context);

    static void CloseManagedProcess(
        ManagedProcess& process);

public:
    // Creates the process lifecycle supervisor.
    Supervisor(
        ReplicatorId replicatorId,
        ProcessRegistry& registry,
        RegistrationHandler& registrationHandler,
        const std::wstring& executablePath);

    // Stops the supervisor and releases resources.
    ~Supervisor();

    Supervisor(const Supervisor&) = delete;

    Supervisor& operator=(
        const Supervisor&) = delete;

    // Starts the supervisor thread.
    bool Start();

    // Stops the supervisor and managed processes.
    void Stop();

    // Starts a process with the specified identifier.
    bool StartProcess(ProcessId processId);

    // Checks whether the supervisor is running.
    bool IsRunning() const;

    // Checks whether a process is being managed.
    bool IsManaged(ProcessId processId) const;

    // Returns the number of managed processes.
    std::size_t GetManagedProcessCount() const;
};
