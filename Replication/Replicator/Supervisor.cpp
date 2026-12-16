#include "Supervisor.h"

#include <cstdint>
#include <memory>

std::size_t Supervisor::HashProcessId(
    const ProcessId& processId)
{
    return static_cast<std::size_t>(
        static_cast<std::uint32_t>(processId));
}

Supervisor::Supervisor(
    ReplicatorId replicatorId,
    ProcessRegistry& registry,
    RegistrationHandler& registrationHandler,
    const std::wstring& executablePath)
    : replicatorId(replicatorId),
    registry(registry),
    registrationHandler(registrationHandler),
    executablePath(executablePath),
    processes(1024, HashProcessId),
    running(false)
{
}

Supervisor::~Supervisor()
{
    Stop();
}

bool Supervisor::Start()
{
    if (running.load() ||
        executablePath.empty())
    {
        return false;
    }

    if (replicatorId != ReplicatorId::FIRST &&
        replicatorId != ReplicatorId::SECOND)
    {
        return false;
    }

    DWORD attributes =
        GetFileAttributesW(
            executablePath.c_str());

    if (attributes == INVALID_FILE_ATTRIBUTES ||
        (attributes & FILE_ATTRIBUTE_DIRECTORY))
    {
        return false;
    }

    running.store(true);

    try
    {
        supervisorThread = std::thread(
            &Supervisor::Run,
            this);
    }
    catch (...)
    {
        running.store(false);

        return false;
    }

    return true;
}

void Supervisor::Stop()
{
    running.store(false);

    if (supervisorThread.joinable())
    {
        supervisorThread.join();
    }

    ClearProcesses();
}

bool Supervisor::IsRunning() const
{
    return running.load();
}

bool Supervisor::IsManaged(
    ProcessId processId) const
{
    std::lock_guard<std::mutex> lock(mutex);

    return processes.Contains(processId);
}

std::size_t
Supervisor::GetManagedProcessCount() const
{
    std::lock_guard<std::mutex> lock(mutex);

    return processes.Size();
}

bool Supervisor::StartProcess(
    ProcessId processId)
{
    if (processId <= 0)
    {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex);

    if (!running.load())
    {
        return false;
    }

    if (registry.IsLocalRegistered(processId) ||
        processes.Contains(processId))
    {
        return true;
    }

    std::wstring commandLine =
        L"\"" + executablePath + L"\" " +
        std::to_wstring(
            static_cast<int>(replicatorId)) +
        L" " +
        std::to_wstring(processId);

    STARTUPINFOW startupInfo = {};

    startupInfo.cb = sizeof(startupInfo);

    PROCESS_INFORMATION processInfo = {};

    BOOL created = CreateProcessW(
        executablePath.c_str(),
        &commandLine[0],
        nullptr,
        nullptr,
        FALSE,
        CREATE_NEW_CONSOLE,
        nullptr,
        nullptr,
        &startupInfo,
        &processInfo);

    if (!created)
    {
        return false;
    }

    CloseHandle(processInfo.hThread);

    ManagedProcess process = {};

    process.processHandle =
        processInfo.hProcess;

    process.systemProcessId =
        processInfo.dwProcessId;

    process.startedAt =
        std::chrono::steady_clock::now();

    process.registered = false;

    if (!processes.Insert(
        processId,
        process))
    {
        CloseManagedProcess(process);

        return false;
    }

    if (!processIds.PushBack(processId))
    {
        processes.Remove(processId);

        CloseManagedProcess(process);

        return false;
    }

    return true;
}

void Supervisor::CollectProcessId(
    const ProcessId& processId,
    void* context)
{
    auto* ids =
        static_cast<LinkedList<ProcessId>*>(
            context);

    if (ids != nullptr)
    {
        ids->PushBack(processId);
    }
}

void Supervisor::CloseManagedProcess(
    ManagedProcess& process)
{
    if (process.processHandle == nullptr)
    {
        return;
    }

    DWORD result = WaitForSingleObject(
        process.processHandle,
        0);

    if (result == WAIT_TIMEOUT)
    {
        TerminateProcess(
            process.processHandle,
            0);

        WaitForSingleObject(
            process.processHandle,
            2000);
    }

    CloseHandle(process.processHandle);

    process.processHandle = nullptr;
}

void Supervisor::CheckProcesses()
{
    LinkedList<ProcessId> finishedProcesses;

    {
        std::lock_guard<std::mutex> lock(mutex);

        LinkedList<ProcessId> ids;

        processIds.ForEach(
            CollectProcessId,
            &ids);

        ProcessId processId = 0;

        auto now =
            std::chrono::steady_clock::now();

        while (ids.PopFront(processId))
        {
            ManagedProcess* process =
                processes.Find(processId);

            if (process == nullptr)
            {
                continue;
            }

            if (registry.IsLocalRegistered(
                processId))
            {
                process->registered = true;
            }

            DWORD result = WaitForSingleObject(
                process->processHandle,
                0);

            bool registrationTimedOut =
                !process->registered &&
                now - process->startedAt >=
                std::chrono::seconds(10);

            bool finished =
                result == WAIT_OBJECT_0 ||
                result == WAIT_FAILED ||
                registrationTimedOut;

            if (!finished)
            {
                continue;
            }

            if (!finishedProcesses.PushBack(
                processId))
            {
                continue;
            }

            CloseManagedProcess(*process);

            processes.Remove(processId);

            processIds.Remove(processId);
        }
    }

    ProcessId processId = 0;

    while (finishedProcesses.PopFront(processId))
    {
        registrationHandler
            .NotifyProcessStartFinished(processId);
    }
}

void Supervisor::ClearProcesses()
{
    LinkedList<ProcessId> finishedProcesses;

    {
        std::lock_guard<std::mutex> lock(mutex);

        ProcessId processId = 0;

        while (processIds.PopFront(processId))
        {
            ManagedProcess* process =
                processes.Find(processId);

            if (process == nullptr)
            {
                continue;
            }

            CloseManagedProcess(*process);

            processes.Remove(processId);

            finishedProcesses.PushBack(
                processId);
        }

        processes.Clear();
    }

    ProcessId processId = 0;

    while (finishedProcesses.PopFront(processId))
    {
        registrationHandler
            .NotifyProcessStartFinished(processId);
    }
}

void Supervisor::Run()
{
    while (running.load())
    {
        CheckProcesses();

        std::this_thread::sleep_for(
            std::chrono::milliseconds(100));
    }
}
