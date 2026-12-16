#include "../Replicator/Supervisor.h"

#include "TestUtils.h"
#include "Tests.h"

#include <memory>
#include <chrono>
#include <thread>

namespace
{
    bool SendSupervisorTestLocal(
        SOCKET,
        ConnectionGeneration,
        const Message&,
        void*)
    {
        return true;
    }

    bool SendSupervisorTestPeer(
        const Message&,
        void*)
    {
        return true;
    }

    bool StartSupervisorTestProcess(
        ProcessId,
        void*)
    {
        return true;
    }

    std::wstring GetTestExecutablePath()
    {
        wchar_t path[MAX_PATH] = {};

        UINT length = GetSystemDirectoryW(
            path,
            MAX_PATH);

        if (length == 0 ||
            length >= MAX_PATH)
        {
            return L"";
        }

        return std::wstring(path, length) +
            L"\\ping.exe";
    }

    template <typename Predicate>
    bool WaitForSupervisor(Predicate predicate)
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
                std::chrono::milliseconds(10));
        }

        return predicate();
    }

    struct SupervisorFixture
    {
        ProcessRegistry registry;

        RegistrationHandler registration;

        Supervisor supervisor;

        explicit SupervisorFixture(
            const std::wstring& executablePath)
            : registration(
                registry,
                SendSupervisorTestLocal,
                SendSupervisorTestPeer,
                StartSupervisorTestProcess,
                nullptr),
            supervisor(
                ReplicatorId::FIRST,
                registry,
                registration,
                executablePath)
        {
        }
    };
}

void TestSupervisorLifecycle()
{
    std::wstring path =
        GetTestExecutablePath();

    Check(
        !path.empty(),
        "Find Windows test executable");

    auto fixture =
        std::make_unique<SupervisorFixture>(path);

    Check(
        !fixture->supervisor.IsRunning(),
        "Supervisor initially stopped");

    Check(
        !fixture->supervisor.StartProcess(1),
        "Reject process startup before supervisor start");

    Check(
        fixture->supervisor.Start(),
        "Start supervisor");

    Check(
        fixture->supervisor.IsRunning(),
        "Supervisor is running");

    Check(
        !fixture->supervisor.Start(),
        "Reject duplicate supervisor startup");

    Check(
        !fixture->supervisor.StartProcess(0),
        "Reject zero process identifier");

    Check(
        !fixture->supervisor.StartProcess(-1),
        "Reject negative process identifier");

    fixture->supervisor.Stop();

    Check(
        !fixture->supervisor.IsRunning(),
        "Stop supervisor");

    Check(
        fixture->supervisor.GetManagedProcessCount() == 0,
        "Release managed processes");

    Check(
        fixture->supervisor.Start(),
        "Restart supervisor");

    fixture->supervisor.Stop();
}

void TestSupervisorInvalidExecutable()
{
    auto fixture =
        std::make_unique<SupervisorFixture>(L"");

    Check(
        !fixture->supervisor.Start(),
        "Reject empty executable path");

    Check(
        !fixture->supervisor.IsRunning(),
        "Keep supervisor stopped after startup failure");
}

void TestSupervisorRegisteredProcess()
{
    auto fixture =
        std::make_unique<SupervisorFixture>(
            GetTestExecutablePath());

    Check(
        fixture->supervisor.Start(),
        "Start supervisor for registered process test");

    SOCKET socket =
        static_cast<SOCKET>(100);

    Check(
        fixture->registry.RegisterLocal(
            5,
            socket,
            1),
        "Register existing local process");

    Check(
        fixture->supervisor.StartProcess(5),
        "Accept request for already registered process");

    Check(
        !fixture->supervisor.IsManaged(5),
        "Do not launch duplicate registered process");

    Check(
        fixture->supervisor.GetManagedProcessCount() == 0,
        "No unnecessary processes created");

    fixture->supervisor.Stop();
}

void TestSupervisorProcessStartup()
{
    auto fixture =
        std::make_unique<SupervisorFixture>(
            GetTestExecutablePath());

    Check(
        fixture->supervisor.Start(),
        "Start supervisor for process creation");

    Check(
        fixture->supervisor.StartProcess(1),
        "Create Windows child process");

    fixture->supervisor.Stop();

    Check(
        !fixture->supervisor.IsManaged(1),
        "Remove managed process after shutdown");

    Check(
        fixture->supervisor.GetManagedProcessCount() == 0,
        "Clear all managed process records");

    Check(
        !fixture->supervisor.StartProcess(2),
        "Reject new process after shutdown");
}

void TestSupervisorProcessExit()
{
    auto fixture =
        std::make_unique<SupervisorFixture>(
            GetTestExecutablePath());

    Check(
        fixture->supervisor.Start(),
        "Start supervisor for process exit test");

    Check(
        fixture->supervisor.StartProcess(3),
        "Launch temporary child process");

    Check(
        WaitForSupervisor([&]()
            {
                return !fixture->supervisor.IsManaged(3);
            }),
        "Detect and remove finished child process");

    Check(
        fixture->supervisor.GetManagedProcessCount() == 0,
        "Release finished process resources");

    fixture->supervisor.Stop();
}