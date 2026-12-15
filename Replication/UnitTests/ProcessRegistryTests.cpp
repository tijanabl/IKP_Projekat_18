#include "../Replicator/ProcessRegistry.h"
#include "TestUtils.h"
#include "Tests.h"

#include <thread>
#include <atomic>

void TestProcessRegistry()
{
    ProcessRegistry registry;

    SOCKET socket1 = static_cast<SOCKET>(100);
    SOCKET socket2 = static_cast<SOCKET>(200);

    Check(
        registry.Size() == 0,
        "New process registry is empty");

    Check(
        !registry.IsLocalRegistered(1),
        "Unknown process is not locally registered");

    Check(
        !registry.IsRemoteRegistered(1),
        "Unknown process is not remotely registered");

    Check(
        !registry.RegisterLocal(
            0, socket1, 1),
        "Reject invalid process ID");

    Check(
        !registry.RegisterLocal(
            1, INVALID_SOCKET, 1),
        "Reject invalid process socket");

    Check(
        !registry.RegisterLocal(
            1, socket1, 0),
        "Reject invalid connection generation");

    Check(
        registry.RegisterLocal(
            1, socket1, 1),
        "Register local process");

    Check(
        registry.IsLocalRegistered(1),
        "Local process is registered");

    Check(
        !registry.RegisterLocal(
            1, socket2, 2),
        "Reject duplicate local registration");

    ProcessInfo info = {};

    Check(
        registry.Find(1, info) &&
        info.processId == 1 &&
        info.localSocket == socket1 &&
        info.localGeneration == 1,
        "Retrieve registered process information");

    Check(
        registry.TryRequestRemoteStart(1),
        "Request start of missing remote process");

    Check(
        !registry.TryRequestRemoteStart(1),
        "Prevent duplicate remote start request");

    Check(
        registry.ClearStartRequest(1),
        "Clear failed remote start request");

    Check(
        registry.TryRequestRemoteStart(1),
        "Retry remote start request");

    Check(
        registry.SetRemoteRegistered(1, true),
        "Register remote process");

    Check(
        registry.IsRemoteRegistered(1),
        "Remote process is registered");

    Check(
        registry.Find(1, info) &&
        !info.startRequested,
        "Clear start request after registration");

    Check(
        !registry.TryRequestRemoteStart(1),
        "Do not start existing remote process");

    Check(
        registry.SetRemoteRegistered(2, true),
        "Track remote process before local registration");

    Check(
        !registry.IsLocalRegistered(2) &&
        registry.IsRemoteRegistered(2),
        "Track local and remote states separately");

    Check(
        registry.RegisterLocal(
            2, socket2, 2),
        "Register matching local process");

    Check(
        registry.Size() == 2,
        "Correct tracked process count");

    ProcessId ids[2] = {};

    Check(
        registry.GetLocalProcessIds(ids, 2) == 2 &&
        ids[0] == 1 &&
        ids[1] == 2,
        "Retrieve locally registered process IDs");

    Check(
        registry.GetLocalProcessIds(ids, 1) == 1,
        "Respect process ID destination capacity");

    Check(
        !registry.UnregisterLocal(
            1, socket2, 1),
        "Reject incorrect socket unregistration");

    Check(
        !registry.UnregisterLocal(
            1, socket1, 2),
        "Reject incorrect generation unregistration");

    Check(
        registry.UnregisterLocal(
            1, socket1, 1),
        "Unregister matching local connection");

    Check(
        !registry.IsLocalRegistered(1) &&
        registry.IsRemoteRegistered(1),
        "Preserve remote state after local disconnect");

    Check(
        !registry.RegisterLocal(
            1, socket1, 1),
        "Reject stale connection generation");

    Check(
        registry.RegisterLocal(
            1, socket1, 3),
        "Register reconnected local process");

    Check(
        !registry.UnregisterLocal(
            1, socket1, 1),
        "Old disconnect cannot remove new connection");

    Check(
        registry.IsLocalRegistered(1),
        "Reconnected process remains registered");

    registry.ResetRemoteState();

    Check(
        !registry.IsRemoteRegistered(1) &&
        !registry.IsRemoteRegistered(2),
        "Reset remote registration states");

    Check(
        registry.IsLocalRegistered(1) &&
        registry.IsLocalRegistered(2),
        "Preserve local processes after peer disconnect");

    Check(
        registry.TryRequestRemoteStart(1),
        "Allow remote start reservation after reconnect");

    registry.ResetRemoteState();

    Check(
        registry.Find(1, info) &&
        !info.startRequested,
        "Reset pending remote start request");

    registry.Clear();

    Check(
        registry.Size() == 0 &&
        !registry.IsLocalRegistered(1),
        "Clear process registry");
}

void TestProcessRegistryConcurrency()
{
    ProcessRegistry registry;

    constexpr int threadCount = 4;

    std::atomic<int> successfulRegistrations(0);

    std::thread threads[threadCount];

    for (int i = 0; i < threadCount; i++)
    {
        threads[i] = std::thread([&, i]()
            {
                SOCKET socket =
                    static_cast<SOCKET>(100 + i);

                if (registry.RegisterLocal(
                    1, socket, i + 1))
                {
                    successfulRegistrations.fetch_add(1);
                }
            });
    }

    for (int i = 0; i < threadCount; i++)
    {
        threads[i].join();
    }

    Check(
        successfulRegistrations.load() == 1,
        "Only one concurrent registration succeeds");

    Check(
        registry.Size() == 1 &&
        registry.IsLocalRegistered(1),
        "Concurrent registration preserves unique process");

    std::atomic<int> successfulStartRequests(0);

    for (int i = 0; i < threadCount; i++)
    {
        threads[i] = std::thread([&]()
            {
                if (registry.TryRequestRemoteStart(1))
                {
                    successfulStartRequests.fetch_add(1);
                }
            });
    }

    for (int i = 0; i < threadCount; i++)
    {
        threads[i].join();
    }

    Check(
        successfulStartRequests.load() == 1,
        "Only one concurrent start request succeeds");

    constexpr int processesPerThread = 2500;

    std::atomic<int> registered(0);

    for (int i = 0; i < threadCount; i++)
    {
        threads[i] = std::thread([&, i]()
            {
                for (int j = 0; j < processesPerThread; j++)
                {
                    ProcessId id =
                        2 + i * processesPerThread + j;

                    SOCKET socket =
                        static_cast<SOCKET>(id + 1000);

                    if (registry.RegisterLocal(
                        id, socket, 1))
                    {
                        registered.fetch_add(1);
                    }
                }
            });
    }

    for (int i = 0; i < threadCount; i++)
    {
        threads[i].join();
    }

    Check(
        registered.load() == 10000,
        "Register 10000 processes concurrently");

    Check(
        registry.Size() == 10001,
        "Preserve all concurrent process registrations");

    bool allRegistered = true;

    for (ProcessId id = 2; id <= 10001; id++)
    {
        if (!registry.IsLocalRegistered(id))
        {
            allRegistered = false;
            break;
        }
    }

    Check(
        allRegistered,
        "No lost process registrations");
}
