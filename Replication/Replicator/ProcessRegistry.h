#pragma once

#include "../Networking/SocketUtils.h"
#include "../Common/Types.h"
#include "../DataStructures/HashMap.h"
#include "../DataStructures/LinkedList.h"

#include <mutex>
#include <cstddef>

struct ProcessInfo
{
    ProcessId processId;
    SOCKET localSocket;
    bool localRegistered;
    bool remoteRegistered;
    bool startRequested;
    ConnectionGeneration localGeneration;
};

class ProcessRegistry
{
private:
    HashMap<ProcessId, ProcessInfo> processes;
    LinkedList<ProcessId> processIds;

    mutable std::mutex mutex;

    static std::size_t HashProcessId(
        const ProcessId& processId);

    ProcessInfo* GetOrCreate(ProcessId processId);

public:
    // Creates an empty process registry.
    explicit ProcessRegistry(
        std::size_t capacity = 1024);

    // Registers a local process and its connection.
    bool RegisterLocal(
        ProcessId processId,
        SOCKET socket,
        ConnectionGeneration generation);

    // Removes a matching local process connection.
    bool UnregisterLocal(
        ProcessId processId,
        SOCKET socket,
        ConnectionGeneration generation);

    // Updates the remote registration state.
    bool SetRemoteRegistered(
        ProcessId processId,
        bool registered);

    // Reserves a request to start a missing remote process.
    bool TryRequestRemoteStart(ProcessId processId);

    // Clears a pending remote start request.
    bool ClearStartRequest(ProcessId processId);

    // Retrieves a copy of the process information.
    bool Find(
        ProcessId processId,
        ProcessInfo& info) const;

    // Checks whether a process is registered locally.
    bool IsLocalRegistered(ProcessId processId) const;

    // Checks whether a process is registered remotely.
    bool IsRemoteRegistered(ProcessId processId) const;

    // Copies the IDs of locally registered processes.
    std::size_t GetLocalProcessIds(
        ProcessId* destination,
        std::size_t destinationCapacity) const;

    // Clears remote registration and start request states.
    void ResetRemoteState();

    // Returns the number of tracked process IDs.
    std::size_t Size() const;

    // Removes all process information.
    void Clear();
};
