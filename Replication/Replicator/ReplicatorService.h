#pragma once

#include "ProcessRegistry.h"
#include "PendingIndex.h"
#include "SeenIndex.h"
#include "HoldbackIndex.h"
#include "RequestIndex.h"
#include "ProcessDeviceIndex.h"

#include "WorkerPool.h"
#include "LocalIO.h"
#include "PeerIO.h"

#include "RegistrationHandler.h"
#include "ReplicationHandler.h"
#include "QueryHandler.h"
#include "Supervisor.h"

#include <atomic>
#include <string>
#include <mutex>
#include <chrono>

class ReplicatorService
{
private:
    ReplicatorId replicatorId;

    ProcessRegistry registry;
    PendingIndex pendingIndex;
    SeenIndex seenIndex;
    HoldbackIndex holdbackIndex;
    RequestIndex requestIndex;
    ProcessDeviceIndex deviceIndex;

    WorkerPool workers;

    RegistrationHandler registrationHandler;
    ReplicationHandler replicationHandler;
    QueryHandler queryHandler;

    LocalIO localIO;
    PeerIO peerIO;
    Supervisor supervisor;

    std::atomic<bool> running;

    std::mutex peerStateMutex;

    std::chrono::steady_clock::time_point
        nextRegistrationCheck;

    static void DispatchWork(
        const WorkItem& item,
        void* context);

    static bool SendLocal(
        SOCKET socket,
        ConnectionGeneration generation,
        const Message& message,
        void* context);

    static bool SendPeer(
        const Message& message,
        void* context);

    static bool RegisterLocalProcess(
        const WorkItem& item,
        void* context);

    static bool StartLocalProcess(
        ProcessId processId,
        void* context);

    static void PeerConnectionChanged(
        bool connected,
        ConnectionGeneration generation,
        void* context);

    void HandleWork(
        const WorkItem& item);

    void HandlePeerConnection(
        bool connected,
        ConnectionGeneration generation);

    void SynchronizeProcesses();

public:
    // Creates the replicator service and connects its components.
    ReplicatorService(
        ReplicatorId replicatorId,
        const std::wstring& processExecutablePath);

    // Stops the service and releases its resources.
    ~ReplicatorService();

    ReplicatorService(
        const ReplicatorService&) = delete;

    ReplicatorService& operator=(
        const ReplicatorService&) = delete;

    // Starts all replicator components.
    bool Start();

    // Stops all replicator components.
    void Stop();

    // Processes timeouts and periodic registration checks.
    void Tick();

    // Checks whether the replicator service is running.
    bool IsRunning() const;

    // Checks whether the remote replicator is connected.
    bool IsPeerConnected() const;

    // Returns the replicator identifier.
    ReplicatorId GetReplicatorId() const;

    // Returns the number of active local connections.
    std::size_t GetLocalConnectionCount() const;

    // Returns the number of unacknowledged messages.
    std::size_t GetPendingMessageCount() const;

    // Returns the number of managed processes.
    std::size_t GetManagedProcessCount() const;

    // Requests reconnection to the remote replicator.
    void RequestPeerReconnect();

    // Temporarily interrupts communication with the peer.
    bool PausePeerFor(int durationMs);
};