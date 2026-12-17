#pragma once

#include "LocalConnection.h"
#include "ProcessRegistry.h"
#include "WorkerPool.h"

#include "../DataStructures/HashMap.h"
#include "../DataStructures/LinkedList.h"

#include <atomic>
#include <thread>
#include <mutex>
#include <cstdint>

class LocalIO
{
private:
    ProcessRegistry& registry;
    WorkerPool& workers;

    SOCKET listener;

    HashMap<SOCKET, LocalConnection*> connections;
    LinkedList<SOCKET> connectionSockets;

    mutable std::mutex mutex;

    std::thread ioThread;

    std::atomic<bool> running;

    ConnectionGeneration nextGeneration;

    static std::size_t HashSocket(
        const SOCKET& socket);

    void Run();

    void AcceptConnections();

    bool ReceiveMessage(
        LocalConnection& connection);

    void ProcessConnections();

    void RemoveConnection(SOCKET socket);

    void ClearConnections();

    static void CollectSocket(
        const SOCKET& socket,
        void* context);

public:
    // Creates the local communication service.
    LocalIO(
        ProcessRegistry& registry,
        WorkerPool& workers);

    // Stops the service and releases resources.
    ~LocalIO();

    LocalIO(const LocalIO&) = delete;

    LocalIO& operator=(const LocalIO&) = delete;

    // Starts listening for local processes.
    bool Start(std::uint16_t port);

    // Stops the local communication service.
    void Stop();

    // Checks whether the service is running.
    bool IsRunning() const;

    // Returns the number of active connections.
    std::size_t GetConnectionCount() const;

    // Registers a process only if its connection is still active.
    bool RegisterCurrentConnection(
        const WorkItem& item);

    // Queues a response for a specific connection.
    bool QueueResponse(
        SOCKET socket,
        ConnectionGeneration generation,
        const Message& message);
};
