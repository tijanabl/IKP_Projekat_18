#pragma once

#include "WorkerPool.h"
#include "ReplicationHandler.h"

#include "../Networking/SocketUtils.h"
#include "../Networking/MessageFraming.h"

#include "PendingIndex.h"
#include "../DataStructures/RingBuffer.h"

#include "../Common/Config.h"
#include "../Common/Types.h"

#include "../DataStructures/LinkedList.h"

#include "../DataStructures/OverflowQueue.h"

#include <atomic>
#include <thread>
#include <chrono>
#include <mutex>

using PeerConnectionHandler = void(*)(
    bool connected,
    ConnectionGeneration generation,
    void* context);

using PeerAcknowledgmentQueue =
OverflowQueue<MessageHeader>;

class PeerIO
{
private:
    ReplicatorId replicatorId;

    WorkerPool& workers;
    PendingIndex& pendingIndex;
    ReplicationHandler& replicationHandler;

    PeerConnectionHandler connectionHandler;
    void* context;

    SOCKET listener;
    SOCKET peerSocket;

    ReceiveFrame receiveFrame;
    SendFrame sendFrame;

    OverflowQueue<Message> outgoing;
    PeerAcknowledgmentQueue acknowledgments;

    std::thread ioThread;

    std::atomic<bool> running;
    std::atomic<bool> connected;
    std::atomic<bool> reconnectRequested;
    std::atomic<int> pauseDurationMs{ 0 };

    std::atomic<ConnectionGeneration> generation;

    MessageId sendingMessageId;

    bool connecting;

    std::chrono::steady_clock::time_point
        nextConnectAttempt;

    std::chrono::steady_clock::time_point
        connectDeadline;

    void Run();

    void TryConnect();

    void CheckConnection();

    void AcceptConnection();

    void ActivateConnection();

    void Disconnect();

    bool ReceiveIncoming();

    bool PrepareOutgoing();

    bool PreparePendingData();

    bool FlushOutgoing();

    bool IsAllowedPeerMessage(
        MessageType type) const;

public:
    // Creates the communication service between replicators.
    PeerIO(
        ReplicatorId replicatorId,
        WorkerPool& workers,
        PendingIndex& pendingIndex,
        ReplicationHandler& replicationHandler,
        PeerConnectionHandler connectionHandler = nullptr,
        void* context = nullptr);

    // Stops communication and releases resources.
    ~PeerIO();

    PeerIO(const PeerIO&) = delete;

    PeerIO& operator=(const PeerIO&) = delete;

    // Starts the peer communication thread.
    bool Start();

    // Stops the peer communication thread.
    void Stop();

    // Checks whether the communication service is running.
    bool IsRunning() const;

    // Checks whether the peer connection is established.
    bool IsConnected() const;

    // Returns the current connection generation.
    ConnectionGeneration GetGeneration() const;

    // Queues a control message for the remote replicator.
    bool QueueMessage(const Message& message);

    // Requests a connection reset.
    void RequestReconnect();

    // Temporarily interrupts the peer connection.
    bool PauseConnectionFor(int durationMs);
};
