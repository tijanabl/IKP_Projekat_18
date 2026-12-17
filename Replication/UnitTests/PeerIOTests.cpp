#include "../Replicator/PeerIO.h"
#include "../Replicator/ProcessDeviceIndex.h"

#include "TestUtils.h"
#include "Tests.h"

#include <atomic>
#include <chrono>
#include <thread>
#include <memory>

namespace
{
    template <typename Predicate>
    bool WaitForPeer(Predicate predicate)
    {
        auto deadline =
            std::chrono::steady_clock::now() +
            std::chrono::seconds(10);

        while (std::chrono::steady_clock::now() <
            deadline)
        {
            if (predicate())
            {
                return true;
            }

            std::this_thread::sleep_for(
                std::chrono::milliseconds(5));
        }

        return predicate();
    }

    struct PeerTestContext
    {
        PeerIO* peer = nullptr;

        ReplicationHandler* replication = nullptr;

        std::atomic<int> receivedCount{ 0 };

        std::atomic<bool> suppressAck{ false };
    };

    bool SendPeerTestLocal(
        SOCKET,
        ConnectionGeneration,
        const Message&,
        void*)
    {
        return true;
    }

    bool SendPeerTestMessage(
        const Message& message,
        void* rawContext)
    {
        auto* context =
            static_cast<PeerTestContext*>(
                rawContext);

        if (context == nullptr ||
            context->peer == nullptr)
        {
            return false;
        }

        if (message.header.type ==
            MessageType::DATA_ACK &&
            context->suppressAck.load())
        {
            return true;
        }

        return context->peer->QueueMessage(message);
    }

    void HandlePeerTestMessage(
        const WorkItem& item,
        void* rawContext)
    {
        auto* context =
            static_cast<PeerTestContext*>(
                rawContext);

        if (context == nullptr ||
            context->replication == nullptr)
        {
            return;
        }

        if (item.message.header.type ==
            MessageType::DATA ||
            item.message.header.type ==
            MessageType::DATA_ACK)
        {
            context->replication->Handle(item);
        }

        context->receivedCount.fetch_add(1);
    }

    struct PeerTestNode
    {
        ProcessRegistry registry;

        PendingIndex pending;

        SeenIndex seen;

        HoldbackIndex holdback;

        ProcessDeviceIndex devices;

        WorkerPool workers;

        PeerTestContext context;

        ReplicationHandler replication;

        PeerIO peer;

        explicit PeerTestNode(ReplicatorId id)
            : workers(2, 64),
            replication(
                id,
                registry,
                pending,
                seen,
                holdback,
                devices,
                SendPeerTestLocal,
                SendPeerTestMessage,
                &context),
            peer(
                id,
                workers,
                pending,
                replication)
        {
            context.peer = &peer;
            context.replication = &replication;
        }

        bool Start()
        {
            if (!workers.Start(
                HandlePeerTestMessage,
                &context))
            {
                return false;
            }

            if (!peer.Start())
            {
                workers.Stop();

                return false;
            }

            return true;
        }

        ~PeerTestNode()
        {
            peer.Stop();
            workers.Stop();
        }
    };

    struct PeerTestFixture
    {
        PeerTestNode first;
        PeerTestNode second;

        PeerTestFixture()
            : first(ReplicatorId::FIRST),
            second(ReplicatorId::SECOND)
        {
        }

        bool Start()
        {
            return first.Start() &&
                second.Start() &&
                WaitForPeer([&]()
                    {
                        return first.peer.IsConnected() &&
                            second.peer.IsConnected();
                    });
        }
    };

    bool AddPendingTestData(
        PeerTestNode& node,
        MessageId messageId,
        ProcessId processId,
        DeviceId deviceId,
        SequenceNumber sequence,
        int value)
    {
        Message message = {};

        Protocol::InitializeMessage(
            message,
            MessageType::DATA);

        message.header.messageId = messageId;
        message.header.processId = processId;
        message.header.deviceId = deviceId;
        message.header.sequenceNumber = sequence;

        if (!Protocol::SetPayload(
            message,
            &value,
            sizeof(value)))
        {
            return false;
        }

        unsigned char buffer[
            Config::MAX_MESSAGE_SIZE] = {};

            std::size_t written = 0;

            if (!Protocol::SerializeMessage(
                message,
                buffer,
                sizeof(buffer),
                written))
            {
                return false;
            }

            return node.pending.Add(
                messageId,
                processId,
                buffer,
                written,
                node.peer.GetGeneration());
    }

    std::size_t GetStoredCount(
        PeerTestNode& node,
        ProcessId processId,
        DeviceId deviceId)
    {
        std::size_t count = 0;

        if (!node.devices.GetRecordCount(
            processId,
            deviceId,
            count))
        {
            return 0;
        }

        return count;
    }
}

void TestPeerIOCommunication()
{
    Check(
        SocketUtils::Initialize(),
        "Initialize sockets for peer communication");

    {
        auto fixture =
            std::make_unique<PeerTestFixture>();

        Check(
            fixture->Start(),
            "Connect two replicators");

        Check(
            fixture->first.peer.IsConnected() &&
            fixture->second.peer.IsConnected(),
            "Establish bidirectional peer connection");

        Check(
            fixture->first.peer.GetGeneration() > 0 &&
            fixture->second.peer.GetGeneration() > 0,
            "Initialize peer connection generations");

        Message message = {};

        Protocol::InitializeMessage(
            message,
            MessageType::REGISTER_PROCESS);

        message.header.processId = 1;

        Check(
            fixture->first.peer.QueueMessage(message),
            "Queue peer control message");

        Check(
            WaitForPeer([&]()
                {
                    return fixture->second.context
                        .receivedCount.load() >= 1;
                }),
            "Deliver control message to remote worker");

        Check(
            fixture->second.peer.QueueMessage(message),
            "Queue control message in reverse direction");

        Check(
            WaitForPeer([&]()
                {
                    return fixture->first.context
                        .receivedCount.load() >= 1;
                }),
            "Deliver reverse control message");
    }

    SocketUtils::Cleanup();
}

void TestPeerIOBidirectionalData()
{
    Check(
        SocketUtils::Initialize(),
        "Initialize sockets for bidirectional data");

    {
        auto fixture =
            std::make_unique<PeerTestFixture>();

        Check(
            fixture->Start(),
            "Connect replicators for data transfer");

        Check(
            AddPendingTestData(
                fixture->first,
                101,
                1,
                10,
                1,
                100),
            "Queue data on first replicator");

        Check(
            AddPendingTestData(
                fixture->second,
                201,
                1,
                20,
                1,
                200),
            "Queue data on second replicator");

        Check(
            WaitForPeer([&]()
                {
                    return GetStoredCount(
                        fixture->second,
                        1,
                        10) == 1 &&
                        GetStoredCount(
                            fixture->first,
                            1,
                            20) == 1;
                }),
            "Replicate data in both directions");

        Check(
            WaitForPeer([&]()
                {
                    return fixture->first.pending.Size() == 0 &&
                        fixture->second.pending.Size() == 0;
                }),
            "Acknowledge data in both directions");

        Check(
            fixture->first.seen.Contains(201) &&
            fixture->second.seen.Contains(101),
            "Track received message identifiers");
    }

    SocketUtils::Cleanup();
}

void TestPeerIOReconnect()
{
    Check(
        SocketUtils::Initialize(),
        "Initialize sockets for peer reconnection");

    {
        auto fixture =
            std::make_unique<PeerTestFixture>();

        Check(
            fixture->Start(),
            "Connect replicators before interruption");

        ConnectionGeneration oldFirstGeneration =
            fixture->first.peer.GetGeneration();

        ConnectionGeneration oldSecondGeneration =
            fixture->second.peer.GetGeneration();

        fixture->second.context
            .suppressAck.store(true);

        Check(
            AddPendingTestData(
                fixture->first,
                301,
                1,
                10,
                1,
                300),
            "Queue data with suppressed acknowledgment");

        Check(
            WaitForPeer([&]()
                {
                    return GetStoredCount(
                        fixture->second,
                        1,
                        10) == 1;
                }),
            "Store data before connection interruption");

        Check(
            WaitForPeer([&]()
                {
                    PendingState state = PendingState::QUEUED;

                    ConnectionGeneration generation = 0;

                    return fixture->first.pending.GetState(
                        301,
                        state,
                        generation) &&
                        state == PendingState::WAIT_ACK;
                }),
            "Retain unacknowledged message");

        fixture->second.peer.Stop();

        Check(
            WaitForPeer([&]()
                {
                    return !fixture->first.peer.IsConnected();
                }),
            "Detect peer connection interruption");

        Check(
            fixture->first.pending.Contains(301),
            "Preserve pending data during interruption");

        Check(
            AddPendingTestData(
                fixture->first,
                302,
                1,
                10,
                2,
                400),
            "Accept new data during interruption");

        fixture->second.context
            .suppressAck.store(false);

        Check(
            fixture->second.peer.Start(),
            "Restart remote peer communication");

        Check(
            WaitForPeer([&]()
                {
                    return fixture->first.peer.IsConnected() &&
                        fixture->second.peer.IsConnected() &&
                        fixture->first.peer.GetGeneration() >
                        oldFirstGeneration &&
                        fixture->second.peer.GetGeneration() >
                        oldSecondGeneration;
                }),
            "Reconnect with newer generations");

        Check(
            WaitForPeer([&]()
                {
                    return fixture->first.pending.Size() == 0;
                }),
            "Resend and acknowledge pending messages");

        Check(
            GetStoredCount(
                fixture->second,
                1,
                10) == 2,
            "Store both messages without duplication");

        Check(
            fixture->second.seen.Contains(301) &&
            fixture->second.seen.Contains(302),
            "Track original and newly delivered messages");
    }

    SocketUtils::Cleanup();
}

void TestPeerAcknowledgmentQueueOverflow()
{
    PeerAcknowledgmentQueue queue(2);

    MessageHeader header = {};

    header.type = MessageType::DATA_ACK;

    header.processId = 1;

    for (MessageId id = 1; id <= 100; ++id)
    {
        header.messageId = id;

        header.sequenceNumber = id;

        Check(
            queue.TryPush(header),
            "Store acknowledgment without losing data");
    }

    Check(
        queue.TryPop(header) &&
        header.messageId == 1,
        "Retrieve first acknowledgment");

    header.messageId = 101;

    header.sequenceNumber = 101;

    Check(
        queue.TryPush(header),
        "Accept new acknowledgment during overflow");

    for (MessageId id = 2; id <= 101; ++id)
    {
        Check(
            queue.TryPop(header) &&
            header.messageId == id &&
            header.sequenceNumber == id,
            "Preserve acknowledgment FIFO ordering");
    }

    Check(
        !queue.TryPop(header),
        "Acknowledgment queue empty after processing");

    for (MessageId id = 1; id <= 5; ++id)
    {
        header.messageId = id;

        Check(
            queue.TryPush(header),
            "Prepare acknowledgment queue cleanup");
    }

    queue.Clear();

    Check(
        !queue.TryPop(header),
        "Clear primary and overflow acknowledgment queues");
}

void TestOverflowQueue()
{
    OverflowQueue<int> queue(2, 3);

    Check(
        queue.IsEmpty(),
        "Overflow queue initially empty");

    for (int i = 1; i <= 5; ++i)
    {
        Check(
            queue.TryPush(i),
            "Store element in overflow queue");
    }

    Check(
        queue.Size() == 5,
        "Correct combined queue size");

    Check(
        !queue.TryPush(6),
        "Reject element beyond queue capacity");

    int value = 0;

    Check(
        queue.TryPop(value) && value == 1,
        "Retrieve first queued element");

    Check(
        queue.TryPop(value) && value == 2,
        "Retrieve second queued element");

    Check(
        queue.TryPop(value) && value == 3,
        "Retrieve first overflow element");

    Check(
        queue.TryPush(6),
        "Accept element after freeing capacity");

    for (int i = 4; i <= 6; ++i)
    {
        Check(
            queue.TryPop(value) && value == i,
            "Preserve FIFO ordering after overflow");
    }

    Check(
        queue.IsEmpty(),
        "Overflow queue empty after processing");

    Check(
        !queue.TryPop(value),
        "Reject removal from empty queue");

    for (int i = 1; i <= 5; ++i)
    {
        Check(
            queue.TryPush(i),
            "Prepare overflow queue cleanup");
    }

    queue.Clear();

    Check(
        queue.Size() == 0 &&
        queue.IsEmpty(),
        "Clear primary and overflow storage");

    Check(
        queue.TryPush(100),
        "Reuse queue after cleanup");

    Check(
        queue.TryPop(value) && value == 100,
        "Retrieve element after queue reuse");
}