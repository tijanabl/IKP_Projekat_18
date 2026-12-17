#include "TestUtils.h"
#include "Tests.h"
#include "../Replicator/PendingIndex.h"
#include "../Common/Protocol.h"

#include <cstring>
#include <thread>
#include <atomic>
#include <memory>

void TestPendingIndex()
{
    PendingIndex index(16);

    char data[] = "Test message";

    Check(index.Size() == 0,
        "Initially empty PendingIndex");

    Check(index.Add(105, 7, data, sizeof(data), 1),
        "Add pending message");

    Check(index.Contains(105),
        "Pending message exists");

    Check(!index.Add(105, 7, data, sizeof(data), 1),
        "Reject duplicate pending message");

    Check(!index.Add(106, 7, nullptr, 10, 1),
        "Reject invalid data");

    PendingState state;
    std::uint64_t generation = 0;

    Check(index.GetState(105, state, generation) &&
        state == PendingState::QUEUED &&
        generation == 1,
        "Initial pending state");

    data[0] = 'X';

    char buffer[64] = {};
    size_t dataSize = 0;
    int processId = 0;

    Check(!index.TryStartSending(
        105, 1, buffer, 2, dataSize, processId),
        "Reject insufficient buffer");

    Check(index.TryStartSending(
        105, 1, buffer, sizeof(buffer),
        dataSize, processId),
        "Start sending");

    Check(std::strcmp(buffer, "Test message") == 0,
        "Original data preserved");

    Check(processId == 7 &&
        dataSize == sizeof(data),
        "Message metadata preserved");

    Check(!index.TryStartSending(
        105, 1, buffer, sizeof(buffer),
        dataSize, processId),
        "Reject duplicate sending");

    Check(index.GetState(105, state, generation) &&
        state == PendingState::SENDING,
        "Sending state");

    Check(index.MarkSent(105, 1),
        "Mark message as sent");

    Check(index.GetState(105, state, generation) &&
        state == PendingState::WAIT_ACK,
        "Waiting for ACK");

    Check(index.Size() == 1,
        "Unacknowledged message preserved");

    Check(index.PrepareForReconnect(2) == 1,
        "Prepare message after reconnect");

    Check(index.PrepareForReconnect(2) == 0,
        "Prevent duplicate reconnect preparation");

    Check(index.GetState(105, state, generation) &&
        state == PendingState::QUEUED &&
        generation == 2,
        "Message prepared for new generation");

    Check(!index.MarkSent(105, 1),
        "Reject old generation operation");

    std::uint64_t queuedIds[10] = {};

    Check(index.GetQueuedIds(2, queuedIds, 10) == 1 &&
        queuedIds[0] == 105,
        "Find queued messages");

    Check(index.TryStartSending(
        105, 2, buffer, sizeof(buffer),
        dataSize, processId),
        "Resend after reconnect");

    Check(index.ReturnToQueue(105, 2),
        "Return message to queue");

    Check(index.TryStartSending(
        105, 2, buffer, sizeof(buffer),
        dataSize, processId),
        "Start sending again");

    Check(index.MarkSent(105, 2),
        "Mark resent message");

    Check(index.Acknowledge(105),
        "Acknowledge message");

    Check(!index.Contains(105),
        "Acknowledged message removed");

    Check(!index.Acknowledge(105),
        "Reject duplicate ACK");

    Check(index.Size() == 0,
        "No pending messages");

    Check(index.Add(201, 7, data, sizeof(data), 2),
        "Add another pending message");

    Check(index.Add(202, 7, data, sizeof(data), 2),
        "Add second pending message");

    index.Clear();

    Check(index.Size() == 0,
        "Clear PendingIndex");

    Check(index.GetQueuedIds(2, queuedIds, 10) == 0,
        "No queued messages after clear");
}

void TestPendingIndexConcurrency()
{
    PendingIndex index;

    int data = 100;

    Check(index.Add(500, 1, &data, sizeof(data), 1),
        "Add message for concurrent sending");

    std::atomic<int> successfulStarts(0);

    auto worker = [&index, &successfulStarts]()
        {
            int buffer = 0;
            int processId = 0;
            size_t dataSize = 0;

            if (index.TryStartSending(
                500, 1, &buffer, sizeof(buffer),
                dataSize, processId))
            {
                successfulStarts.fetch_add(1);
            }
        };

    std::thread first(worker);
    std::thread second(worker);
    std::thread third(worker);
    std::thread fourth(worker);

    first.join();
    second.join();
    third.join();
    fourth.join();

    Check(successfulStarts.load() == 1,
        "Only one thread can start sending");

    Check(index.MarkSent(500, 1),
        "Complete concurrent sending");

    Check(index.Acknowledge(500),
        "Acknowledge concurrent message");

    Check(index.Size() == 0,
        "Concurrent message removed");
}

void TestPendingIndexValidatedAckConcurrency()
{
    auto indexStorage =
        std::make_unique<PendingIndex>();

    PendingIndex& index = *indexStorage;

    constexpr int threadCount = 4;

    constexpr int messagesPerThread = 250;

    constexpr int totalMessages =
        threadCount * messagesPerThread;

    std::atomic<int> inserted(0);

    std::atomic<int> acknowledged(0);

    std::atomic<int> failures(0);

    std::thread producers[threadCount];

    for (int t = 0; t < threadCount; ++t)
    {
        producers[t] = std::thread(
            [&, t]()
            {
                auto message =
                    std::make_unique<Message>();

                auto bytes =
                    std::make_unique<unsigned char[]>(
                        Config::MAX_MESSAGE_SIZE);

                for (int i = 0;
                    i < messagesPerThread;
                    ++i)
                {
                    MessageId messageId =
                        t * messagesPerThread + i + 1;

                    Protocol::InitializeMessage(
                        *message,
                        MessageType::DATA);

                    message->header.messageId =
                        messageId;

                    message->header.processId =
                        t + 1;

                    message->header.deviceId = 10;

                    message->header.sequenceNumber =
                        i + 1;

                    int value = i;

                    if (!Protocol::SetPayload(
                        *message,
                        &value,
                        sizeof(value)))
                    {
                        failures.fetch_add(1);

                        continue;
                    }

                    std::size_t dataSize = 0;

                    if (!Protocol::SerializeMessage(
                        *message,
                        bytes.get(),
                        Config::MAX_MESSAGE_SIZE,
                        dataSize))
                    {
                        failures.fetch_add(1);

                        continue;
                    }

                    if (!index.Add(
                        messageId,
                        t + 1,
                        bytes.get(),
                        dataSize,
                        1))
                    {
                        failures.fetch_add(1);

                        continue;
                    }

                    inserted.fetch_add(1);

                    int processId = 0;

                    if (!index.TryStartSending(
                        messageId,
                        1,
                        bytes.get(),
                        Config::MAX_MESSAGE_SIZE,
                        dataSize,
                        processId))
                    {
                        failures.fetch_add(1);

                        continue;
                    }

                    if (!index.MarkSent(messageId, 1))
                    {
                        failures.fetch_add(1);
                    }
                }
            });
    }

    for (int t = 0; t < threadCount; ++t)
    {
        producers[t].join();
    }

    Check(
        failures.load() == 0,
        "Concurrent insertion and sending without failures");

    Check(
        inserted.load() == totalMessages,
        "Insert all messages from concurrent producers");

    Check(
        index.Size() == totalMessages,
        "Preserve all concurrently inserted messages");

    std::thread consumers[threadCount];

    for (int t = 0; t < threadCount; ++t)
    {
        consumers[t] = std::thread(
            [&]()
            {
                for (int p = 0;
                    p < threadCount;
                    ++p)
                {
                    for (int i = 0;
                        i < messagesPerThread;
                        ++i)
                    {
                        MessageId messageId =
                            p * messagesPerThread + i + 1;

                        if (index.AcknowledgeValidated(
                            messageId,
                            p + 1,
                            i + 1,
                            1))
                        {
                            acknowledged.fetch_add(1);
                        }
                    }
                }
            });
    }

    for (int t = 0; t < threadCount; ++t)
    {
        consumers[t].join();
    }

    Check(
        acknowledged.load() == totalMessages,
        "Acknowledge every message exactly once");

    Check(
        index.Size() == 0,
        "Pending index empty after concurrent acknowledgments");
}
