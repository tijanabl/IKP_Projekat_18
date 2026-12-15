#include "TestUtils.h"
#include "Tests.h"
#include "../DataStructures/RingBuffer.h"

#include <thread>
#include <atomic>
#include <stdexcept>

void TestRingBuffer()
{
    RingBuffer<int> buffer(3);

    Check(
        buffer.GetCapacity() == 3,
        "Correct ring buffer capacity");

    Check(
        buffer.IsEmpty(),
        "New ring buffer is empty");

    Check(
        buffer.Size() == 0,
        "Initial ring buffer size");

    int value = 0;

    Check(
        !buffer.TryPop(value),
        "Cannot pop from empty buffer");

    Check(
        !buffer.TryPeek(value),
        "Cannot peek into empty buffer");

    Check(
        buffer.TryPush(10),
        "Push first element");

    Check(
        buffer.TryPush(20),
        "Push second element");

    Check(
        buffer.TryPush(30),
        "Push third element");

    Check(
        buffer.IsFull(),
        "Ring buffer is full");

    Check(
        !buffer.TryPush(40),
        "Reject element when buffer is full");

    Check(
        buffer.Size() == 3,
        "Correct full buffer size");

    Check(
        buffer.TryPeek(value) && value == 10,
        "Peek oldest element");

    Check(
        buffer.Size() == 3,
        "Peek does not remove element");

    Check(
        buffer.TryPop(value) && value == 10,
        "Pop first element in FIFO order");

    Check(
        buffer.TryPush(40),
        "Push after removing an element");

    Check(
        buffer.TryPop(value) && value == 20,
        "Pop second element in FIFO order");

    Check(
        buffer.TryPop(value) && value == 30,
        "Pop third element in FIFO order");

    Check(
        buffer.TryPop(value) && value == 40,
        "Pop wrapped element");

    Check(
        buffer.IsEmpty(),
        "Buffer is empty after removing all elements");

    bool pushed =
        buffer.TryPush(100) &&
        buffer.TryPush(200);

    Check(
        pushed,
        "Reuse empty ring buffer");

    buffer.Clear();

    Check(
        buffer.IsEmpty() && buffer.Size() == 0,
        "Clear ring buffer");

    Check(
        buffer.TryPush(500),
        "Push after clearing buffer");

    Check(
        buffer.TryPop(value) && value == 500,
        "Pop after clearing buffer");

    RingBuffer<int> single(1);

    Check(
        single.TryPush(7) &&
        single.IsFull() &&
        !single.TryPush(8),
        "Single element buffer capacity");

    Check(
        single.TryPop(value) && value == 7,
        "Single element buffer pop");

    bool exceptionThrown = false;

    try
    {
        RingBuffer<int> invalid(0);
    }
    catch (const std::invalid_argument&)
    {
        exceptionThrown = true;
    }

    Check(
        exceptionThrown,
        "Reject zero capacity");
}

void TestRingBufferConcurrency()
{
    constexpr int producerCount = 4;
    constexpr int consumerCount = 4;
    constexpr int itemsPerProducer = 2500;

    constexpr int totalItems =
        producerCount * itemsPerProducer;

    RingBuffer<int> buffer(128);

    std::atomic<int> produced(0);
    std::atomic<int> consumed(0);

    std::atomic<bool> producersFinished(false);
    std::atomic<bool> invalidValue(false);

    std::atomic<int> occurrences[totalItems];

    for (int i = 0; i < totalItems; i++)
    {
        occurrences[i].store(0);
    }

    std::thread producers[producerCount];
    std::thread consumers[consumerCount];

    for (int i = 0; i < consumerCount; i++)
    {
        consumers[i] = std::thread([&]()
            {
                while (true)
                {
                    int value = 0;

                    if (buffer.TryPop(value))
                    {
                        if (value < 0 || value >= totalItems)
                        {
                            invalidValue.store(true);
                        }
                        else
                        {
                            occurrences[value].fetch_add(1);
                        }

                        consumed.fetch_add(1);
                    }
                    else
                    {
                        if (producersFinished.load() &&
                            buffer.IsEmpty())
                        {
                            break;
                        }

                        std::this_thread::yield();
                    }
                }
            });
    }

    for (int i = 0; i < producerCount; i++)
    {
        producers[i] = std::thread([&, i]()
            {
                int start = i * itemsPerProducer;

                for (int j = 0; j < itemsPerProducer; j++)
                {
                    int value = start + j;

                    while (!buffer.TryPush(value))
                    {
                        std::this_thread::yield();
                    }

                    produced.fetch_add(1);
                }
            });
    }

    for (int i = 0; i < producerCount; i++)
    {
        producers[i].join();
    }

    producersFinished.store(true);

    for (int i = 0; i < consumerCount; i++)
    {
        consumers[i].join();
    }

    Check(
        produced.load() == totalItems,
        "All 10000 elements produced");

    Check(
        consumed.load() == totalItems,
        "All 10000 elements consumed");

    Check(
        !invalidValue.load(),
        "No invalid elements consumed");

    bool allUnique = true;

    for (int i = 0; i < totalItems; i++)
    {
        if (occurrences[i].load() != 1)
        {
            allUnique = false;
            break;
        }
    }

    Check(
        allUnique,
        "No lost or duplicated elements");

    Check(
        buffer.IsEmpty(),
        "Concurrent ring buffer is empty");
}
