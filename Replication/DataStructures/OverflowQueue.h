#pragma once

#include "RingBuffer.h"
#include "LinkedList.h"

#include <mutex>
#include <cstddef>

template <typename T>
class OverflowQueue
{
private:
    RingBuffer<T> primary;

    LinkedList<T> overflow;

    std::size_t overflowCapacity;

    mutable std::mutex mutex;

public:
    // Creates a queue with primary and overflow storage.
    explicit OverflowQueue(
        std::size_t capacity,
        std::size_t overflowCapacity = 16384)
        : primary(capacity),
        overflowCapacity(overflowCapacity)
    {
    }

    // Stores an element while preserving FIFO ordering.
    bool TryPush(const T& value)
    {
        std::lock_guard<std::mutex> lock(mutex);

        if (overflow.IsEmpty() &&
            primary.TryPush(value))
        {
            return true;
        }

        if (overflow.Size() >= overflowCapacity)
        {
            return false;
        }

        return overflow.PushBack(value);
    }

    // Retrieves the oldest stored element.
    bool TryPop(T& value)
    {
        std::lock_guard<std::mutex> lock(mutex);

        if (primary.TryPop(value))
        {
            return true;
        }

        return overflow.PopFront(value);
    }

    // Returns the total number of queued elements.
    std::size_t Size() const
    {
        std::lock_guard<std::mutex> lock(mutex);

        return primary.Size() + overflow.Size();
    }

    // Checks whether both queues are empty.
    bool IsEmpty() const
    {
        std::lock_guard<std::mutex> lock(mutex);

        return primary.IsEmpty() &&
            overflow.IsEmpty();
    }

    // Removes all stored elements.
    void Clear()
    {
        std::lock_guard<std::mutex> lock(mutex);

        primary.Clear();

        overflow.Clear();
    }
};