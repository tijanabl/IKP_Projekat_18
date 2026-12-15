#pragma once

#include <cstddef>
#include <mutex>

template <typename T>
class RingBuffer
{
private:
    T* buffer;

    std::size_t capacity;
    std::size_t head;
    std::size_t tail;
    std::size_t count;

    mutable std::mutex mutex;

public:
    // Creates a ring buffer with the specified capacity.
    explicit RingBuffer(std::size_t capacity);

    // Releases the allocated buffer memory.
    ~RingBuffer();

    RingBuffer(const RingBuffer&) = delete;
    RingBuffer& operator=(const RingBuffer&) = delete;

    // Inserts an element if free space is available.
    bool TryPush(const T& value);

    // Removes the oldest element from the buffer.
    bool TryPop(T& value);

    // Reads the oldest element without removing it.
    bool TryPeek(T& value) const;

    // Returns the number of stored elements.
    std::size_t Size() const;

    // Returns the maximum number of elements.
    std::size_t GetCapacity() const;

    // Checks whether the buffer is empty.
    bool IsEmpty() const;

    // Checks whether the buffer is full.
    bool IsFull() const;

    // Removes all stored elements.
    void Clear();
};

#include "RingBuffer.tpp"
