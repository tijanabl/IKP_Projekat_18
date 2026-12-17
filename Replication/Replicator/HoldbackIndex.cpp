#include "HoldbackIndex.h"

#include <cstring>
#include <new>

HoldbackIndex::HoldbackIndex(size_t capacity)
    : messages(capacity, HashKey)
{
}

HoldbackIndex::~HoldbackIndex()
{
    Clear();
}

size_t HoldbackIndex::HashKey(
    const HoldbackKey& key)
{
    size_t first = static_cast<size_t>(key.processId);

    size_t second = static_cast<size_t>(
        key.sequenceNumber ^
        (key.sequenceNumber >> 32));

    return first * 31 + second;
}

bool HoldbackIndex::Add(
    int processId,
    std::uint64_t sequenceNumber,
    std::uint64_t messageId,
    const void* data,
    size_t dataSize)
{
    if (data == nullptr || dataSize == 0)
    {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex);

    HoldbackKey key = {
        processId,
        sequenceNumber
    };

    if (messages.Contains(key))
    {
        return false;
    }

    unsigned char* copy =
        new (std::nothrow) unsigned char[dataSize];

    if (copy == nullptr)
    {
        return false;
    }

    std::memcpy(copy, data, dataSize);

    HoldbackMessage message = {
        messageId,
        copy,
        dataSize
    };

    if (!messages.Insert(key, message))
    {
        delete[] copy;
        return false;
    }

    if (!keys.PushBack(key))
    {
        messages.Remove(key);
        delete[] copy;
        return false;
    }

    return true;
}

bool HoldbackIndex::Contains(
    int processId,
    std::uint64_t sequenceNumber) const
{
    std::lock_guard<std::mutex> lock(mutex);

    HoldbackKey key = {
        processId,
        sequenceNumber
    };

    return messages.Contains(key);
}

bool HoldbackIndex::Take(
    int processId,
    std::uint64_t sequenceNumber,
    void* destination,
    size_t destinationCapacity,
    size_t& dataSize,
    std::uint64_t& messageId)
{
    std::lock_guard<std::mutex> lock(mutex);

    HoldbackKey key = {
        processId,
        sequenceNumber
    };

    HoldbackMessage* message = messages.Find(key);

    if (message == nullptr ||
        destination == nullptr ||
        destinationCapacity < message->dataSize)
    {
        return false;
    }

    std::memcpy(
        destination,
        message->data,
        message->dataSize);

    dataSize = message->dataSize;
    messageId = message->messageId;

    delete[] message->data;

    messages.Remove(key);
    keys.Remove(key);

    return true;
}

bool HoldbackIndex::Peek(
    int processId,
    std::uint64_t sequenceNumber,
    void* destination,
    size_t destinationCapacity,
    size_t& dataSize,
    std::uint64_t& messageId) const
{
    std::lock_guard<std::mutex> lock(mutex);

    HoldbackKey key = {
        processId,
        sequenceNumber
    };

    const HoldbackMessage* message =
        messages.Find(key);

    if (message == nullptr ||
        message->data == nullptr ||
        destination == nullptr ||
        destinationCapacity < message->dataSize)
    {
        return false;
    }

    std::memcpy(
        destination,
        message->data,
        message->dataSize);

    dataSize = message->dataSize;

    messageId = message->messageId;

    return true;
}

bool HoldbackIndex::Remove(
    int processId,
    std::uint64_t sequenceNumber,
    std::uint64_t messageId)
{
    std::lock_guard<std::mutex> lock(mutex);

    HoldbackKey key = {
        processId,
        sequenceNumber
    };

    HoldbackMessage* message =
        messages.Find(key);

    if (message == nullptr ||
        message->messageId != messageId)
    {
        return false;
    }

    delete[] message->data;

    messages.Remove(key);

    keys.Remove(key);

    return true;
}

size_t HoldbackIndex::Size() const
{
    std::lock_guard<std::mutex> lock(mutex);

    return messages.Size();
}

void HoldbackIndex::Clear()
{
    std::lock_guard<std::mutex> lock(mutex);

    HoldbackKey key = {};

    while (keys.PopFront(key))
    {
        HoldbackMessage* message = messages.Find(key);

        if (message != nullptr)
        {
            delete[] message->data;
            messages.Remove(key);
        }
    }

    messages.Clear();
}
