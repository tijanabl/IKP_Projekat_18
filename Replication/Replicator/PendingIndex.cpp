#include "PendingIndex.h"

#include <cstring>
#include <new>
#include "../Common/Protocol.h"

PendingIndex::PendingIndex(size_t capacity)
    : messages(capacity, HashMessageId)
{
}

PendingIndex::~PendingIndex()
{
    Clear();
}

size_t PendingIndex::HashMessageId(
    const std::uint64_t& messageId)
{
    return static_cast<size_t>(
        messageId ^ (messageId >> 32));
}

bool PendingIndex::Add(
    std::uint64_t messageId,
    int processId,
    const void* data,
    size_t dataSize,
    std::uint64_t generation)
{
    if (data == nullptr || dataSize == 0)
    {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex);

    if (messages.Contains(messageId))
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

    PendingMessage message = {
        messageId,
        processId,
        copy,
        dataSize,
        PendingState::QUEUED,
        generation
    };

    if (!messages.Insert(messageId, message))
    {
        delete[] copy;
        return false;
    }

    if (!messageIds.PushBack(messageId))
    {
        messages.Remove(messageId);
        delete[] copy;
        return false;
    }

    return true;
}

bool PendingIndex::Contains(
    std::uint64_t messageId) const
{
    std::lock_guard<std::mutex> lock(mutex);

    return messages.Contains(messageId);
}

bool PendingIndex::GetState(
    std::uint64_t messageId,
    PendingState& state,
    std::uint64_t& generation) const
{
    std::lock_guard<std::mutex> lock(mutex);

    const PendingMessage* message =
        messages.Find(messageId);

    if (message == nullptr)
    {
        return false;
    }

    state = message->state;
    generation = message->generation;

    return true;
}

bool PendingIndex::TryStartSending(
    std::uint64_t messageId,
    std::uint64_t generation,
    void* destination,
    size_t destinationCapacity,
    size_t& dataSize,
    int& processId)
{
    std::lock_guard<std::mutex> lock(mutex);

    PendingMessage* message =
        messages.Find(messageId);

    if (message == nullptr ||
        message->state != PendingState::QUEUED ||
        message->generation != generation ||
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
    processId = message->processId;

    message->state = PendingState::SENDING;

    return true;
}

bool PendingIndex::MarkSent(
    std::uint64_t messageId,
    std::uint64_t generation)
{
    std::lock_guard<std::mutex> lock(mutex);

    PendingMessage* message =
        messages.Find(messageId);

    if (message == nullptr ||
        message->state != PendingState::SENDING ||
        message->generation != generation)
    {
        return false;
    }

    message->state = PendingState::WAIT_ACK;

    return true;
}

bool PendingIndex::ReturnToQueue(
    std::uint64_t messageId,
    std::uint64_t generation)
{
    std::lock_guard<std::mutex> lock(mutex);

    PendingMessage* message =
        messages.Find(messageId);

    if (message == nullptr ||
        message->state != PendingState::SENDING ||
        message->generation != generation)
    {
        return false;
    }

    message->state = PendingState::QUEUED;

    return true;
}

bool PendingIndex::Acknowledge(
    std::uint64_t messageId)
{
    std::lock_guard<std::mutex> lock(mutex);

    PendingMessage* message =
        messages.Find(messageId);

    if (message == nullptr)
    {
        return false;
    }

    delete[] message->data;

    messages.Remove(messageId);
    messageIds.Remove(messageId);

    return true;
}

bool PendingIndex::AcknowledgeValidated(
    std::uint64_t messageId,
    int processId,
    std::uint64_t sequenceNumber,
    std::uint64_t generation)
{
    if (messageId == 0 ||
        processId <= 0 ||
        sequenceNumber == 0 ||
        generation == 0)
    {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex);

    PendingMessage* message =
        messages.Find(messageId);

    if (message == nullptr ||
        message->data == nullptr ||
        message->processId != processId ||
        message->generation != generation ||
        message->state != PendingState::WAIT_ACK)
    {
        return false;
    }

    MessageHeader originalHeader = {};

    if (!Protocol::DeserializeHeader(
        message->data,
        message->dataSize,
        originalHeader))
    {
        return false;
    }

    if (originalHeader.type != MessageType::DATA ||
        originalHeader.messageId != messageId ||
        originalHeader.processId != processId ||
        originalHeader.sequenceNumber != sequenceNumber)
    {
        return false;
    }

    delete[] message->data;

    messages.Remove(messageId);

    messageIds.Remove(messageId);

    return true;
}

bool PendingIndex::BelongsToProcess(
    std::uint64_t messageId,
    int processId) const
{
    std::lock_guard<std::mutex> lock(mutex);

    const PendingMessage* message =
        messages.Find(messageId);

    return message != nullptr &&
        message->processId == processId;
}

size_t PendingIndex::PrepareForReconnect(
    std::uint64_t newGeneration)
{
    std::lock_guard<std::mutex> lock(mutex);

    struct Context
    {
        HashMap<std::uint64_t, PendingMessage>* messages;
        std::uint64_t generation;
        size_t prepared;
    };

    Context context = {
        &messages,
        newGeneration,
        0
    };

    messageIds.ForEach(
        [](const std::uint64_t& id, void* rawContext)
        {
            Context* ctx =
                static_cast<Context*>(rawContext);

            PendingMessage* message =
                ctx->messages->Find(id);

            if (message != nullptr &&
                message->generation < ctx->generation)
            {
                message->state = PendingState::QUEUED;
                message->generation = ctx->generation;

                ctx->prepared++;
            }
        },
        &context);

    return context.prepared;
}

size_t PendingIndex::GetQueuedIds(
    std::uint64_t generation,
    std::uint64_t* destination,
    size_t destinationCapacity) const
{
    if (destination == nullptr ||
        destinationCapacity == 0)
    {
        return 0;
    }

    std::lock_guard<std::mutex> lock(mutex);

    struct Context
    {
        const HashMap<std::uint64_t, PendingMessage>* messages;
        std::uint64_t generation;
        std::uint64_t* destination;
        size_t capacity;
        size_t count;
    };

    Context context = {
        &messages,
        generation,
        destination,
        destinationCapacity,
        0
    };

    messageIds.ForEach(
        [](const std::uint64_t& id, void* rawContext)
        {
            Context* ctx =
                static_cast<Context*>(rawContext);

            const PendingMessage* message =
                ctx->messages->Find(id);

            if (message != nullptr &&
                message->state == PendingState::QUEUED &&
                message->generation == ctx->generation &&
                ctx->count < ctx->capacity)
            {
                ctx->destination[ctx->count] = id;
                ctx->count++;
            }
        },
        &context);

    return context.count;
}

size_t PendingIndex::Size() const
{
    std::lock_guard<std::mutex> lock(mutex);

    return messages.Size();
}

void PendingIndex::Clear()
{
    std::lock_guard<std::mutex> lock(mutex);

    std::uint64_t id = 0;

    while (messageIds.PopFront(id))
    {
        PendingMessage* message = messages.Find(id);

        if (message != nullptr)
        {
            delete[] message->data;
            messages.Remove(id);
        }
    }

    messages.Clear();
}
