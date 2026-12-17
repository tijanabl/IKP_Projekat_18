#include "SeenIndex.h"

SeenIndex::SeenIndex(size_t capacity)
    : seenMessages(capacity, HashMessageId)
{
}

size_t SeenIndex::HashMessageId(
    const std::uint64_t& messageId)
{
    return static_cast<size_t>(
        messageId ^ (messageId >> 32));
}

bool SeenIndex::Contains(
    std::uint64_t messageId) const
{
    std::lock_guard<std::mutex> lock(mutex);

    return seenMessages.Contains(messageId);
}

bool SeenIndex::MarkSeen(
    std::uint64_t messageId)
{
    std::lock_guard<std::mutex> lock(mutex);

    return seenMessages.Insert(messageId, true);
}

bool SeenIndex::UnmarkSeen(
    std::uint64_t messageId)
{
    std::lock_guard<std::mutex> lock(mutex);

    return seenMessages.Remove(messageId);
}

size_t SeenIndex::Size() const
{
    std::lock_guard<std::mutex> lock(mutex);

    return seenMessages.Size();
}

void SeenIndex::Clear()
{
    std::lock_guard<std::mutex> lock(mutex);

    seenMessages.Clear();
}
